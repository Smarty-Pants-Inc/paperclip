// Fork: a person presses Retry, and the next turn runs on another server, with a new conversation in the same sandbox. The first
// server still has to save the last turn of the old conversation: its copy is slow. It could be done just between two steps of the
// new turn: its executor had given the run back with the result, and nobody had taken the run up yet to end it. No save is taken
// beside a start that nobody holds. The old server wrote "not_saved", let the session go and never made up for it. Two server
// processes, the real queue, database, executor and Runner. The sandbox provider and the model are stand-ins.
import { createHash, randomUUID } from "node:crypto";
import { mkdtemp, readdir, readFile } from "node:fs/promises";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, describe, expect, vi } from "vitest";
import { environmentLeases, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { requestTaskRetry } from "../task-retry.js";
import { durableNativeHarnessStorage, restoreDurableNativeHarnessBackup } from "./native-harness-backup-storage.js";

/** The old server tries a save again after 5 seconds, three times, and then after a minute. */
const WHILE_IT_TRIES_QUICKLY = 8_000, UNTIL_IT_TRIES_SELDOM = 20_000;

describeEmbeddedPostgres("the last turn of a conversation that a Retry on another server leaves", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  // Several servers can share the work of a deployment, or each does its own: the same holds for both.
  describe.each([["servers that share the work", "true"], ["servers that don't share it", ""]])("%s", (_servers, shared) => {
    let t: Awaited<ReturnType<typeof refusingSandboxTask>>, other: Awaited<ReturnType<typeof t.otherServer>>;
    beforeEach(async () => {
      if (!boxSupported) return;
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", shared);
      t = await refusingSandboxTask(fixture);
      t.provider.reopenRecordedFolder = true;
      other = await t.otherServer();
    });
    afterEach(async () => { await t?.close(); });

    const saves = async (runId: string) => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, runId)))
      .filter(save => save.status === "current");
    /** What a new sandbox would get from the save of this run: every file, and which of these words of a person its conversation has. */
    async function opened(runId: string, words: string[]) {
      const [save] = await saves(runId), backupRoot = await mkdtemp(join(fixture.current.runtimeRoot, "opened-"));
      expect(await restoreDurableNativeHarnessBackup({ db: t.db, storage: durableNativeHarnessStorage()!, companyId: t.companyId,
        scopeDigest: save!.scopeDigest, backupRoot })).toBe(true);
      const paths = (await readdir(backupRoot, { recursive: true, withFileTypes: true })).filter(entry => entry.isFile()).map(file => join(file.parentPath, file.name));
      const talk = await readFile(paths.find(path => path.includes("/current/") && path.endsWith("pi-sessions/model/session.jsonl"))!, "utf8");
      return { files: await Promise.all(paths.map(path => readFile(path, "utf8"))), words: words.filter(text => talk.includes(text)) };
    }
    const closed = async (runId: string) => ((await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0]
      ?.failureDetail as { warmSessionClosed?: unknown } | null)?.warmSessionClosed !== undefined;
    /** The save that the sandbox's lease of this run names: from there a lost sandbox gets its conversation back. */
    const stampOf = async (runId: string) => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, runId)))
      .map(lease => (lease.metadata?.nativeHarnessBackup as { normalizedSessionId?: string } | undefined)?.normalizedSessionId);
    const folderOf = (run: { nativeSessionId: string | null }) => createHash("sha256").update(run.nativeSessionId!).digest("hex");
    /** What the task's Retry does on the server that takes the request, as its route asks for it. */
    async function pressRetry(observedRunId: string) {
      await other.rest();
      await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
      const receipt = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner, actorSource: "session",
        idempotencyKey: randomUUID(), observedRunId });
      expect(receipt).toMatchObject({ accepted: true, stale: false });
      await t.heartbeat.resumeTaskRetry(t.companyId, receipt.requestId!);
      void t.heartbeat.resumeQueuedRuns();
    }
    /** Holds the new turn's server between its two steps: the run has its result and no owner, and it isn't over. */
    async function holdBetweenOwners() {
      const key = 7_305_511;
      let free!: () => void, holding!: Promise<unknown>;
      const freed = new Promise<void>(resolve => { free = resolve; });
      await t.db.execute(sql.raw(`create or replace function between_owners() returns trigger language plpgsql as $$ begin
        if exists (select 1 from heartbeat_runs run join native_run_finalizations step on step.run_id = run.id
          where run.status = 'running' and step.result_id is not null and step.lease_owner is null)
        then perform pg_advisory_xact_lock_shared(${key}); end if; return null; end $$`));
      await t.db.execute(sql.raw("create trigger between_owners before update of context_snapshot on heartbeat_runs for each statement execute function between_owners()"));
      await new Promise<void>(taken => { holding = t.db.transaction(async tx => { await tx.execute(sql.raw(`select pg_advisory_xact_lock(${key})`)); taken(); await freed; }); });
      const reached = async () => [...await t.db.execute(sql.raw(`select 1 from pg_locks where locktype = 'advisory' and objid = ${key} and not granted`)) as unknown as unknown[]].length > 0;
      return { reached, async goOn() {
        free();
        await holding;
        await t.db.execute(sql.raw("drop trigger if exists between_owners on heartbeat_runs"));
      } };
    }
    /** The old conversation's save stands in the store with all its turns, and the new conversation is its own and goes on. */
    async function bothConversationsAreWhole(last: Awaited<ReturnType<typeof t.runs>>[number], words: string[], nextMessage: () => Promise<unknown>) {
      await expect.poll(async () => (await saves(last.id)).length, { timeout: 90_000, message: "saves of the old conversation's last turn" }).toBe(1);
      // The newest run of the new conversation has its save.
      const next = (await t.runs()).findLast(run => run.nativeSessionId !== last.nativeSessionId)!, [oldTalk, newTalk] = (await t.opens()).map(open => open.thread);
      const old = await opened(last.id, words);
      expect(old.words).toEqual(words);
      expect(old.files.some(text => text.includes(oldTalk!))).toBe(true);
      expect(old.files.filter(text => [newTalk!, next.id, next.nativeSessionId!, next.runnerInstanceId!].some(name => text.includes(name)))).toEqual([]);
      await expect.poll(() => stampOf(last.id), { timeout: 60_000 }).toEqual([last.nativeSessionId]);
      await expect.poll(() => closed(last.id), { timeout: 60_000, message: "the old session is closed" }).toBe(true);
      await expect.poll(async () => (await saves(next.id)).length, { timeout: 60_000 }).toBe(1);
      await expect.poll(() => stampOf(next.id), { timeout: 60_000 }).toEqual([next.nativeSessionId]);
      expect(t.launches.filter(id => id === last.runnerInstanceId), "launches of the old Runner").toHaveLength(1);
      expect([...t.boxes.values()].map(box => box.runners())).toEqual([1]);
      await nextMessage();
      const runs = await t.runs();
      expect(runs.map(run => [run.status, run.nativeSessionId])).toEqual([...words.map(() => last), next, next].map(run => ["succeeded", run.nativeSessionId]));
      expect((await t.turns()).map(turn => turn.before)).toEqual([...words.keys(), 0, 1]);
      // No clean-up takes the old conversation's save away again.
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      expect((await opened(last.id, words)).words).toEqual(words);
    }

    const cases: [what: string, earlier: boolean, hold: number, where: "here" | "on the old server"][] = [
      ["nothing of it was saved before", false, WHILE_IT_TRIES_QUICKLY, "here"],
      ["nobody holds that run for longer than the quick tries last", true, UNTIL_IT_TRIES_SELDOM, "here"],
      // Only servers that share the work ask each other for a conversation here.
      ["the next message reaches the old server before that one tries again", true, UNTIL_IT_TRIES_SELDOM, "on the old server"]];
    boxIt.each(shared ? cases : cases.slice(0, 1))("is saved also when its copy is done while nobody holds the new turn's run: %s", async (_what, earlier, hold, where) => {
      let slow = !earlier, held = 0, folder = "", copied!: () => void;
      const copy = new Promise<void>(resolve => { copied = resolve; });
      t.provider.refuse = async ({ direction, from }) => {
        // Only the old conversation's copies are slow. Nothing is refused.
        if (slow && direction === "out" && from.includes("/sessions/") && from.includes(folder)) { held++; await copy; }
        return false;
      };
      await t.say("Check March.", {}, other.wakeup);
      if (earlier) {
        await expect.poll(async () => (await saves((await t.runs())[0]!.id)).length, { timeout: 60_000 }).toBe(1);
        slow = true;
        await t.say("Check April.", {}, other.wakeup);
      }
      const words = earlier ? ["Check March.", "Check April."] : ["Check March."], old = await t.runs(), last = old.at(-1)!;
      expect(old.map(run => [run.status, run.nativeSessionId])).toEqual(words.map(() => ["succeeded", last.nativeSessionId]));
      folder = folderOf(last);
      await expect.poll(() => held, { timeout: 60_000 }).toBeGreaterThan(0);
      expect(await saves(last.id)).toEqual([]);
      const step = await holdBetweenOwners();
      try {
        await pressRetry(last.id);
        await expect.poll(step.reached, { timeout: 120_000 }).toBe(true);
        // The Retry is at work on the server of the test. The old one may start the next run.
        if (where === "on the old server") await other.work();
        copied();
        await new Promise(resolve => setTimeout(resolve, hold));
        expect(await step.reached()).toBe(true);
      } finally { copied(); await step.goOn(); }
      await expect.poll(async () => (await t.drain()).map(run => run.status), { timeout: 120_000 }).toEqual([...words, "the Retry"].map(() => "succeeded"));
      const nextMessage = async () => {
        await t.say("Can you look at May as well?", {}, where === "here" ? undefined : other.wakeup);
        // A message on the old server waits until the other one has handed the new conversation over.
        await expect.poll(async () => { if (where === "here") await t.drain(); return (await t.runs()).map(run => run.status); }, { timeout: 120_000 })
          .toEqual([...words, "the Retry", "this one"].map(() => "succeeded"));
      };
      if (where === "on the old server") {
        const bootOf = async (runId: string) => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0]?.controllerBootId;
        const oldServer = await bootOf(last.id);
        await expect.poll(async () => [...await t.db.execute(sql`select 1 from controller_instances where boot_id = ${oldServer!}
          and dispatch_lease_expires_at > clock_timestamp()`) as unknown as unknown[]].length, { timeout: 30_000, message: "the old server may start runs" }).toBe(1);
        await nextMessage();
        expect(await bootOf((await t.runs()).at(-1)!.id), "the server that took the next message").toBe(oldServer);
      }
      await bothConversationsAreWhole(last, words, where === "here" ? nextMessage : async () => undefined);
      expect(t.transfers.filter(transfer => transfer.refused)).toEqual([]);
    }, 400_000);

    if (shared) boxIt("is saved also when its copy is refused again after the Retry", async () => {
      let refusals = 0, retried = false;
      t.provider.refuse = ({ direction, from }) => {
        if (direction !== "out" || !from.includes("/sessions/") || retried && (!from.includes(folderOf(last)) || refusals === 2)) return false;
        if (retried) refusals++;
        return true;
      };
      await t.say("Check March.", {}, other.wakeup);
      const [last] = await t.runs() as [Awaited<ReturnType<typeof t.runs>>[number]];
      expect(last.status, last.error ?? "first turn").toBe("succeeded");
      await expect.poll(() => t.transfers.some(transfer => transfer.refused), { timeout: 60_000 }).toBe(true);
      retried = true;
      await pressRetry(last.id);
      await expect.poll(async () => (await t.drain()).map(run => run.status), { timeout: 120_000 }).toEqual(["succeeded", "succeeded"]);
      await bothConversationsAreWhole(last, ["Check March."], async () => { await t.say("Can you look at May as well?"); await t.drain(); });
      expect(refusals).toBe(2);
    }, 400_000);
  });
});
