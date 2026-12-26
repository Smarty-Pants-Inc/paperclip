// Fork: a person presses Retry on a turn that ended well. The task starts on another server, with a new conversation, in the same
// sandbox, and that start stops the Runner it finds there. The first server still held the old conversation: it took the end of its
// Runner for an accident and started it again, for minutes. Only a port that was already taken kept two Runners from standing
// there, and the old session was never closed as closed. Two server processes, the real queue, database, executor and Runner.
// The sandbox provider and the model are stand-ins.
import { createHash, randomUUID } from "node:crypto";
import { mkdtemp, readdir, readFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import { afterEach, beforeEach, describe, expect, vi } from "vitest";
import { agentTaskSessions, environmentLeases, heartbeatRunEvents, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { joinServers } from "../../__tests__/helpers/one-of-several-servers.fork.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { requestTaskRetry } from "../task-retry.js";
import { durableNativeHarnessStorage, restoreDurableNativeHarnessBackup } from "./native-harness-backup-storage.js";

describeEmbeddedPostgres("a Retry on another server that takes the sandbox of a warm conversation", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  // Several servers can share the work of a deployment, or each does its own: the same holds for both.
  describe.each([["servers that share the work", "true"], ["servers that don't share it", ""]])("%s", (_servers, shared) => {
    let t: Awaited<ReturnType<typeof refusingSandboxTask>>, other: Awaited<ReturnType<typeof t.otherServer>>, leave: undefined | (() => Promise<void>);
    beforeEach(async () => {
      if (!boxSupported) return;
      // joinServers below owns the coordinator, not the sandbox fixture.
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "false");
      t = await refusingSandboxTask(fixture);
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", shared);
      t.provider.reopenRecordedFolder = true;
      leave = await joinServers(t.db, fixture.current.temporary.connectionString);
      other = await t.otherServer();
    });
    afterEach(async () => { await leave?.(); leave = undefined; await t?.close(); });

    const saves = async (runId: string) => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, runId)))
      .filter(save => save.status === "current");
    /** Every file that a new sandbox would get from the save of this run. */
    async function savedFiles(runId: string) {
      const [save] = await saves(runId), backupRoot = await mkdtemp(join(fixture.current.runtimeRoot, "opened-"));
      expect(await restoreDurableNativeHarnessBackup({ db: t.db, storage: durableNativeHarnessStorage()!, companyId: t.companyId,
        scopeDigest: save!.scopeDigest, backupRoot })).toBe(true);
      const files = (await readdir(backupRoot, { recursive: true, withFileTypes: true })).filter(entry => entry.isFile());
      return Promise.all(files.map(file => readFile(join(file.parentPath, file.name), "utf8")));
    }
    const closed = async (runId: string) => ((await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0]
      ?.failureDetail as { warmSessionClosed?: unknown } | null)?.warmSessionClosed !== undefined;
    const failedCloses = (runId: string) => t.db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, runId),
      eq(heartbeatRunEvents.eventType, "native.warm_session_close_failed")));
    /** The save that the sandbox's lease of this run names: from there a lost sandbox gets its conversation back. */
    const stampOf = async (runId: string) => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, runId)))
      .map(lease => (lease.metadata?.nativeHarnessBackup as { normalizedSessionId?: string } | undefined)?.normalizedSessionId);
    const launchesOf = (run: { runnerInstanceId: string | null }) => t.launches.filter(id => id === run.runnerInstanceId).length;
    /** The first turn ends well on the other server, which keeps its conversation warm. */
    async function firstTurn(saved: boolean | (() => Promise<unknown>) = true) {
      // A warm conversation is saved right after its turn. That save can be slow: here its copy is held until this says so.
      let held = 0;
      if (typeof saved === "function") t.provider.refuse = async ({ direction, from }) => {
        if (direction === "out" && from.includes("/sessions/") && ++held) await saved();
        return false;
      };
      // Or it can be refused, and then only the sandbox has the turn.
      else if (!saved) t.provider.refuse = ({ direction, from }) => direction === "out" && from.includes("/sessions/");
      await t.say("Check March.", {}, other.wakeup);
      const [first] = await t.runs();
      expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
      if (typeof saved === "function") await expect.poll(() => held, { timeout: 60_000 }).toBeGreaterThan(0);
      else if (saved) await expect.poll(async () => (await saves(first!.id)).length, { timeout: 60_000 }).toBe(1);
      else {
        await expect.poll(() => t.transfers.some(transfer => transfer.refused), { timeout: 60_000 }).toBe(true);
        expect(await saves(first!.id)).toEqual([]);
      }
      return first!;
    }
    /** What the task's Retry does on the server that takes the request, as its route asks for it. */
    async function pressRetry(observedRunId: string) {
      await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
      const receipt = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner, actorSource: "session",
        idempotencyKey: randomUUID(), observedRunId });
      expect(receipt).toMatchObject({ accepted: true, stale: false });
      await t.heartbeat.resumeTaskRetry(t.companyId, receipt.requestId!);
    }

    boxIt.each([["was saved", "before"], ["is saved while the new turn is at work", "meanwhile"], ["is saved when the new turn is over", "afterwards"],
      ["is saved when the new turn is over, also when its first save was still on the way as the close began", "afterwards", "slow"]] as const)(
    "is left to it: no second Runner is started, the old session is closed, and its last turn %s", async (_when, save, slow?) => {
      const newTurnSaved = async () => { const [, next] = await t.runs(); return next?.status === "succeeded" ? (await saves(next.id)).length : 0; };
      const first = await firstTurn(slow ? () => expect.poll(newTurnSaved, { timeout: 120_000 }).toBe(1) : save === "before");
      expect(launchesOf(first)).toBe(1);
      const decided = async () => launchesOf(first) > 1 || await closed(first.id);
      const folder = createHash("sha256").update(first.nativeSessionId!).digest("hex");
      const ended = async () => (await t.runs()).every(run => run.status === "succeeded");
      const besideNewTurn: string[] = [];
      let newSave: Awaited<ReturnType<typeof saves>> | undefined;
      // The new run ends when the first server has decided what to do about the end of its Runner, or that server's save waits for the new run.
      t.provider.refuse = async ({ direction, from }) => {
        const old = from.includes(folder);
        if (direction === "out" && from.includes("/sessions/") && old === (save === "afterwards")) await expect.poll(old ? ended : decided, { timeout: 60_000 }).toBe(true);
        if (direction === "out" && from.includes("/sessions/") && old && save === "meanwhile") {
          // The old conversation is copied while the new one is in the middle of its turn: its Runner writes in the same sandbox.
          await expect.poll(async () => (await t.turns()).length, { timeout: 60_000 }).toBe(2);
          besideNewTurn.push((await t.runs())[1]!.status);
        }
        if (direction === "out" && from.includes("/sessions/") && old && save === "afterwards") {
          const newRun = (await t.runs())[1]!;
          await expect.poll(async () => (newSave = await saves(newRun.id)).length, { timeout: 60_000 }).toBe(1);
        }
        return false;
      };
      const from = Date.now(); let before = "", most = 0, watching = true;
      const look = async () => { const runners = [...t.boxes.values()].map(box => box.runners()); most = Math.max(most, ...runners);
        const now = `Runners in the sandbox ${runners.join("+")}; launches of the old one ${launchesOf(first)}; old session closed ${await closed(first.id)}; runs ${(await t.runs()).map(run => run.status).join(", ")}; turns at the model ${(await t.turns()).length}`;
        if (now !== before) { before = now; process.stdout.write(`TWO ${save}${slow ? " slow" : ""} +${((Date.now() - from) / 1000).toFixed(1)} s: ${now}\n`); } };
      const watcher = (async () => { while (watching) { await look().catch(error => process.stdout.write(`TWO look: ${String(error).slice(0, 100)}\n`)); await new Promise(resolve => setTimeout(resolve, 250)); } })();
      try {
      await pressRetry(first.id);
      await expect.poll(async () => (await t.drain()).map(run => run.status), { timeout: 240_000 }).toEqual(["succeeded", "succeeded"]);
      await expect.poll(decided, { timeout: 240_000 }).toBe(true);
      } finally { watching = false; await watcher; process.stdout.write(`TWO ${save}${slow ? " slow" : ""} END +${((Date.now() - from) / 1000).toFixed(1)} s: at most ${most} Runners at once in one sandbox\n`); }
      const [, second] = await t.runs();
      expect(launchesOf(first), "launches of the old Runner").toBe(1);
      expect(launchesOf(second!), "launches of the new Runner").toBe(1);
      expect([...t.boxes.values()].map(box => box.runners())).toEqual([1]);
      expect(await closed(first.id)).toBe(true);
      expect(await failedCloses(first.id)).toEqual([]);
      expect(await saves(first.id)).toHaveLength(1);
      if (save === "meanwhile") {
        expect(besideNewTurn).not.toEqual([]);
        expect([...new Set(besideNewTurn)]).toEqual(["running"]);
      }
      // The save of the old conversation has its own files only, also when it was made beside the new one.
      const [oldTalk, newTalk] = (await t.opens()).map(open => open.thread), files = await savedFiles(first.id);
      expect(files.some(text => text.includes(oldTalk!))).toBe(true);
      expect(files.filter(text => [newTalk!, second!.id, second!.nativeSessionId!, second!.runnerInstanceId!].some(name => text.includes(name)))).toEqual([]);
      // The new conversation is its own: nothing of the old one came into it, and its save is still the one its sandbox names.
      expect(second!.nativeSessionId).not.toBe(first.nativeSessionId);
      expect((await t.turns()).map(turn => turn.before)).toEqual([0, 0]);
      expect((await t.opens()).map(open => open.event)).toEqual(["start", "start"]);
      await expect.poll(async () => (await saves(second!.id)).length, { timeout: 60_000 }).toBe(1);
      if (save === "afterwards") expect(await saves(second!.id)).toEqual(newSave);
      // The sandbox's lease names a save just after the save is there.
      await expect.poll(() => stampOf(second!.id), { timeout: 60_000 }).toEqual([second!.nativeSessionId]);
      // So does the task: a late save of the old conversation doesn't bring it back, and the next message goes on in the new one.
      const [saved] = await t.db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, t.issueId));
      expect([saved!.sessionParamsJson?.sessionId, saved!.lastRunId]).toEqual([second!.nativeSessionId, second!.id]);
      await t.say("Can you look at April as well?");
      const third = (await t.drain()).at(-1)!;
      expect([third.status, third.nativeSessionId], third.error ?? "next message").toEqual(["succeeded", second!.nativeSessionId]);
      expect((await t.turns()).map(turn => turn.before)).toEqual([0, 0, 1]);
      // No clean-up of either server takes the old turn's save away again.
      await other.sweep();
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      expect(await saves(first.id)).toHaveLength(1);
      expect((await savedFiles(first.id)).some(text => text.includes(oldTalk!))).toBe(true);
    }, 300_000);

    boxIt("doesn't change what happens without it: a warm Runner that ends by itself is started again, and the next message goes on", async () => {
      const first = await firstTurn();
      // The second line of the Runner's own mark is its process id.
      await t.pluginWorkerManager.call("", "environmentExecute", { providerLeaseId: [...t.boxes.keys()][0], command: "sh",
        args: ["-c", 'kill -9 "$(find /box -name runner-process.identity -exec sed -n 2p {} +)"'] } as never);
      await expect.poll(() => launchesOf(first), { timeout: 60_000 }).toBe(2);
      // The next message comes when the new Runner has signed in, not in the middle of its start.
      await new Promise(resolve => setTimeout(resolve, 5_000));
      expect(await closed(first.id)).toBe(false);
      await t.say("Can you look at April as well?", {}, other.wakeup);
      expect((await t.runs()).map(run => [run.status, run.nativeSessionId])).toEqual([["succeeded", first.nativeSessionId], ["succeeded", first.nativeSessionId]]);
      expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1]);
    }, 300_000);
  });
});
