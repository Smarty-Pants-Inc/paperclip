// Fork: a turn failed, and the close of its session failed as well, because nothing reached the Runner any more. So that turn is in no save,
// and the server then stopped the sandbox. The person's next message comes to another server. It has the conversation soon, and not after ten
// minutes, and it goes on from the last saved turn. Its first start used to fall on what the Runner had left in the sandbox, and the next one
// began a new conversation. Two server processes on one database; real queue, PostgreSQL, object store, executor and Runner. The sandbox
// provider and the model are stand-ins.
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { and, asc, eq, like } from "drizzle-orm";
import { afterEach, describe, expect, vi } from "vitest";
import { agents, environmentLeases, heartbeatRunEvents, issueComments, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { inParts } from "../../__tests__/helpers/test-parts.fork.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { startSharedServerWork } from "../../__tests__/helpers/shared-server-work.fork.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { ENVIRONMENT_CLEANUP_RETRY_MS } from "../environment-cleanup-state.js";
import { hasRemoteTerminationReceipt } from "../remote-execution-termination.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";

const UNSAVED = "New session · Your last turn couldn't be saved, so this goes on in a new conversation. Earlier messages are still available.";
const FAILS = "Check March.", WORDS = "Can you look at April as well?";

describeEmbeddedPostgres("a turn that failed and could not be saved", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = inParts(boxSupported ? realProcessIt : realProcessIt.skip, 2);
  describe.each([["servers that share the work", "true"], ["servers that each do their own", ""]])("%s", (_servers, shared) => {
    let t: Awaited<ReturnType<typeof refusingSandboxTask>>, other: Awaited<ReturnType<typeof t.otherServer>>, ends: (() => Promise<unknown> | void)[] = [], mended = false;
    afterEach(async () => {
      for (const end of ends.splice(0).reverse()) await end();
      // What this case leaves unanswered isn't taken up in the next one: they have one database and one log of the model.
      if (t) await t.db.update(agents).set({ status: "paused" }).where(eq(agents.companyId, t.companyId));
      await t?.close();
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", undefined);
    }, 120_000);

    /** This task's sandboxes, the oldest first. The provider can have others: a server that shares the work takes up what an earlier case left open. */
    const sandboxes = async () => (await t.db.select({ id: environmentLeases.providerLeaseId }).from(environmentLeases).where(eq(environmentLeases.issueId, t.issueId))
      .orderBy(asc(environmentLeases.createdAt))).flatMap(lease => lease.id ?? []);
    const box = async () => t.boxes.get((await sandboxes()).at(-1) ?? "");
    const closes = async (runId: string) => (await t.db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, runId),
      eq(heartbeatRunEvents.eventType, "native.warm_session_close_failed")))).map(row => row.payload?.failureKind);
    const saves = async () => (await t.db.select().from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.issueId, t.issueId), eq(nativeHarnessBackups.status, "current")))).map(row => row.runId);
    const seen = async () => JSON.stringify({ runs: (await t.runs()).map(run => `${run.status} ${run.errorCode ?? "-"} ${run.nativeSessionId?.slice(0, 6)} ${run.error?.slice(0, 200) ?? ""}`),
      opens: await t.opens(), before: (await t.turns()).map(turn => turn.before), runners: (await box())?.runners(), holds: (await t.holds()).map(hold => `${hold.cause} ${hold.status} ${hold.outcome}`),
      sandboxes: (await t.runs()).map(run => [run.id, (run.runnerProfileJson?.lastSavedTurn as { sandbox?: string } | undefined)?.sandbox]),
      leases: (await t.db.select().from(environmentLeases).where(eq(environmentLeases.issueId, t.issueId))).map(lease => `${lease.heartbeatRunId} ${lease.providerLeaseId} ${lease.status} ${lease.cleanupStatus}`) }, null, 1);

    /** The turn fails on the other server. From its beginning on nothing reaches the Runner, so it can't be told to stop and save. The
     * sandbox's first stop is undone by a command that comes too late. After the next one the sandbox starts anew, with every file on its disk. */
    async function failedTurn(earlier: boolean, runnerLives = false, stopConfirmed = true, during: (() => void) | null = null) {
      mended = false;
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "");
      t = await refusingSandboxTask(fixture, { ownProcesses: true });
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", shared);
      t.provider.reopenRecordedFolder = true;
      let up = new Date(), deaf = false, stops = 0;
      t.provider.files = () => "whole";
      t.provider.upSince = () => up;
      other = await t.otherServer(shared ? { sharesWork: true } : {});
      if (earlier) {
        await t.say("Check February.", {}, other.wakeup);
        expect((await t.runs())[0]!.status, await seen()).toBe("succeeded");
        await expect.poll(saves, { timeout: 60_000 }).toHaveLength(1);
      }
      const log = join(t.controller, "..", "model", "model.jsonl"), turns = (await t.turns()).length;
      const begun = () => { try { return readFileSync(log, "utf8").split("\n").filter(line => line.includes('"event":"turn"')).length > turns; } catch { return false; } };
      t.provider.cutOff = () => !mended && (deaf ||= stops === 0 && begun());
      t.provider.before = async (method, id) => {
        const held = t.boxes.get(id ?? "") as (NonNullable<Awaited<ReturnType<typeof box>>> & { counted?: true }) | undefined;
        if (!held || held.counted) return;
        // Only the sandbox of that turn is like this. Until its lease is written nobody knows whose it is.
        const [first] = await sandboxes();
        if (first !== id || held.counted) return;
        held.counted = true;
        const halt = held.halt;
        held.halt = () => {
          deaf = false;
          held.cut();
          if (!stops++ || !stopConfirmed) throw new Error("Boat stop failed: superseded by a start");
          up = new Date();
          // Some sandboxes go on where they stood when they are woken.
          if (!runnerLives) halt();
        };
      };
      await t.refuseNextTurn("after work");
      void t.say(FAILS, {}, other.wakeup).catch(() => undefined);
      if (during) {
        await expect.poll(() => deaf, { timeout: 60_000 }).toBe(true);
        during();
      }
      const itself = async () => (await t.runs()).find(run => run.status === "failed");
      await expect.poll(async () => (await itself())?.status, { timeout: 120_000 }).toBe("failed").catch(async error => { throw new Error(`${error.message}\n${await seen()}`); });
      const failed = (await itself())!;
      expect(deaf, "nothing reached the Runner").toBe(true);
      const url = fixture.current.temporary.connectionString;
      const signals = deploymentNotifications(t.db, createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: () => undefined }), { directDatabaseUrl: url });
      await signals.ready();
      ends.push(() => signals.stop());
      ends.push(await startSharedServerWork(t.db, t.heartbeat, t.pluginWorkerManager, url, shared === "true"));
      return failed;
    }
    /** What a server does by its own clock. */
    async function serverWorks() {
      // Servers that share the work do this for each other in their passes.
      if (!shared) {
        await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 5 * 60_000 });
        await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: ENVIRONMENT_CLEANUP_RETRY_MS });
      }
      await settleUnrecoverableExecutions(t.db, new Date());
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.promoteDueScheduledRetries(new Date());
      await t.heartbeat.resumeQueuedRuns();
    }
    /** Until then a start doesn't get the sandbox of the failed turn, but another one. */
    async function sandboxStopped(runId: string) {
      await expect.poll(async () => { await serverWorks(); return hasRemoteTerminationReceipt((await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, runId)))[0]!); },
        { timeout: 200_000, interval: 500 }).toBe(true);
    }
    async function answered(within: number) {
      const from = Date.now();
      while (Date.now() - from < 200_000 && await t.heard(WORDS) === 0) {
        await serverWorks();
        await new Promise(resolve => setTimeout(resolve, 500));
      }
      const seconds = (Date.now() - from) / 1_000;
      await expect.poll(async () => (await t.runs()).at(-1)!.status, { timeout: 60_000 }).toBe("succeeded").catch(async error => { throw new Error(`${error.message}\n${await seen()}`); });
      process.stdout.write(`SEEN after ${seconds} s ${await seen()}\n`);
      expect.soft(await t.heard(WORDS), await seen()).toBe(1);
      expect.soft(seconds, "seconds").toBeLessThan(within);
      expect.soft((await box())?.runners(), "one Runner in the sandbox").toBeLessThanOrEqual(1);
    }
    /** The run whose turn failed is one of them. */
    const fell = async () => (await t.runs()).filter(run => run.status === "failed").length;
    const notices = async () => (await t.db.select({ body: issueComments.body }).from(issueComments).where(and(eq(issueComments.issueId, t.issueId), like(issueComments.clientRequestId, "last-saved-turn:%")))).map(row => row.body);
    /** What the task's page says when a new conversation answers. Nobody may have to find that out. */
    const toldOfNewSession = async () => (await t.db.select({ body: issueComments.body }).from(issueComments).where(and(eq(issueComments.issueId, t.issueId), like(issueComments.body, "New session ·%")))).map(row => row.body);

    boxIt("gives the next message on another server its conversation, from the last saved turn", async () => {
      const failed = await failedTurn(true);
      await t.say(WORDS);
      await answered(60);
      expect.soft(await closes(failed.id)).toContain("runner_did_not_stop");
      expect.soft(await fell(), "no start fell").toBe(1);
      expect.soft((await t.opens()).filter(open => open.event === "start"), "one conversation").toHaveLength(1);
      const last = (await t.turns()).at(-1)!;
      expect.soft(last.before, "turns the model already knew").toBe(1);
      expect.soft(last.text, "the words of the turn that failed").toContain(FAILS);
      expect.soft(await notices(), "the person is told").toHaveLength(1);
      // A start that comes before the stop is confirmed has another sandbox.
      const [lease] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, failed.id));
      if (new Set(await sandboxes()).size === 1) expect.soft(lease!.metadata?.remoteExecutionTermination, "its sandbox was stopped").toMatchObject({ state: "stopped" });
    }, 500_000);

    boxIt("does the same when the server that held the session is gone", async () => {
      await failedTurn(true);
      other.child.kill("SIGKILL");
      // Nobody may be left to stop the sandbox. The next server reaches the Runner again.
      mended = true;
      await t.say(WORDS);
      await answered(120);
      expect.soft((await t.opens()).filter(open => open.event === "start"), "one conversation").toHaveLength(1);
      expect.soft((await t.turns()).at(-1)!.before, "turns the model already knew").toBeGreaterThan(0);
    }, 500_000);

    boxIt("lets the next message on another server begin a new conversation when it was the first turn", async () => {
      await failedTurn(false);
      await t.say(WORDS);
      await answered(60);
      expect.soft(await fell(), "no start fell").toBe(1);
      const last = (await t.turns()).at(-1)!;
      expect.soft(last.before).toBe(0);
      expect.soft(await toldOfNewSession(), "the person is told, and why").toEqual([UNSAVED]);
      expect.soft(last.text, "the words of the turn that failed").toContain(FAILS);
    }, 500_000);

    boxIt("begins a new conversation when the sandbox doesn't say what is left in it", async () => {
      // From before the turn fails: the server's own retry can start before the message does, and it looks as well.
      let looked = 0;
      await failedTurn(true, false, true, () => {
        t.provider.answersCommand = args => args.includes("paperclip-runner-left-in-sandbox") && ++looked ? { exitCode: 1 } : undefined;
        // Nor does the sandbox name a restart, which would do for a turn whose end the server never heard of.
        t.provider.upSince = () => new Date(0);
      });
      const [first] = (await t.opens()).filter(open => open.event === "start");
      await t.say(WORDS);
      await answered(90);
      expect.soft(looked, "asked, not assumed").toBeGreaterThan(0);
      expect.soft((await t.opens()).filter(open => open.event === "start"), "two conversations").toHaveLength(2);
      expect.soft(await toldOfNewSession(), "the person is told, and why").toEqual([UNSAVED]);
      expect.soft((await t.opens()).filter(open => open.event === "resume" && open.thread === first!.thread), "the first one isn't opened again").toEqual([]);
      expect.soft(await notices(), "nobody is told that it goes on").toEqual([]);
    }, 500_000);

    // The receipt says that the sandbox stopped, not that nothing in it goes on when it wakes. Two Runners must never write one conversation.
    boxIt("doesn't open the conversation again while its Runner is still there", async () => {
      const failed = await failedTurn(true, true);
      await sandboxStopped(failed.id);
      void t.say(WORDS).catch(() => undefined);
      await expect.poll(async () => { await serverWorks(); const next = (await t.runs()).find(run => run.createdAt > failed.createdAt); return !next || ["running", "queued"].includes(next.status); }, { timeout: 120_000, interval: 500 }).toBe(false);
      for (const from = Date.now(); Date.now() - from < 20_000;) { await serverWorks(); await new Promise(resolve => setTimeout(resolve, 500)); }
      expect.soft((await t.runs()).filter(run => run.createdAt > failed.createdAt && run.nativeSessionId === failed.nativeSessionId && run.status === "succeeded"), await seen()).toEqual([]);
      expect.soft((await t.opens()).filter(open => open.event === "resume"), "the conversation isn't opened a second time").toEqual([]);
      expect.soft(await notices()).toEqual([]);
    }, 500_000);

    boxIt("gives the next message on the same server its conversation, from the last saved turn", async () => {
      await failedTurn(true);
      void t.say(WORDS, {}, other.wakeup).catch(() => undefined);
      await answered(60);
      expect.soft(await fell(), "no start fell").toBe(1);
      expect.soft((await t.opens()).filter(open => open.event === "start"), "one conversation").toHaveLength(1);
      expect.soft((await t.turns()).at(-1)!.before).toBe(1);
    }, 500_000);

    // No start gets a sandbox whose stop was never confirmed, so the message has another one. The server that holds the session of the failed
    // turn can't save it any more. The message used to wait ten minutes for it, then its start fell, and a person had to go on.
    boxIt.each(["another server", "the same server"] as const)("goes on in another sandbox when the stop is never confirmed: the message comes to %s", async where => {
      const failed = await failedTurn(true, false, false);
      void t.say(WORDS, {}, where === "another server" ? undefined : other.wakeup).catch(() => undefined);
      await answered(60);
      const [lease] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, (await t.runs()).at(-1)!.id));
      expect.soft(lease!.providerLeaseId, "another sandbox").not.toBe((await sandboxes())[0]);
      expect.soft(await fell(), "no start fell").toBe(1);
      expect.soft((await t.opens()).filter(open => open.event === "start"), "one conversation").toHaveLength(1);
      const last = (await t.turns()).at(-1)!;
      expect.soft(last.before, "turns the model already knew").toBe(1);
      expect.soft(last.text, "the words of the turn that failed").toContain(FAILS);
      expect.soft(last.text, "the files of the failed turn stayed behind").toContain("Its files can be missing from your folder");
      expect.soft(await notices(), "the person is told").toHaveLength(1);
      expect.soft((await t.runs()).at(-1)!.id).not.toBe(failed.id);
    }, 500_000);

    boxIt("begins a new conversation in another sandbox when the stop of the first turn's is never confirmed", async () => {
      await failedTurn(false, false, false);
      await t.say(WORDS);
      await answered(60);
      expect.soft(await fell(), "no start fell").toBe(1);
      const last = (await t.turns()).at(-1)!;
      expect.soft(last.before).toBe(0);
      expect.soft(await toldOfNewSession(), "the person is told, and why").toEqual([UNSAVED]);
      expect.soft(last.text, "the words of the turn that failed").toContain(FAILS);
    }, 500_000);

    // Until the next turn has a process of its own, its run names the one of the turn before, and that is gone. Two servers serve together in every upgrade.
    boxIt("lets the other server start the next turn while this one clears the locks of lost runs", async () => {
      await failedTurn(true, false, false);
      let clearing = true;
      const clears = (async () => { while (clearing) { await t.heartbeat.sweepStaleIssueLocks(); await new Promise(resolve => setTimeout(resolve, 50)); } })();
      ends.push(async () => { clearing = false; await clears; });
      void t.say(WORDS, {}, other.wakeup).catch(() => undefined);
      await answered(60);
      expect.soft((await t.runs()).map(run => run.status), await seen()).toEqual(["succeeded", "failed", "succeeded"]);
    }, 500_000);

    // Written while the turn still ran, the message follows the failed run as its repeat. That one waited for the stop, for as long as it wasn't confirmed.
    boxIt.each([["behind a saved turn, on another server", true, false], ["behind a saved turn, on the same server", true, true], ["in the first turn", false, false]] as const)(
      "hears a message that came before the turn failed, when the stop is never confirmed: %s", async (_where, saved, same) => {
      await failedTurn(saved, false, false, () => void t.say(WORDS, {}, same ? other.wakeup : undefined).catch(() => undefined));
      await answered(60);
      expect.soft(await fell(), "no start fell").toBe(1);
      expect.soft((await t.turns()).at(-1)!.before, "turns the model already knew").toBe(saved ? 1 : 0);
      if (!saved) expect.soft(await toldOfNewSession(), "the person is told, and why").toEqual([UNSAVED]);
    }, 500_000);
  });
});
