// Fork: a turn failed, and the close of its session failed as well, because nothing reached the Runner any more. So that turn is in no save,
// and the server then stopped the sandbox. The person's next message comes to another server. It has the conversation soon, and not after ten
// minutes, and it goes on from the last saved turn. Its first start used to fall on what the Runner had left in the sandbox, and the next one
// began a new conversation. Two server processes on one database; real queue, PostgreSQL, object store, executor and Runner. The sandbox
// provider and the model are stand-ins.
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { and, eq, like } from "drizzle-orm";
import { afterEach, describe, expect, vi } from "vitest";
import { agents, environmentLeases, heartbeatRunEvents, issueComments, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { startSharedServerWork } from "../../__tests__/helpers/shared-server-work.fork.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { ENVIRONMENT_CLEANUP_RETRY_MS } from "../environment-cleanup-state.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";

const FAILS = "Check March.", WORDS = "Can you look at April as well?";

describeEmbeddedPostgres("a turn that failed and could not be saved", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  describe.each([["servers that share the work", "true"], ["servers that each do their own", ""]])("%s", (_servers, shared) => {
    let t: Awaited<ReturnType<typeof refusingSandboxTask>>, other: Awaited<ReturnType<typeof t.otherServer>>, ends: (() => Promise<unknown> | void)[] = [];
    afterEach(async () => {
      for (const end of ends.splice(0).reverse()) await end();
      // What this case leaves unanswered isn't taken up in the next one: they have one database and one log of the model.
      if (t) await t.db.update(agents).set({ status: "paused" }).where(eq(agents.companyId, t.companyId));
      await t?.close();
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", undefined);
    }, 120_000);

    const box = () => [...t.boxes.values()].at(-1)!;
    const closes = async (runId: string) => (await t.db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, runId),
      eq(heartbeatRunEvents.eventType, "native.warm_session_close_failed")))).map(row => row.payload?.failureCode);
    const saves = async () => (await t.db.select().from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.issueId, t.issueId), eq(nativeHarnessBackups.status, "current")))).map(row => row.runId);
    const seen = async () => JSON.stringify({ runs: (await t.runs()).map(run => `${run.status} ${run.errorCode ?? "-"} ${run.nativeSessionId?.slice(0, 6)} ${run.error?.slice(0, 200) ?? ""}`),
      opens: await t.opens(), before: (await t.turns()).map(turn => turn.before), runners: box().runners(), holds: (await t.holds()).map(hold => `${hold.cause} ${hold.status} ${hold.outcome}`) }, null, 1);

    /** The turn fails on the other server. From its beginning on nothing reaches the Runner, so it can't be told to stop and save. The
     * sandbox's first stop is undone by a command that comes too late. After the next one the sandbox starts anew, with every file on its disk. */
    async function failedTurn(earlier: boolean, runnerLives = false) {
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
      t.provider.cutOff = () => deaf ||= stops === 0 && begun();
      t.provider.before = async (method, id) => {
        const held = t.boxes.get(id ?? "") as (ReturnType<typeof box> & { counted?: true }) | undefined;
        if (!held || held.counted) return;
        held.counted = true;
        // Only the sandbox of that turn is like this.
        if ([...t.boxes.values()][0] !== held) return;
        const halt = held.halt;
        held.halt = () => {
          deaf = false;
          held.cut();
          if (!stops++) throw new Error("Boat stop failed: superseded by a start");
          up = new Date();
          // Some sandboxes go on where they stood when they are woken.
          if (!runnerLives) halt();
        };
      };
      await t.refuseNextTurn("after work");
      void t.say(FAILS, {}, other.wakeup).catch(() => undefined);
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
      expect.soft(box().runners(), "one Runner in the sandbox").toBeLessThanOrEqual(1);
    }
    /** The run whose turn failed is one of them. */
    const fell = async () => (await t.runs()).filter(run => run.status === "failed").length;
    const notices = async () => (await t.db.select({ body: issueComments.body }).from(issueComments).where(and(eq(issueComments.issueId, t.issueId), like(issueComments.clientRequestId, "last-saved-turn:%")))).map(row => row.body);

    boxIt("gives the next message on another server its conversation, from the last saved turn", async () => {
      const failed = await failedTurn(true);
      await t.say(WORDS);
      await answered(60);
      expect.soft(await closes(failed.id)).toContain("native_session_close_unrecoverable:suspend_not_completed");
      expect.soft(await fell(), "no start fell").toBe(1);
      expect.soft((await t.opens()).filter(open => open.event === "start"), "one conversation").toHaveLength(1);
      const last = (await t.turns()).at(-1)!;
      expect.soft(last.before, "turns the model already knew").toBe(1);
      expect.soft(last.text, "the words of the turn that failed").toContain(FAILS);
      expect.soft(await notices(), "the person is told").toHaveLength(1);
      const [lease] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, failed.id));
      expect.soft(lease!.metadata?.remoteExecutionTermination, "its sandbox was stopped").toMatchObject({ state: "stopped" });
    }, 500_000);

    boxIt("does the same when the server that held the session is gone", async () => {
      await failedTurn(true);
      other.child.kill("SIGKILL");
      await t.say(WORDS);
      await answered(120);
      expect.soft((await t.opens()).filter(open => open.event === "start"), "one conversation").toHaveLength(1);
      expect.soft((await t.turns()).at(-1)!.before, "turns the model already knew").toBe(1);
    }, 500_000);

    boxIt("lets the next message on another server begin a new conversation when it was the first turn", async () => {
      await failedTurn(false);
      await t.say(WORDS);
      await answered(60);
      expect.soft(await fell(), "no start fell").toBe(1);
      const last = (await t.turns()).at(-1)!;
      expect.soft(last.before).toBe(0);
      expect.soft(last.text, "the words of the turn that failed").toContain(FAILS);
    }, 500_000);

    boxIt("begins a new conversation when the sandbox doesn't say what is left in it", async () => {
      await failedTurn(true);
      let looked = 0;
      t.provider.answersCommand = args => args.includes("paperclip-runner-left-in-sandbox") && ++looked ? { exitCode: 1 } : undefined;
      await t.say(WORDS);
      await answered(90);
      expect.soft(looked, "asked, not assumed").toBeGreaterThan(0);
      expect.soft((await t.opens()).filter(open => open.event === "start"), "two conversations").toHaveLength(2);
      expect.soft((await t.turns()).at(-1)!.before).toBe(0);
      expect.soft(await notices(), "nobody is told that it goes on").toEqual([]);
    }, 500_000);

    // The receipt says that the sandbox stopped, not that nothing in it goes on when it wakes. Two Runners must never write one conversation.
    boxIt("doesn't open the conversation again while its Runner is still there", async () => {
      const failed = await failedTurn(true, true);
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
  });
});
