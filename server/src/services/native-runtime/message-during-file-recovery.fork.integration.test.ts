// Fork: the files of a finished turn could not be saved, and the server recovers them later. A person's message that comes
// meanwhile waits. Then the recovered result closes the task, and the message still gets its answer.
// Real queue, worker, PostgreSQL, routes, executor and Runner; the sandbox provider is a stand-in at its plug-in's RPC edge.
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { agents, agentWakeupRequests, environmentLeases, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider-hq.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { WARM_CLOSE_HOLD_MS } from "../warm-close-owed.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";
import { resolveCommittedNativeRecoveryNotices } from "./native-recovery-notices.js";

const WORDS = "Check April too.";
const BETWEEN = "between two tries", READING = "while the files are read";

describeEmbeddedPostgres("a person's message while the files of an ended run are recovered", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  // The hooks run in this order: close the task while its database is still open.
  afterEach(async () => {
    if (!t) return;
    // The next case advances the clock of the whole database, and the recovery has two places. This one's task is over by then.
    await t.db.delete(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, t.issueId));
    await t.db.update(issues).set({ status: "cancelled" }).where(eq(issues.id, t.issueId));
    for (const { id, status } of await t.runs()) {
      if (status === "queued" || status === "scheduled_retry") await t.heartbeat.cancelRun(id, "Stopped").catch(() => undefined);
    }
    await t.close();
  });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  beforeEach(async () => { if (boxSupported) t = await refusingSandboxTask(fixture); });

  function board() {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId] }; next(); });
    app.use("/api", issueRoutes(t.db, createStorageService(createLocalDiskStorageProvider(join(fixture.current.runtimeRoot, "test-http"))),
      { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    return request(app);
  }

  /** What the server does with an ended run at intervals, with every wait it recorded already over. */
  async function finishRun() {
    const last = (await t.runs()).at(-1)!;
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) }).where(eq(nativeRunFinalizations.runId, last.id));
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.heartbeat.drainActiveRunExecutions();
  }
  async function pass() {
    const later = new Date(Date.now() + 60 * 60_000);
    await finishRun();
    await settleUnrecoverableExecutions(t.db, later);
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    await t.heartbeat.promoteDueScheduledRetries(later);
    // Nothing starts on the task while the ended run's sandbox still has its cleanup before it.
    await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    await t.db.update(agentWakeupRequests).set({ updatedAt: new Date(Date.now() - 120_000) })
      .where(and(eq(agentWakeupRequests.agentId, t.agentId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
    await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
    await t.drain();
  }
  /** The server's own recovery has its next try. */
  async function recoverFiles() {
    await t.db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence}, '{systemRecovery,nextAttemptAt}', '1'::jsonb)` })
      .where(sql`${issueRecoveryActions.sourceIssueId} = ${t.issueId} and ${issueRecoveryActions.evidence}#>>'{systemRecovery,state}' = 'scheduled'`);
    const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
    await Promise.all(await reconcileRetainedWorkspaces(t.db, runtime, t.heartbeat.resumeRemoteStopComments, true) ?? []);
  }
  const recovery = async () => (await t.holds()).map(hold => (hold.evidence.systemRecovery as { state?: string } | undefined)?.state);
  const task = async () => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!;
  const parked = async () => (await t.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, t.agentId),
    eq(agentWakeupRequests.status, "deferred_issue_execution"))));

  /** A finished turn whose files the provider refuses until its run ends. The provider works again, and the message comes while
   * the server's recovery reads them, or before that, between two of its tries. Then the recovery has the files. */
  async function messageDuringRecovery(when: typeof BETWEEN | typeof READING, where: "this server" | "another server", then?: () => Promise<void>) {
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    const [box] = t.boxes.keys();
    t.provider.reopenRecordedFolder = true;
    await t.writeMonthOnNextTurn();
    t.provider.refuse = tr => tr.providerLeaseId === box && tr.direction === "out" && tr.to.endsWith("/workspace.pcws");
    await t.say("The second turn, not saved.");
    const second = (await t.drain()).at(-1)!;
    const row = async () => (await t.runs()).find(run => run.id === second.id)!;
    for (let i = 0; i < 5 && (await row()).status === "running"; i++) await finishRun();
    expect(await row()).toMatchObject({ status: "failed", errorCode: "native_workspace_sync_out_retry_exhausted" });
    await expect.poll(recovery, { timeout: 30_000 }).toContain("scheduled");
    // The recovery clock alone doesn't end the warm backup wait. Before a close
    // is marked it runs from run end; after that it runs from the mark.
    const past = new Date(Date.now() - WARM_CLOSE_HOLD_MS - 1_000);
    await t.db.update(heartbeatRuns).set({ finishedAt: past }).where(eq(heartbeatRuns.id, second.id));
    await t.db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata},
      '{warmCloseOwed,since}', to_jsonb(${past.toISOString()}::text))` }).where(eq(environmentLeases.heartbeatRunId, second.id));
    const other = where === "another server" ? await t.otherServer() : null;

    const send = async () => {
      if (other) await t.say(WORDS, {}, other.wakeup);
      else expect((await board().post(`/api/issues/${t.issueId}/comments`).send({ body: WORDS })).status).toBe(201);
      await expect.poll(async () => (await parked()).length, { timeout: 20_000 }).toBe(1);
      await then?.();
    };
    if (when === BETWEEN) {
      await send();
    }
    let go = () => {}, reading = false;
    const gate = new Promise<void>(resolve => { go = resolve; });
    // A conversation backup also calls environmentSyncOut. Only pause the workspace read.
    t.provider.refuse = async tr => {
      if (when === READING && !reading && tr.providerLeaseId === box && tr.direction === "out" && tr.to.endsWith("/workspace.pcws")) {
        reading = true;
        await gate;
      }
      return false;
    };
    try {
      let recovering = recoverFiles(), over = false;
      if (when === READING) {
        // A try that found the sandbox busy is made again.
        await expect.poll(async () => {
          await Promise.race([recovering.then(() => { over = true; }), new Promise(done => setTimeout(done, 250))]);
          if (over && !reading) { over = false; recovering = recoverFiles(); }
          return reading;
        }, { timeout: 60_000 }).toBe(true);
        await send();
      }
      go();
      await recovering;
    } finally { go(); t.provider.refuse = () => false; }
    // Whoever closes the task ends its recovery too. Otherwise a try that found the sandbox busy is made again.
    if (!then) await expect.poll(async () => {
      await recoverFiles();
      const states = (await recovery()).filter(state => state !== undefined);
      return states.length > 0 && states.every(state => state === "complete");
    }, { timeout: 60_000, interval: 500 }).toBe(true);
    expect(await t.heard(WORDS)).toBe(0);
    return second;
  }

  boxIt.each([[BETWEEN, "this server"], [BETWEEN, "another server"], [READING, "this server"], [READING, "another server"]] as const)(
    "is answered once the recovered result has closed the task: message %s, on %s", async (when, where) => {
    const second = await messageDuringRecovery(when, where);
    for (let i = 0; i < 6 && !(await t.heard(WORDS) && (await t.drain()).at(-1)!.status === "succeeded"); i++) await pass();
    const seen = `${(await task()).status}: ${(await t.runs()).map(run => `${run.status} ${run.errorCode ?? "-"}`).join(", ")}; parked ${JSON.stringify((await parked()).map(wake => wake.payload?.executionWait))}`;
    process.stdout.write(`DURING RECOVERY, ${when}, ${where}: heard=${await t.heard(WORDS)} answers=${await t.answerCount()} ${seen}\n`);
    expect(await t.heard(WORDS), seen).toBe(1);
    expect(await t.answerCount()).toBe(3);
    expect(await parked()).toEqual([]);
    const runs = await t.runs();
    expect(runs).toHaveLength(3);
    // The recovered result counts too: that run is not repeated.
    expect(runs.find(run => run.id === second.id)!.status).toBe("succeeded");
    expect(runs.at(-1)!.status).toBe("succeeded");
    expect((await task()).status).toBe("done");
  }, 200_000);

  const slowClose = "reopens and closes the task with the board clock one second behind";
  boxIt.each(([BETWEEN, READING] as const).flatMap(when => (["closes the task during the recovery", "reopens and closes the task after the result",
    slowClose, "cancels the task after the result"] as const).map(how => [how, when] as const)))("stays quiet when the person %s: message %s", async (how, when) => {
    const set = async (status: string) => { const res = await board().patch(`/api/issues/${t.issueId}`).send({ status }); expect(res.status, JSON.stringify(res.body)).toBe(200); };
    await messageDuringRecovery(when, "this server", how.endsWith("recovery") ? () => set("done") : undefined);
    if (!how.endsWith("recovery")) {
      for (let i = 0; i < 5 && (await task()).status !== "done"; i++) await finishRun();
      const closed = await task();
      expect(closed.status).toBe("done");
      expect(await parked(), "the message still waits").toHaveLength(1);
      // The run's decision stays the last one that a run made. Written past the route: that starts the agent when it reopens a task.
      await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
      if (how === slowClose) {
        // Only the board PATCH sees the slow clock. Anchor it to the run's close so load cannot erase the skew.
        const boardTime = closed.completedAt!.getTime() - 1_000;
        vi.useFakeTimers({ toFake: ["Date"], now: boardTime });
        try { await set("done"); } finally { vi.useRealTimers(); }
        expect((await task()).completedAt?.getTime()).toBe(boardTime);
      } else {
        await set(how.startsWith("cancels") ? "cancelled" : "done");
      }
      const reclosed = await task();
      expect(reclosed.lastStatusDecisionId).toBe(closed.lastStatusDecisionId);
      expect(reclosed.statusVersion).toBeGreaterThan(closed.statusVersion);
    }
    for (let i = 0; i < 3; i++) await pass();
    expect(await t.heard(WORDS)).toBe(0);
    expect((await task()).status).toBe(how.startsWith("cancels") ? "cancelled" : "done");
  }, 200_000);

  /** What an admin sets on the agent's page. */
  const wakeOnDemand = (on: boolean) => t.db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: on } } }).where(eq(agents.id, t.agentId));
  boxIt.each([BETWEEN, READING] as const)("stays saved while the agent may not be woken on demand, and is answered once it may again: message %s", async when => {
    await messageDuringRecovery(when, "this server");
    await wakeOnDemand(false);
    for (let i = 0; i < 4; i++) await pass();
    expect(await t.heard(WORDS)).toBe(0);
    expect((await task()).status).toBe("done");
    expect(await parked(), "it is still saved").toHaveLength(1);
    await wakeOnDemand(true);
    for (let i = 0; i < 6 && !(await t.heard(WORDS) && (await t.drain()).at(-1)!.status === "succeeded"); i++) await pass();
    expect(await t.heard(WORDS)).toBe(1);
    expect(await parked()).toEqual([]);
  }, 200_000);

  boxIt("takes the second hold back only as the server wrote it, not one that was ended otherwise since", async () => {
    const second = await messageDuringRecovery(BETWEEN, "this server");
    for (let i = 0; i < 5 && (await task()).status !== "done"; i++) await finishRun();
    // The second hold. Where the server didn't write one for this message, the run's own hold with its saved files stands for it.
    const cause = "native_continuation_requires_reconciliation", own = (await t.holds()).filter(row => row.evidence.runId === second.id);
    const { id, evidence } = own.find(row => row.cause === cause) ?? own.find(row => (row.evidence.systemRecovery as { state?: string } | undefined)?.state === "complete")!;
    const settled = async (ended: Partial<typeof issueRecoveryActions.$inferInsert>) => {
      await t.db.update(issueRecoveryActions).set({ ...ended, cause, evidence: { ...evidence, filesNotPutBack: true,
        automaticRecovery: { policy: "preserve_without_replay_v1", runId: second.id, replay: "blocked" } } }).where(eq(issueRecoveryActions.id, id));
      await resolveCommittedNativeRecoveryNotices(t.db, { companyId: t.companyId, issueId: t.issueId, runId: second.id });
      const { status, outcome } = (await t.holds()).find(row => row.id === id)!;
      return { status, outcome };
    };
    expect(await settled({ status: "cancelled", outcome: "cancelled" })).toEqual({ status: "cancelled", outcome: "cancelled" });
    expect(await settled({ status: "resolved", outcome: "handed_back" })).toEqual({ status: "resolved", outcome: "handed_back" });
    expect(await settled({ status: "resolved", outcome: "blocked" })).toEqual({ status: "resolved", outcome: "restored" });
  }, 200_000);
});
