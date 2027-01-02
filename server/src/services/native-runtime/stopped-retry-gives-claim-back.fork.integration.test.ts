// Fork: the server claims a retry of a run before it prepares it. A person's Stop that comes in between ends the run before any executor has
// that claim. The Stop is answered at once, the claim goes back, and the person's next message is answered in the same conversation.
// Real Stop route, queue, worker, PostgreSQL, executor and Runner; only the provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, it, vi } from "vitest";
import { heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider-hq.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { crossProcessWorkEnabled } from "../cross-process-work.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { registerEnvironmentCleanupWork } from "../environment-cleanup-work.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { reconcileAbandonedExecutionControl } from "../execution-control-reconciliation.js";
import { executionControlSchedule, registerExecutionControlWork } from "../execution-control-work.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import * as preparation from "../heartbeat/agent-directory-busy.js";
import { PROCESS_START_REQUESTED } from "../native-process-start-events.js";
import { registerWorkspaceRecoveryWork } from "../workspace-recovery-work.js";
import { NativeControllerRecoveryWaitingError } from "./native-controller-recovery.js";
import { nextAbandonedNativeOwnerReleaseAt, releaseAbandonedNativeOwners, resetAbandonedNativeOwnerReleaseForTests,
  settleUnstartedNativeSessionResume } from "./native-failed-run-owner-release.js";
import * as warmOwner from "./remote-warm-session-recovery.js";

describeEmbeddedPostgres("the claim of a retry that a Stop ends while it is prepared", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;

  /** The server's own background work, as index.ts registers it: a saved message is released by it and by nothing else. */
  async function startServer({ db, heartbeat, pluginWorkerManager }: Task) {
    const work = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: () => undefined }), run = () => true;
    const due = executionControlSchedule(db);
    registerExecutionControlWork(work, [
      { queue: DELIVERY_QUEUES.executionFinalization, run: () => reconcileAbandonedExecutionControl(db), next: due.finalization },
      { queue: DELIVERY_QUEUES.executionDisposition, run: () => settleUnrecoverableExecutions(db), next: due.disposition },
      { queue: DELIVERY_QUEUES.executionContinuation, run: () => deliverReconciledExecutions(db, heartbeat.wakeup), next: due.continuation },
    ], run);
    await Promise.all([
      registerEnvironmentCleanupWork(db, work, { canRun: run, minimumSpacingMs: 1_000,
        sweepPending: async backoffMs => { await heartbeat.sweepPendingCleanupLeases({ backoffMs }); } }),
      registerWorkspaceRecoveryWork(db, work, environmentRuntimeService(db, { pluginWorkerManager }), heartbeat.resumeRemoteStopComments, run),
      heartbeat.registerResidualRecoveryWork(work, run), heartbeat.registerIssueStateRecoveryWork(work, run),
      heartbeat.registerDeferredReceiptWork(work, run), heartbeat.registerRunDispatchWork(work, run),
      heartbeat.registerScheduledRetryCancellationWork(work, run), heartbeat.registerNativeWorkspaceFinalizationWork(work, run),
      heartbeat.registerNativeEnvironmentSettlementWork(work, run), heartbeat.registerNativeResultCommitWork(work, run),
      heartbeat.registerUnsafeWorkspaceExportWork(work, run), heartbeat.registerCancelledWorkspacePreservationWork(work, run),
    ].map(pass => pass.ready));
    return work;
  }

  /** The board's own Stop route, as the signed-in person: the status it answers with. */
  function pressStop(t: Task, runId: string): Promise<number> {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: false } as never;
      next();
    });
    app.use("/api", agentRoutes(t.db, { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    return request(app).post(`/api/heartbeat-runs/${runId}/cancel`).send({}).then(response => response.status);
  }

  const claim = async (t: Task, runId: string) => (await t.db.select({ owner: nativeRunFinalizations.leaseOwner, attempt: nativeRunFinalizations.attempt })
    .from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0]!;

  type Stopped = { run: () => Promise<typeof heartbeatRuns.$inferSelect>; answer: Promise<number> };
  /** One answered turn, then a message whose run the server tries twice. The person presses Stop while the second try is prepared,
   * and that preparation then ends by itself. */
  async function stopWhilePrepared(body: (t: Task, stopped: Stopped) => Promise<void>, at: { before?: (t: Task, runId: string) => Promise<unknown>;
    after?: (t: Task) => Promise<unknown> } = {}) {
    const t = await refusingSandboxTask(fixture, { agentFiles: true }), prepare = preparation.prepareWithAgentDirectoryDeferral;
    const prepares = vi.spyOn(preparation, "prepareWithAgentDirectoryDeferral"), waits = vi.spyOn(warmOwner, "waitForWarmPredecessorOfSameRunRetry");
    let work: Awaited<ReturnType<typeof startServer>> | undefined, answer: Promise<number> | undefined, tries = 0, id = "";
    let failure: unknown;
    const run = async () => (await t.runs()).find(row => row.id === id)!;
    try {
      const [first] = await t.wake();
      expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
      work = await startServer(t);
      // Another server still has the conversation open, so this one tries the same run again a moment later.
      waits.mockImplementationOnce(async () => { throw new NativeControllerRecoveryWaitingError(new Date()); });
      prepares.mockImplementation(async (files, options) => {
        if (++tries === 2) try {
          id = (await t.runs()).at(-1)!.id;
          expect(await claim(t, id)).toEqual({ owner: expect.stringContaining(":resume:"), attempt: 0 });
          await at.before?.(t, id);
          answer = pressStop(t, id);
          await expect.poll(async () => (await run()).resultJson?.nativeCancellation, { timeout: 15_000 }).toBeTruthy();
          await at.after?.(t);
        } catch (error) { failure = error; }
        return prepare(files, options);
      });
      await t.say("Check April too.");
      await expect.poll(() => tries, { timeout: 60_000 }).toBeGreaterThan(1);
      await expect.poll(async () => (await run())?.status, { timeout: 60_000 }).toBe("cancelled");
      expect(failure, "the second try was claimed, and the Stop was recorded").toBeUndefined();
      await body(t, { run, answer: answer! });
    } finally {
      prepares.mockRestore();
      waits.mockRestore();
      await answer?.catch(() => undefined);
      await work?.stop();
      await t.close();
    }
  }

  boxIt.each(["once the run has ended", "while it is still prepared"])("goes back, and a message written %s is answered in the same conversation", async when => {
    const next = (t: Task) => t.say("Only April, please."), early = when === "while it is still prepared";
    await stopWhilePrepared(async (t, stopped) => {
      expect(await stopped.answer, "what the person who pressed Stop is told").toBe(200);
      // A claim of twenty minutes.
      await expect.poll(async () => claim(t, (await stopped.run()).id), { timeout: 15_000 }).toEqual({ owner: null, attempt: 0 });
      if (!early) await next(t);
      await expect.poll(() => t.heard("Only April, please."), { timeout: 45_000 }).toBe(1);
      await expect.poll(async () => (await t.runs()).at(-1)!.status, { timeout: 30_000 }).toBe("succeeded");
      // A message that came first can wait until the stopped run has given the folder back: such a wait is a run of its own that began nothing.
      const runs = (await t.runs()).filter(run => run.errorCode !== "workspace_busy");
      expect(runs.map(run => run.status), "the stopped run is not started again").toEqual(["succeeded", "cancelled", "succeeded"]);
      expect(runs.map(run => run.nativeSessionId), "one conversation").toEqual(runs.map(() => runs[0]!.nativeSessionId));
      expect((await t.turns()).map(turn => turn.before), "turns the model already knew").toEqual([0, 1]);
      expect(await t.heard("Only April, please."), "answered once").toBe(1);
      expect((await t.holds()).filter(hold => ["active", "escalated"].includes(hold.status)), "nothing is left for anybody to settle").toEqual([]);
    }, early ? { after: next } : {});
  }, 240_000);

  boxIt("stays with a run that had asked for a Runner: its hold and its unconfirmed Stop are left as they are", () => stopWhilePrepared(async (t, stopped) => {
    await t.heartbeat.drainActiveRunExecutions();
    const run = await stopped.run(), { dispatchState } = run.resultJson!.nativeCancellation as { dispatchState: string };
    if (crossProcessWorkEnabled()) {
      expect(dispatchState, "nobody can say that its Runner has stopped").toBe("pending");
      expect((await claim(t, run.id)).owner).toContain(":resume:");
    } else expect((await t.holds()).map(hold => [hold.cause, hold.evidence.runId])).toContainEqual(["native_continuation_requires_reconciliation", run.id]);
    expect(await settleUnstartedNativeSessionResume(t.db, { runId: run.id, leaseOwner: (await claim(t, run.id)).owner ?? "", attempt: 0 })).toBe(false);
    expect(await t.turns(), "no turn began").toHaveLength(1);
  }, { before: (t, runId) => t.db.insert(heartbeatRunEvents).values({ companyId: t.companyId, agentId: t.agentId, runId, seq: 100_000, eventType: PROCESS_START_REQUESTED }) }), 240_000);

  // The edges of the claim itself, on the database's own rows.
  const mine = { leaseOwner: `default:resume:${randomUUID()}`, attempt: 0 };
  async function stoppedRetry(what: string, { held = mine, status = "cancelled", event, expiresInMs = 20 * 60_000 }: {
    held?: typeof mine; status?: string; event?: string; expiresInMs?: number }) {
    const { db, runId } = await fixture.seedRun(`STOPPED-RETRY-${what.replace(/\W+/g, "-").toUpperCase()}`);
    const { companyId, agentId } = fixture.current;
    const row = and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId));
    await db.update(heartbeatRuns).set({ status, finishedAt: status === "cancelled" ? new Date() : null }).where(eq(heartbeatRuns.id, runId));
    if (event) await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId, seq: 1_000, eventType: event });
    const [before] = await db.update(nativeRunFinalizations).set({ phase: "observed", ...held, leaseExpiresAt: new Date(Date.now() + expiresInMs) })
      .where(row).returning();
    return { db, runId, before, after: async () => (await db.select().from(nativeRunFinalizations).where(row))[0]! };
  }
  const givenBack = { phase: "terminal_failure", failureCode: "native_retry_cancelled", nextAttemptAt: null, leaseOwner: null, leaseExpiresAt: null, attempt: 0 };

  it("gives the claim back once when two ask in the same moment", async () => {
    const f = await stoppedRetry("two at once", {});
    const asked = await Promise.all([1, 2].map(() => settleUnstartedNativeSessionResume(f.db, { runId: f.runId, ...mine })));
    expect(asked.filter(Boolean)).toHaveLength(1);
    expect(await f.after()).toMatchObject(givenBack);
  });

  it.each([
    { what: "the claim of another try", held: { ...mine, attempt: 1 } },
    { what: "a claim that an executor has taken over", held: { ...mine, attempt: 1 }, gives: { ...mine, attempt: 1 } },
    { what: "the claim of another owner", held: { ...mine, leaseOwner: `default:resume:${randomUUID()}` } },
    { what: "the claim of a run that goes on", status: "running" },
    { what: "the claim of a run that had asked for a Runner", event: PROCESS_START_REQUESTED },
  ])("leaves $what", async ({ what, gives = mine, ...shape }) => {
    const f = await stoppedRetry(what, shape);
    expect(await settleUnstartedNativeSessionResume(f.db, { runId: f.runId, ...gives })).toBe(false);
    expect(await f.after()).toEqual(f.before);
  });

  it("is given back by another server once it has run out, when its own server ended first", async () => {
    resetAbandonedNativeOwnerReleaseForTests();
    const f = await stoppedRetry("server gone", { expiresInMs: 60_000 });
    expect((await nextAbandonedNativeOwnerReleaseAt(f.db))!.getTime(), "the next look is due by then").toBeLessThanOrEqual(f.before!.leaseExpiresAt!.getTime());
    await releaseAbandonedNativeOwners(f.db);
    expect(await f.after(), "not before").toEqual(f.before);
    await releaseAbandonedNativeOwners(f.db, new Date(Date.now() + 61_000));
    expect(await f.after()).toMatchObject(givenBack);
  });
});
