import { randomUUID } from "node:crypto";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { eq } from "drizzle-orm";
import {
  agents,
  companies,
  createDb,
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  environmentLeases,
  agentWakeupRequests,
  authUsers,
  companyMemberships,
  heartbeatRuns,
  issueComments,
  issues,
  nativeRunFinalizations,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { claimNativeSessionResumptions } from "./native-finalization-reconciler.js";
import { sql } from "drizzle-orm";
import { DELIVERY_QUEUES, subscribeDeliveryWork } from "../delivery-work-notifications.js";
import { continuesAutomaticallySql } from "../continuation-cause.js";
import { heartbeatService } from "../heartbeat.js";
import { getExecutionBlocker } from "../execution-blocker.js";
import { resetAbandonedNativeOwnerReleaseForTests } from "./native-failed-run-owner-release.js";
import { nativePendingResumeHoldsExecution } from "./native-runner-ownership.js";

import * as controllerProcess from "../controller-process-identity.js";

describe("a person's Stop ends a failed native run's wait for its own resume", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let db: ReturnType<typeof createDb>;
  let companyId: string;
  let agentId: string;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-native-owner-release-");
    db = createDb(temporary.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => temporary?.cleanup());
  // The release deadline is instance-wide; keep each case's rows to itself.
  afterEach(async () => {
    resetAbandonedNativeOwnerReleaseForTests();
    await db.delete(environmentLeases);
    await db.delete(nativeRunFinalizations);
  });

  beforeEach(async () => {
    companyId = randomUUID();
    agentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Owner release", issuePrefix: `OR${companyId.slice(0, 6)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Resume agent", adapterType: "codex_local", status: "running" });
  });

  async function nativeRun(input: {
    status: string;
    errorCode?: string;
    error?: string;
    coordinator: Partial<typeof nativeRunFinalizations.$inferInsert>;
    runId?: string;
  }) {
    const issueId = randomUUID();
    const runId = input.runId ?? randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Resume the native run", status: "in_progress",
      assigneeAgentId: agentId, workMode: "standard" });
    await db.insert(heartbeatRuns).values({
      id: runId, companyId, agentId, nativeIssueId: issueId, status: input.status, runtimeMode: "native",
      runtimeModeResolvedAt: new Date(), contextSnapshot: { issueId },
      startedAt: new Date(), finishedAt: input.status === "running" ? null : new Date(),
      errorCode: input.errorCode ?? null, error: input.error ?? null,
      runnerProfileJson: {
        mode: "native",
        nativeExecutionInput: { schema: "paperclip.native-execution-input.v1", binding: { runId } },
        sessionCheckpoint: { backendKind: "codex_app_server", sessionId: "persisted-session", identity: { runId },
          providerSessionId: "provider-session", activeTurnId: "active-turn" },
      },
    });
    const current = await controllerProcess.currentControllerProcess();
    expect(current.hostHash).not.toBe("unknown");
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed", attempt: 1,
      controllerHostHash: current.hostHash, ...input.coordinator } as typeof nativeRunFinalizations.$inferInsert);
    return { runId, issueId };
  }

  const coordinator = async (runId: string) =>
    (await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0]!;


  const failed = (resultJson?: Record<string, unknown>) => nativeRun({ status: "failed", errorCode: "native_session_interrupted",
    coordinator: { phase: "retryable_failure", nextAttemptAt: new Date(0), recoveryState: "resuming_session" } })
    .then(async made => { if (resultJson) await db.update(heartbeatRuns).set({ resultJson }).where(eq(heartbeatRuns.id, made.runId)); return made; });

  it("a run nobody stopped is still claimed for its same-run resume", async () => {
    const { runId } = await failed();
    expect(await claimNativeSessionResumptions({ db, runnerInstanceId: "default", runIds: [runId] })).toHaveLength(1);
  });

  it.each([
    ["a turn-only Stop", { personStop: { requestedAt: new Date().toISOString() } }],
    ["a held Stop", { personStopHeld: { requestedAt: new Date().toISOString() } }],
  ])("%s is not resumed, and the task stops waiting for the resume", async (_name, resultJson) => {
    const { runId } = await failed(resultJson);
    expect(await nativePendingResumeHoldsExecution(db, { companyId, runId })).toBe(true);
    expect(await claimNativeSessionResumptions({ db, runnerInstanceId: "default", runIds: [runId] })).toHaveLength(0);
    expect(await coordinator(runId)).toMatchObject({ phase: "terminal_failure", nextAttemptAt: null, leaseOwner: null });
    expect(await nativePendingResumeHoldsExecution(db, { companyId, runId })).toBe(false);
    expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]).toMatchObject({ status: "failed", nativePhase: "terminal_failure" });
  });

  // A mixed state: the retained-source fallback already decided this run's continuation (replacementDenied) while the coordinator still reads retryable_failure.
  it("a run whose replacement was already decided is not also resumed in place, and holds nothing", async () => {
    const { runId } = await nativeRun({ status: "failed", errorCode: "native_session_interrupted",
      coordinator: { phase: "retryable_failure", nextAttemptAt: new Date(0), recoveryState: "resuming_session",
        failureDetail: { replacementDenied: "retained_source_unverifiable_continued_from_last_saved" } } });
    expect(await nativePendingResumeHoldsExecution(db, { companyId, runId })).toBe(false);
    expect(await claimNativeSessionResumptions({ db, runnerInstanceId: "default", runIds: [runId] })).toHaveLength(0);
  });

  it("a press still settling does not end the wait: the Stop route decides again if it finds no turn", async () => {
    const { runId } = await failed({ personStop: { requestedAt: new Date().toISOString(), pending: [{ id: "press" }] } });
    expect(await claimNativeSessionResumptions({ db, runnerInstanceId: "default", runIds: [runId] })).toHaveLength(0);
    expect(await coordinator(runId)).toMatchObject({ phase: "retryable_failure" });
  });

  // A RUNNING run put in retryable_failure by a retained-owner wait (no process of its own) with a person's Stop must end, or it stays due and first
  // in the oldest-first scan for ever and holds the task.
  it.each([
    ["a confirmed turn-only Stop", { personStop: { requestedAt: new Date().toISOString() } }],
    ["a held Stop", { personStopHeld: { requestedAt: new Date().toISOString() } }],
    ["a person's startup cancellation", { startupCancellation: { requestedAt: new Date().toISOString(), requestedBy: { type: "board", userId: "operator" } } }],
  ])("a running run waiting for its owner, with %s, ends instead of holding the task", async (_name, resultJson) => {
    const { runId } = await nativeRun({ status: "running",
      coordinator: { phase: "retryable_failure", nextAttemptAt: new Date(0), recoveryState: "resuming_session" } });
    await db.update(heartbeatRuns).set({ resultJson }).where(eq(heartbeatRuns.id, runId));
    // The run's end is a milestone a connected conversation is told about: the settle signals it in its own transaction.
    let milestoneSignals = 0;
    const unsubscribe = subscribeDeliveryWork(db, DELIVERY_QUEUES.chatRunMilestones, () => { milestoneSignals++; });
    try {
      expect(await claimNativeSessionResumptions({ db, runnerInstanceId: "default", runIds: [runId] })).toHaveLength(0);
      await expect.poll(() => milestoneSignals, { timeout: 10_000 }).toBeGreaterThan(0);
    } finally { unsubscribe(); }
    expect(await coordinator(runId)).toMatchObject({ phase: "terminal_failure", nextAttemptAt: null });
    expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0])
      .toMatchObject({ status: "cancelled", errorCode: "cancelled", nativePhase: "terminal_failure" });
    // The run keeps cancellation semantics for every consumer of a stopped run, and no recovery is re-enabled for it.
    const [read] = (await db.execute(sql`select ${continuesAutomaticallySql("r")} as recovers from heartbeat_runs r where r.id = ${runId}`)) as unknown as Array<{ recovers: boolean }>;
    expect(read!.recovers).toBeFalsy();
    expect(await nativePendingResumeHoldsExecution(db, { companyId, runId })).toBe(false);
  });

  it("a running run waiting for its owner that nobody stopped is still claimed", async () => {
    const { runId } = await nativeRun({ status: "running",
      coordinator: { phase: "retryable_failure", nextAttemptAt: new Date(0), recoveryState: "resuming_session" } });
    expect(await claimNativeSessionResumptions({ db, runnerInstanceId: "default", runIds: [runId] })).toHaveLength(1);
  });

  // The Stop ends the wait; the person's NEXT message must then be admitted, not deferred behind the cancelled run that still owns the task's execution slot.
  it.each([
    ["running", { status: "running" }],
    ["failed", { status: "failed", errorCode: "native_session_interrupted" }],
  ])("after the Stop ends a %s run's wait, the person's next message is admitted as a new run", async (_name, run) => {
    const { runId, issueId } = await nativeRun({ ...run,
      coordinator: { phase: "retryable_failure", nextAttemptAt: new Date(0), recoveryState: "resuming_session" } });
    await db.update(heartbeatRuns).set({ resultJson: { personStop: { requestedAt: new Date().toISOString() } } }).where(eq(heartbeatRuns.id, runId));
    await db.update(issues).set({ executionRunId: runId, executionAgentNameKey: "resume agent", executionLockedAt: new Date(), responsibleUserId: "owner-user" }).where(eq(issues.id, issueId));
    expect(await claimNativeSessionResumptions({ db, runnerInstanceId: "default", runIds: [runId] })).toHaveLength(0);
    expect(await getExecutionBlocker(db, companyId, issueId)).toBeNull();
    const heartbeat = heartbeatService(db);
    try {
      const wake = await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: "owner-user", payload: { issueId },
        contextSnapshot: { source: "issue.comment", issueId, taskId: issueId } });
      expect(wake).not.toBeNull();
      const all = await db.select({ id: heartbeatRuns.id, ctx: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId));
      expect(all.some(row => row.id !== runId && (row.ctx as { issueId?: string } | null)?.issueId === issueId)).toBe(true);
    } finally {
      await heartbeat.drainActiveRunExecutions();
    }
  }, 120_000);

  // A message the person sent while the run was still waiting is saved behind it; once the Stop ends the wait it must be released, not stay parked.
  it("a message saved during a failed run's wait is released when the Stop ends the wait", async () => {
    const { runId, issueId } = await nativeRun({ status: "failed", errorCode: "native_session_interrupted",
      coordinator: { phase: "retryable_failure", nextAttemptAt: new Date(Date.now() + 3_600_000), recoveryState: "resuming_session" } });
    await db.update(issues).set({ executionRunId: runId, executionAgentNameKey: "resume agent", executionLockedAt: new Date(), responsibleUserId: "owner-user" }).where(eq(issues.id, issueId));
    const heartbeat = heartbeatService(db);
    try {
      // The wait still holds the task: the person's message is saved behind it.
      await db.insert(authUsers).values({ id: "owner-user", name: "Owner", email: `owner-${companyId}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() })
        .onConflictDoNothing();
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: "owner-user", status: "active", membershipRole: "owner" });
      const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: "owner-user",
        body: "A message sent while the run waited" } as typeof issueComments.$inferInsert).returning();
      const saved = await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: "owner-user", payload: { issueId, commentId: comment!.id, mutation: "comment" },
        contextSnapshot: { source: "issue.comment", issueId, taskId: issueId, commentId: comment!.id, wakeCommentId: comment!.id } });
      expect(saved).toBeNull();
      const parked = () => db.select().from(agentWakeupRequests).where(sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`);
      expect((await parked()).map(wake => wake.status)).toContain("deferred_issue_execution");
      // The person stops the run; the settle ends the wait.
      await db.update(heartbeatRuns).set({ resultJson: { personStop: { requestedAt: new Date().toISOString() } } }).where(eq(heartbeatRuns.id, runId));
      await db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0) }).where(eq(nativeRunFinalizations.runId, runId));
      expect(await claimNativeSessionResumptions({ db, runnerInstanceId: "default", runIds: [runId] })).toHaveLength(0);
      await expect.poll(async () => {
        await heartbeat.resumeDeferredExecutionReceipts();
        await heartbeat.resumeQueuedRuns();
        return (await parked()).every(wake => wake.status !== "deferred_issue_execution");
      }, { timeout: 15_000 }).toBe(true);
    } finally { await heartbeat.drainActiveRunExecutions(); }
  }, 120_000);

  // A press commits a pending claim before its interrupt and relies on its handler to release it. If a hard restart takes the handler, the claim must
  // not hold the task for ever: past its bound the press is completed, and the person's next message runs.
  it.each([
    ["running", { status: "running" }],
    ["failed", { status: "failed", errorCode: "native_session_interrupted" }],
  ])("a pending press whose handler is gone ends a %s run's wait past its bound, and the next message is admitted", async (_name, run) => {
    const { runId, issueId } = await nativeRun({ ...run,
      coordinator: { phase: "retryable_failure", nextAttemptAt: new Date(0), recoveryState: "resuming_session" } });
    const tenMinutesAgo = new Date(Date.now() - 10 * 60_000).toISOString();
    await db.update(heartbeatRuns).set({ resultJson: { personStop: { requestedAt: tenMinutesAgo, pending: [{ id: "press" }] } } }).where(eq(heartbeatRuns.id, runId));
    await db.update(issues).set({ executionRunId: runId, executionAgentNameKey: "resume agent", executionLockedAt: new Date(), responsibleUserId: "owner-user" }).where(eq(issues.id, issueId));
    expect(await claimNativeSessionResumptions({ db, runnerInstanceId: "default", runIds: [runId] })).toHaveLength(0);
    expect(await coordinator(runId)).toMatchObject({ phase: "terminal_failure", nextAttemptAt: null });
    expect(await getExecutionBlocker(db, companyId, issueId)).toBeNull();
    const heartbeat = heartbeatService(db);
    try {
      const wake = await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: "owner-user", payload: { issueId },
        contextSnapshot: { source: "issue.comment", issueId, taskId: issueId } });
      expect(wake).not.toBeNull();
    } finally { await heartbeat.drainActiveRunExecutions(); }
  }, 120_000);
});
