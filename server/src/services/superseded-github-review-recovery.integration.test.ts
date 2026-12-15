import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, createDb, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "./execution-recovery-resolution.js";
import { resetBacklogContinuationPacingForTests } from "./fresh-continuation-fallback.js";
import { heartbeatService } from "./heartbeat.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

// A GitHub review run that the system stopped because a replacement review was queued for the current head
// (cancelRun errorCode github_review_superseded, suppressImmediateRecovery) is not stranded work. In production such
// runs got a fresh continuation from saved work, the task went blocked, and the next superseded review repeated it
// every 15-20 minutes.
suite("superseded GitHub review recovery", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let companyId = "", agentId = "", userId = "";

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-superseded-review-");
    db = createDb(temporary.connectionString);
    companyId = randomUUID(); agentId = randomUUID(); userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Board", email: `${userId}@example.test`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Paperclip", issuePrefix: "SGR",
      requireBoardApprovalForNewAgents: false, defaultResponsibleUserId: userId });
    await db.insert(agents).values({ id: agentId, companyId, name: "Fork Reviewer", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } }, permissions: {} });
  }, 60_000);

  afterEach(async () => {
    resetBacklogContinuationPacingForTests(db);
    await heartbeatService(db).drainActiveRunExecutions();
    await db.execute(sql`truncate table issue_recovery_actions, native_run_finalizations, activity_log, agent_wakeup_requests,
      heartbeat_runs, issues cascade`);
  });

  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  /** A native review run cancelled with `errorCode`, with the watchdog hold the run's failure leaves. */
  async function cancelledReviewRun(errorCode: string) {
    const issueId = randomUUID(), runId = randomUUID();
    const finishedAt = new Date(Date.now() - 60_000);
    await db.insert(issues).values({ id: issueId, companyId, title: "Review PR 1812", status: "in_progress",
      assigneeAgentId: agentId, statusVersion: 4 });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "assignment", issueId,
      nativeIssueId: issueId, runtimeMode: "native", status: "cancelled", errorCode,
      error: "A replacement GitHub review is queued for the current head",
      startedAt: new Date(finishedAt.getTime() - 10 * 60_000), finishedAt, createdAt: new Date(finishedAt.getTime() - 11 * 60_000),
      responsibleUserId: userId, contextSnapshot: { issueId, wakeReason: "issue_assigned" }, nativePhase: "terminal_failure" });
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "terminal_failure",
      recoveryState: "blocked", failureCode: "native_continuation_requires_reconciliation", leaseOwner: null });
    const [action] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      status: "active", ownerType: "board", returnOwnerAgentId: agentId, cause: "native_continuation_requires_reconciliation",
      fingerprint: `native-continuation:${runId}`, nextAction: "Reconcile the previous execution before continuing.",
      maxAttempts: 3, createdAt: finishedAt,
      evidence: { runId, originalFailureCode: errorCode, nativeFailureBlock: { runId, statusVersion: 4 } } }).returning();
    return { issueId, runId, actionId: action!.id };
  }

  const freshContinuations = async (issueId: string) => db.select().from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.sourceIssueId, issueId), sql`${issueRecoveryActions.evidence}->'freshContinuation' is not null`));

  /** The replacement review the Stop left queued for the current head: the assignment saved behind the hold. */
  const queueReplacement = (issueId: string, runId: string) => db.insert(agentWakeupRequests).values({ companyId, agentId, source: "assignment",
    triggerDetail: "system", reason: "issue_execution_deferred", status: "deferred_issue_execution", requestedByActorType: "system",
    payload: { issueId, replacesSupersededReviewRunId: runId, _paperclipWakeContext: { issueId, wakeReason: "issue_assigned" } } });

  it("settles the hold of a superseded review run without a fresh continuation, a successor or a blocked task", async () => {
    const f = await cancelledReviewRun("github_review_superseded");
    await queueReplacement(f.issueId, f.runId);
    await settleUnrecoverableExecutions(db);
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
    expect(hold).toMatchObject({ status: "resolved", outcome: "cancelled" });
    expect(await freshContinuations(f.issueId)).toEqual([]);
    const heartbeat = heartbeatService(db);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, f.runId))).toEqual([]);
    const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(task!.status).toBe("in_progress");
  }, 60_000);

  it("never continues a superseded review from saved work, even when its replacement no longer exists", async () => {
    const f = await cancelledReviewRun("github_review_superseded");
    await settleUnrecoverableExecutions(db);
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
    expect(hold, "settled under the no-replay policy, without a continuation").toMatchObject({ status: "resolved", outcome: "cancelled" });
    expect(hold!.evidence.automaticRecovery).toMatchObject({ replay: "blocked" });
    expect(await freshContinuations(f.issueId)).toEqual([]);
    const heartbeat = heartbeatService(db);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    expect(await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${f.issueId}`, sql`${heartbeatRuns.id} <> ${f.runId}`)), "no run").toEqual([]);
  }, 60_000);

  it("still continues an ordinary cancelled native run from saved work (control)", async () => {
    const f = await cancelledReviewRun("native_session_interrupted");
    await settleUnrecoverableExecutions(db);
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
    expect(hold).toMatchObject({ status: "resolved", outcome: "restored" });
    expect(await freshContinuations(f.issueId)).toHaveLength(1);
  }, 60_000);
});
