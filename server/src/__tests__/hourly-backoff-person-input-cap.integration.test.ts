import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  agentWakeupRequests, agents, authUsers, companies, createDb, heartbeatRuns, issueRecoveryActions, issues,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { FRESH_CONTINUATIONS_PER_HOUR, FRESH_CONTINUATION_SCHEMA, ensureFreshContinuation } from "../services/fresh-continuation-fallback.js";
import { sharedContinuationAttempts } from "../services/recovery/continuation-ledger.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

// The hourly recovery cap paces Paperclip's own attempts. A person's own
// message or Retry is not paced by it and does not use it up; a receipt the
// system saved for a person (a restart's automatic Retry) is still paced.
suite("hourly back-off and a person's own input", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let companyId = "", agentId = "", userId = "";

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-hourly-backoff-person-");
    db = createDb(temporary.connectionString);
    companyId = randomUUID(); agentId = randomUUID(); userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Board", email: `${userId}@example.test`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Paperclip", issuePrefix: "HBP",
      requireBoardApprovalForNewAgents: false, defaultResponsibleUserId: userId });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coder", role: "engineer", status: "idle",
      adapterType: "process", adapterConfig: {}, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } }, permissions: {} });
  }, 60_000);

  afterEach(async () => {
    await db.execute(sql`truncate table issue_recovery_actions, agent_wakeup_requests, heartbeat_runs, issues cascade`);
  });

  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  /** A failed legacy run held for recovery, on a task that may already have one. */
  async function failedRun(existingIssueId?: string) {
    const issueId = existingIssueId ?? randomUUID(), runId = randomUUID();
    const finishedAt = new Date(Date.now() - 30_000);
    if (!existingIssueId) {
      await db.insert(issues).values({ id: issueId, companyId, title: "Keep going", status: "blocked",
        assigneeAgentId: agentId, statusVersion: 4, blockedTransitionAt: finishedAt });
    }
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "assignment", issueId,
      runtimeMode: "legacy", status: "failed", errorCode: "process_lost", error: "process_lost",
      startedAt: new Date(finishedAt.getTime() - 60_000), finishedAt, createdAt: new Date(finishedAt.getTime() - 61_000),
      responsibleUserId: userId, contextSnapshot: { issueId, wakeReason: "issue_assigned" },
      runnerProfileJson: { adapterDispatch: { adapterType: "process" } } });
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog", status: "active",
      ownerType: "board", returnOwnerAgentId: agentId, cause: "legacy_execution_requires_reconciliation",
      fingerprint: `legacy-execution:${runId}`, nextAction: "Waiting for execution recovery.", maxAttempts: 3, createdAt: finishedAt,
      evidence: { runId, originalFailureCode: "process_lost" } });
    return { issueId, runId };
  }

  /** Paperclip's own continuations of this task in the last hour. */
  async function automaticContinuations(issueId: string, count: number) {
    for (let index = 0; index < count; index++) {
      await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog", status: "resolved",
        outcome: "restored", ownerType: "system", cause: "fresh_continuation", fingerprint: `fresh-continuation:${randomUUID()}`,
        nextAction: "continued", evidence: { runId: randomUUID(), continuationDelivery: "delivered",
          freshContinuation: { schema: FRESH_CONTINUATION_SCHEMA, sourceRunId: randomUUID(), trigger: "held_recovery",
            recordedAt: new Date(Date.now() - (index + 2) * 60_000).toISOString() } } });
    }
  }

  const retryWake = (issueId: string, taskRetry: Record<string, unknown>, extra: Partial<typeof agentWakeupRequests.$inferInsert> = {}) =>
    db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", reason: "task_retry",
      status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId,
      payload: { issueId, taskRetry }, ...extra }).returning();

  it("continues a person's own Retry at the cap, but paces a restart's automatic Retry", async () => {
    const automatic = await failedRun();
    await automaticContinuations(automatic.issueId, FRESH_CONTINUATIONS_PER_HOUR);
    await retryWake(automatic.issueId, { observedRunId: automatic.runId, initiatedBy: "restart_recovery" },
      { idempotencyKey: `restart-retry:${automatic.runId}` });
    expect(await ensureFreshContinuation(db, { companyId, runId: automatic.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "backoff" });

    const person = await failedRun();
    await automaticContinuations(person.issueId, FRESH_CONTINUATIONS_PER_HOUR);
    await retryWake(person.issueId, { observedRunId: person.runId });
    expect(await ensureFreshContinuation(db, { companyId, runId: person.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued" });
  }, 60_000);

  it("does not count a person's continuation against Paperclip's own attempts", async () => {
    const first = await failedRun();
    await automaticContinuations(first.issueId, FRESH_CONTINUATIONS_PER_HOUR - 1);
    await retryWake(first.issueId, { observedRunId: first.runId });
    expect(await ensureFreshContinuation(db, { companyId, runId: first.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued" });
    // Five automatic attempts and one the person asked for: the system still has its sixth.
    expect(await sharedContinuationAttempts(db, companyId, first.issueId, new Date())).toHaveLength(FRESH_CONTINUATIONS_PER_HOUR - 1);
    await db.update(agentWakeupRequests).set({ status: "completed" }).where(eq(agentWakeupRequests.companyId, companyId));
    const second = await failedRun(first.issueId);
    expect(await ensureFreshContinuation(db, { companyId, runId: second.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued" });
  }, 60_000);

  it("continues a person's own Retry that was refused at dispatch, at the cap", async () => {
    const f = await failedRun();
    await automaticContinuations(f.issueId, FRESH_CONTINUATIONS_PER_HOUR);
    const [wake] = await retryWake(f.issueId, { observedRunId: f.runId }, { status: "completed" });
    const refusedAt = new Date(Date.now() - 10_000);
    await db.insert(heartbeatRuns).values({ companyId, agentId, invocationSource: "on_demand", issueId: f.issueId,
      runtimeMode: "legacy", status: "cancelled", errorCode: "execution_reconciliation_required", finishedAt: refusedAt,
      createdAt: refusedAt, wakeupRequestId: wake!.id, contextSnapshot: { issueId: f.issueId, wakeReason: "task_retry" } });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" }))
      .toMatchObject({ kind: "continued" });
    const [record] = await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, f.issueId),
      sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,sourceRunId}' = ${f.runId}`));
    expect(record!.evidence).toMatchObject({ freshContinuation: { personInput: true } });
  }, 60_000);
});
