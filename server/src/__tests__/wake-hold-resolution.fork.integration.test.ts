import { randomUUID } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";
import { and, eq, inArray, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  heartbeatRuns, issueRecoveryActions, issues,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueRecoveryActionService } from "../services/issue-recovery-actions.js";
import { continueFreshInTransaction } from "../services/fresh-continuation-fallback.js";
import { getExecutionBlocker } from "../services/execution-blocker.js";

// A wake deferred behind a task's execution-recovery hold is released, or named
// on the person's card, once the hold it names has resolved. Real PostgreSQL and
// the production wake queue / recovery paths; only seeded rows represent history.
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("wakes behind a resolved execution-recovery hold", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("wake-hold-resolution-");
    db = createDb(database.connectionString);
    heartbeat = heartbeatService(db);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    await heartbeat?.drainActiveRunExecutions();
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  async function seed(errorCode = "native_session_interrupted") {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Board", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Wake hold resolution", issuePrefix: `W${companyId.replaceAll("-", "").slice(0, 6)}`,
      defaultResponsibleUserId: userId, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "idle",
      adapterType: "codex_local", adapterConfig: {}, runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } }, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Continue after recovery", status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: userId });
    const finishedAt = new Date(Date.now() - 120_000);
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId,
      status: "failed", runtimeMode: "native", runtimeModeResolvedAt: new Date(finishedAt.getTime() - 1000),
      createdAt: new Date(finishedAt.getTime() - 5000), startedAt: new Date(finishedAt.getTime() - 4000), finishedAt,
      errorCode, error: "The run ended.",
      contextSnapshot: { issueId }, runnerProfileJson: { mode: "native" } });
    return { companyId, agentId, issueId, runId, userId, finishedAt };
  }

  it("a system children-completed wake behind a resolved blocked hold is named on the person's card, never silent", async () => {
    const f = await seed("provider_auth_failed");
    const actionId = randomUUID();
    // The settled no-replay hold from the incident: resolved, outcome blocked, replay still blocked,
    // no open recovery action and no execution run on the task.
    await db.insert(issueRecoveryActions).values({ id: actionId, companyId: f.companyId, sourceIssueId: f.issueId,
      kind: "active_run_watchdog", status: "resolved", outcome: "blocked", ownerType: "system",
      cause: "native_continuation_requires_reconciliation", fingerprint: `native-continuation:${f.runId}`,
      nextAction: "Press Retry to start it again.", resolvedAt: f.finishedAt, attemptCount: 1, maxAttempts: 3,
      evidence: { runId: f.runId, automaticRecovery: { policy: "preserve_without_replay_v1", runId: f.runId,
        replay: "blocked", actionOutcome: "unknown", recordedAt: f.finishedAt.toISOString() } } });
    expect(await getExecutionBlocker(db, f.companyId, f.issueId), "the resolved no-replay hold still waits for Retry").not.toBeNull();

    const wake = await heartbeat.wakeup(f.agentId, { source: "automation", triggerDetail: "system",
      reason: "issue_children_completed", requestedByActorType: "system", requestedByActorId: "native-status-committer",
      idempotencyKey: `issue_children_completed:${f.issueId}:${randomUUID()}`,
      payload: { issueId: f.issueId, childIssueIds: [randomUUID()] },
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, wakeReason: "issue_children_completed", source: "issue.children_completed", nativeStatusWakeIntentId: randomUUID() } });
    expect(wake, "the hold defers the system wake instead of starting a turn").toBeNull();
    const [deferred] = await db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
    expect(deferred).toBeDefined();
    expect(deferred!.payload?.executionWait).toMatchObject({ reason: "execution_recovery", recoveryActionId: actionId });

    await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    const after = (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, deferred!.id)))[0]!;
    const blocker = await getExecutionBlocker(db, f.companyId, f.issueId);
    console.info("resolved blocked hold visibility", JSON.stringify({ wakeStatus: after.status,
      blockerNextAction: blocker?.nextAction, savedMessageCount: blocker?.savedMessageCount }));
    // The task still waits for a person's Retry, so the wake stays saved; but the
    // person's card must name the parked wake instead of leaving it silent.
    expect(after.status, "a person-owned Retry hold does not start the wake automatically").toBe("deferred_issue_execution");
    expect(blocker?.nextAction, "the person's card names the parked wake").toMatch(/1 saved wake is waiting for this task/i);
    expect(await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
      inArray(heartbeatRuns.status, ["queued", "running", "scheduled_retry"])))).toHaveLength(0);
  }, 60_000);

  it("a watchdog twin created while its run continues fresh resolves with the continuation, and parked wakes release", async () => {
    const f = await seed();
    let actionId: string | undefined;
    let twinPromise: ReturnType<typeof issueRecoveryActionService>["upsertSourceScoped"] | undefined;
    await db.transaction(async raw => {
      const tx = raw as unknown as ReturnType<typeof createDb>;
      // Hold the task lock first, as the production continuation does, so the competing
      // upsert blocks on its insert without deadlocking the transaction that resolves the hold.
      await tx.execute(sql`select id from issues where id = ${f.issueId} for update`);
      const [hold] = await tx.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: f.issueId,
        kind: "active_run_watchdog", status: "active", ownerType: "system", returnOwnerAgentId: f.agentId,
        cause: "native_continuation_requires_reconciliation", fingerprint: `native-continuation:${f.runId}`,
        nextAction: "The run stopped before it finished.", attemptCount: 1, maxAttempts: 3, evidence: { runId: f.runId } }).returning();
      actionId = hold!.id;
      // A concurrent watchdog upsert for the same failed run starts while the first hold is
      // still uncommitted: its read sees no active hold and its insert waits on the active-row index.
      twinPromise = issueRecoveryActionService(db).upsertSourceScoped({
        companyId: f.companyId, sourceIssueId: f.issueId, kind: "active_run_watchdog", ownerType: "system",
        returnOwnerAgentId: f.agentId, cause: "native_continuation_requires_reconciliation",
        fingerprint: `native-continuation:${f.runId}`, nextAction: "The run stopped before it finished.",
        attemptCount: 1, maxAttempts: 3, evidence: { runId: f.runId } });
      await sleep(250);
      const continued = await continueFreshInTransaction(tx as unknown as ReturnType<typeof createDb>, {
        companyId: f.companyId, runId: f.runId, trigger: "recovery_refused", delivery: "recorded" });
      expect(continued.kind).toBe("continued");
    });
    const twin = await twinPromise!;
    const actions = await db.select().from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, f.companyId), eq(issueRecoveryActions.sourceIssueId, f.issueId)));
    const open = actions.filter(action => ["active", "escalated"].includes(action.status));
    console.info("concurrent watchdog actions", JSON.stringify(actions.map(action => ({ id: action.id, status: action.status,
      outcome: action.outcome, resolutionNote: action.resolutionNote, fingerprint: action.fingerprint, twinId: twin.id }))));
    expect(open, "no open duplicate hold survives the continuation of the same run").toHaveLength(0);
    expect(actions.some(action => action.id === actionId && action.status === "resolved"
      && action.resolutionNote === "continued_fresh_from_last_saved")).toBe(true);

    // Two later wakes that named the already-resolved hold were parked behind the twin.
    const now = new Date();
    const wakes = await db.insert(agentWakeupRequests).values([
      { companyId: f.companyId, agentId: f.agentId, source: "automation", triggerDetail: "system",
        reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "agent",
        requestedByActorId: randomUUID(), requestedAt: now, updatedAt: now,
        idempotencyKey: `agent-comment:${randomUUID()}`,
        payload: { issueId: f.issueId, executionWait: { reason: "execution_recovery", recoveryActionId: actionId } } },
      { companyId: f.companyId, agentId: f.agentId, source: "automation", triggerDetail: "system",
        reason: "issue_assigned", status: "deferred_issue_execution", requestedByActorType: "system",
        requestedByActorId: "native-status-committer", requestedAt: new Date(now.getTime() + 1), updatedAt: new Date(now.getTime() + 1),
        idempotencyKey: `promoted:${randomUUID()}`,
        payload: { issueId: f.issueId, executionWait: { reason: "execution_recovery", recoveryActionId: actionId } } },
    ]).returning();
    await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    const released = await db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, f.companyId), inArray(agentWakeupRequests.id, wakes.map(wake => wake.id))));
    const runs = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
      inArray(heartbeatRuns.status, ["queued", "running"])));
    console.info("released wakes", JSON.stringify({ wakes: released.map(wake => ({ id: wake.id, status: wake.status, runId: wake.runId })),
      runs: runs.map(run => ({ id: run.id, status: run.status })) }));
    expect(released.some(wake => wake.status !== "deferred_issue_execution" || wake.runId !== null),
      "a wake parked behind the resolved hold is released once no duplicate hold remains").toBe(true);
  }, 60_000);

  it("control: a wake behind a genuinely open hold stays deferred", async () => {
    const f = await seed("provider_auth_failed");
    await db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: f.issueId,
      kind: "active_run_watchdog", status: "active", ownerType: "system", returnOwnerAgentId: f.agentId,
      cause: "native_continuation_requires_reconciliation", fingerprint: `native-continuation:${f.runId}`,
      nextAction: "The run stopped before it finished.", attemptCount: 1, maxAttempts: 3, evidence: { runId: f.runId } });
    const wake = await heartbeat.wakeup(f.agentId, { source: "automation", triggerDetail: "system",
      reason: "issue_children_completed", requestedByActorType: "system", requestedByActorId: "native-status-committer",
      idempotencyKey: `issue_children_completed:${f.issueId}:${randomUUID()}`,
      payload: { issueId: f.issueId }, contextSnapshot: { issueId: f.issueId, wakeReason: "issue_children_completed", nativeStatusWakeIntentId: randomUUID() } });
    expect(wake).toBeNull();
    await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    const [saved] = await db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
    expect(saved).toBeDefined();
    expect(saved!.runId).toBeNull();
    expect(await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
      inArray(heartbeatRuns.status, ["queued", "running", "scheduled_retry"])))).toHaveLength(0);
  }, 60_000);
});
