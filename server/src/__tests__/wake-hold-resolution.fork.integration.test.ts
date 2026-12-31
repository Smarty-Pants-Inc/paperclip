import { randomUUID } from "node:crypto";
import { and, eq, inArray, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  heartbeatRuns, issueRecoveryActions, issues,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueRecoveryActionService } from "../services/issue-recovery-actions.js";
import { continueFreshInTransaction } from "../services/fresh-continuation-fallback.js";
import { getExecutionBlocker } from "../services/execution-blocker.js";

// A wake deferred behind a task's execution-recovery hold is released, or named
// on the person's card, once the hold it names has resolved. Real PostgreSQL and
// the production wake queue / recovery paths; only seeded rows represent history.
describe("wakes behind a resolved execution-recovery hold", () => {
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
      adapterType: "process", adapterConfig: { command: "/usr/bin/false" }, runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } }, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Continue after recovery", status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: userId });
    const finishedAt = new Date(Date.now() - 120_000);
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId,
      status: "failed", runtimeMode: "native", runtimeModeResolvedAt: new Date(finishedAt.getTime() - 1000),
      createdAt: new Date(finishedAt.getTime() - 5000), startedAt: new Date(finishedAt.getTime() - 4000), finishedAt,
      errorCode, error: "The run ended.",
      contextSnapshot: { issueId }, runnerProfileJson: { mode: "native" } });
    // Keep the agent's sole dispatch slot occupied so we can check the queued run without starting an adapter.
    await db.insert(heartbeatRuns).values({ companyId, agentId, scopeKind: "company", status: "running", startedAt: new Date() });
    return { companyId, agentId, issueId, runId, userId, finishedAt };
  }

  // No timer guesses: the competing connection must actually be waiting for this transaction.
  async function waitForContender(tx: ReturnType<typeof createDb>) {
    await expect.poll(async () => (await tx.execute(sql`select exists(select 1 from pg_locks
      where not granted and pg_backend_pid() = any(pg_blocking_pids(pid))) as waiting`))[0]?.waiting,
      { timeout: 10_000 }).toBe(true);
  }

  function watchdog(f: Awaited<ReturnType<typeof seed>>) {
    return { companyId: f.companyId, sourceIssueId: f.issueId, kind: "active_run_watchdog", ownerType: "system",
      returnOwnerAgentId: f.agentId, cause: "native_continuation_requires_reconciliation",
      fingerprint: `native-continuation:${f.runId}`, nextAction: "The run stopped before it finished.",
      attemptCount: 1, maxAttempts: 3, evidence: { runId: f.runId } } as const;
  }

  it("a release waiting on the task lock sees the continuation before draining the saved assignment", async () => {
    const f = await seed();
    const [wake] = await db.insert(agentWakeupRequests).values({
      companyId: f.companyId, agentId: f.agentId, source: "automation", triggerDetail: "system",
      reason: "issue_assigned", requestedByActorType: "system", status: "deferred_issue_execution",
      payload: { issueId: f.issueId, _paperclipWakeContext: { issueId: f.issueId, wakeReason: "issue_assigned" } },
    }).returning();
    let releasing: Promise<unknown> | undefined;
    await db.transaction(async raw => {
      const tx = raw as unknown as ReturnType<typeof createDb>;
      // KEY SHARE lets both earlier handbacks through (NO KEY UPDATE, KEY SHARE).
      // Only the release's FOR UPDATE waits, after its first read of the failed run.
      await tx.execute(sql`select id from issues where id = ${f.issueId} for key share`);
      releasing = heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
      await waitForContender(tx);
      const continued = await continueFreshInTransaction(tx, {
        companyId: f.companyId, runId: f.runId, trigger: "recovery_refused", delivery: "record" });
      expect(continued.kind).toBe("continued");
    });
    await releasing;
    const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(task?.status).not.toBe("blocked");
    const [saved] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wake!.id));
    expect(saved?.runId, "the waiting release sees the run was superseded").toBeTruthy();
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.wakeupRequestId, wake!.id)))
      .toMatchObject([{ id: saved!.runId, issueId: f.issueId, agentId: f.agentId }]);
  }, 60_000);

  async function continuedWatchdog() {
    const f = await seed();
    const [original] = await db.insert(issueRecoveryActions).values({ ...watchdog(f), status: "active" }).returning();
    const continued = await db.transaction(tx => continueFreshInTransaction(tx as unknown as ReturnType<typeof createDb>, {
      companyId: f.companyId, runId: f.runId, trigger: "recovery_refused", delivery: "record" }));
    expect(continued.kind).toBe("continued");
    return { f, original: original! };
  }

  it("a board's unverified workspace owner on the same run keeps its own open action", async () => {
    const { f } = await continuedWatchdog();
    const hold = await issueRecoveryActionService(db).upsertSourceScoped({
      ...watchdog(f), ownerType: "board", cause: "native_workspace_finalization_owner_unverified",
      fingerprint: randomUUID(), nextAction: "Verify the previous writer.",
      evidence: { runId: f.runId, workspaceOwnerRecovery: { state: "operator_required" } },
    });
    expect(hold).toMatchObject({ status: "active", ownerType: "board", nextAction: "Verify the previous writer." });
    expect((await issueRecoveryActionService(db).getActiveForIssue(f.companyId, f.issueId))?.id).toBe(hold.id);
  }, 60_000);

  it("an operator decision on the same watchdog identity stays open", async () => {
    const { f } = await continuedWatchdog();
    const hold = await issueRecoveryActionService(db).upsertSourceScoped({ ...watchdog(f),
      evidence: { runId: f.runId, ownerGoneAttestation: { recordedBy: f.userId } } });
    expect(hold.status).toBe("active");
  }, 60_000);

  for (const [delivery, block] of [["delivered", "owned"], ["invalidated", "newer"], ["pending", "unrelated"]] as const) {
    it(`late twin follows ${delivery} delivery (block: ${block})`, async () => {
      const { f, original } = await continuedWatchdog();
      const receipt = delivery === "delivered" ? { continuationDelivery: delivery, continuationRunId: randomUUID() }
        : { continuationDelivery: delivery };
      await db.update(issueRecoveryActions).set({
        evidence: sql`${issueRecoveryActions.evidence} || ${JSON.stringify(receipt)}::jsonb`,
      }).where(eq(issueRecoveryActions.id, original.id));
      const [task] = await db.update(issues).set({ status: "blocked", statusVersion: 4, blockedTransitionAt: new Date() })
        .where(eq(issues.id, f.issueId)).returning();
      const statusVersion = task!.statusVersion - (block === "newer" ? 1 : 0);
      const twin = await issueRecoveryActionService(db).upsertSourceScoped({ ...watchdog(f),
        evidence: { runId: f.runId, ...(block === "unrelated" ? {} : { nativeFailureBlock: { runId: f.runId, statusVersion } }) } });
      expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]?.status).toBe(block === "owned" ? "todo" : "blocked");
      expect(twin).toMatchObject({ status: "resolved", evidence: {
        ...receipt, continuationDelivery: delivery === "pending" ? "coalesced" : delivery, coalescedIntoRecoveryActionId: original.id,
      } });
    }, 60_000);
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
    expect(await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.issueId, f.issueId),
      inArray(heartbeatRuns.status, ["queued", "running", "scheduled_retry"])))).toHaveLength(0);
  }, 60_000);

  it("a watchdog twin created while its run continues fresh resolves with the continuation, and parked wakes release", async () => {
    const f = await seed();
    let actionId: string | undefined;
    let twinPromise: Promise<{ id: string }> | undefined;
    await db.transaction(async raw => {
      const tx = raw as unknown as ReturnType<typeof createDb>;
      await tx.execute(sql`select id from issues where id = ${f.issueId} for update`);
      const [hold] = await tx.insert(issueRecoveryActions).values({ ...watchdog(f), status: "active" }).returning();
      actionId = hold!.id;
      // The competing writer can't see the active row until this transaction commits.
      twinPromise = issueRecoveryActionService(db).upsertSourceScoped(watchdog(f));
      await waitForContender(tx);
      const continued = await continueFreshInTransaction(tx, {
        companyId: f.companyId, runId: f.runId, trigger: "recovery_refused", delivery: "record" });
      expect(continued.kind).toBe("continued");
    });
    const twin = await twinPromise!;
    const actions = await db.select().from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, f.companyId), eq(issueRecoveryActions.sourceIssueId, f.issueId)));
    const open = actions.filter(action => ["active", "escalated"].includes(action.status));
    console.info("concurrent watchdog actions", JSON.stringify(actions.map(action => ({ id: action.id, status: action.status,
      outcome: action.outcome, resolutionNote: action.resolutionNote, fingerprint: action.fingerprint, twinId: twin.id }))));
    expect(actions.find(action => action.id === twin.id)?.evidence).toMatchObject({
      continuationDelivery: "coalesced", coalescedIntoRecoveryActionId: actionId,
    });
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
    const runs = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.issueId, f.issueId),
      inArray(heartbeatRuns.status, ["queued", "running"])));
    console.info("released wakes", JSON.stringify({ wakes: released.map(wake => ({ id: wake.id, status: wake.status, runId: wake.runId })),
      runs: runs.map(run => ({ id: run.id, status: run.status })) }));
    expect(released.find(wake => wake.id === wakes[0]!.id)?.runId).toBeTruthy();
    expect(runs).toMatchObject([{ wakeupRequestId: wakes[0]!.id, agentId: f.agentId, issueId: f.issueId }]);
    expect(released.find(wake => wake.id === wakes[1]!.id)).toMatchObject({ status: "deferred_issue_execution", runId: null });
  }, 60_000);

  it("control: a wake behind a genuinely open hold stays deferred", async () => {
    const f = await seed("provider_auth_failed");
    await db.insert(issueRecoveryActions).values({ ...watchdog(f), status: "active" });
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
    expect(await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.issueId, f.issueId),
      inArray(heartbeatRuns.status, ["queued", "running", "scheduled_retry"])))).toHaveLength(0);
  }, 60_000);
});
