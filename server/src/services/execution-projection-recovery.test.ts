import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { eq, sql } from "drizzle-orm";
import { agents, companies, createDb, heartbeatRuns, issueRecoveryActions, issueThreadInteractions, issues, nativeRunFinalizations, nativeRunResults, completionContracts } from "@paperclipai/db";
import { activityService } from "./activity.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { executionProjectionsForRuns } from "./execution-projection.js";

const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("persisted stopped-workspace projection", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("stopped-workspace-projection");
    db = createDb(database.connectionString);
  }, 60_000);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

  // Keep reason: never hide an unanswered completion decision after its reviewer fails,
  // never widen the card's audience, and never attach another run's decision.
  async function failedReview() {
    const companyId = randomUUID(), writerId = randomUUID(), reviewerId = randomUUID();
    const issueId = randomUUID(), runId = randomUUID(), interactionId = randomUUID();
    const failedAt = new Date("2026-11-29T00:36:00Z");
    await db.insert(companies).values({ id: companyId, name: "Unanswered review guard", issuePrefix: `R${companyId.slice(0, 7)}` });
    await db.insert(agents).values([
      { id: writerId, companyId, name: "Writer", adapterType: "paperclip_runner" },
      { id: reviewerId, companyId, name: "Reviewer", adapterType: "paperclip_runner" },
    ]);
    await db.insert(issues).values({ id: issueId, companyId, title: "Completion awaits review", assigneeAgentId: writerId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: reviewerId, nativeIssueId: issueId,
      runtimeMode: "native", status: "failed", errorCode: "native_predecessor_retirement_unproven",
      error: "private sandbox path must not escape", createdAt: failedAt, finishedAt: failedAt,
      contextSnapshot: { issueId, nativeReviewInteractionId: interactionId, privateContext: "do not expose" } });
    await db.insert(issueThreadInteractions).values({ id: interactionId, companyId, issueId, kind: "request_confirmation",
      status: "pending", createdByAgentId: writerId, addresseeAgentId: reviewerId,
      effectiveResolverPolicy: "anyone", payload: { version: 1, prompt: "private review prompt",
        target: { type: "custom", key: "native_completion_review", revisionId: randomUUID() } } });
    return { companyId, writerId, reviewerId, issueId, runId, interactionId, failedAt };
  }

  it("never hides a failed review's unanswered decision from the task's existing recent-run payload", async () => {
    const f = await failedReview();
    const expected = { interactionId: f.interactionId, addresseeAgentId: f.reviewerId, refusedRunId: f.runId,
      refusal: "native_predecessor_retirement_unproven", since: f.failedAt.toISOString(),
      mayAnswer: { board: true, agentIds: [f.reviewerId] } };
    const project = async () => (await executionProjectionsForRuns(db, f.companyId, [f.runId])).get(f.runId);
    expect(await project()).toMatchObject({ phase: "failed", unansweredDecision: expected });
    // This is the task page's /issues/:id/runs?view=recent road, not GET /heartbeat-runs/:id.
    const recent = await activityService(db).runsForIssue(f.companyId, f.issueId, null, 2, undefined, { skipLivenessBackfill: true });
    expect(recent[0]).toMatchObject({ runId: f.runId, execution: { unansweredDecision: expected } });
    expect(JSON.stringify(recent[0].execution)).not.toMatch(/private|sandbox path|review prompt|privateContext/);
    await db.update(issueThreadInteractions).set({ effectiveResolverPolicy: "human_only" }).where(eq(issueThreadInteractions.id, f.interactionId));
    expect(await project()).toMatchObject({ unansweredDecision: { mayAnswer: { board: true, agentIds: [] } } });
    await db.update(issueThreadInteractions).set({ effectiveResolverPolicy: "not_creator", addresseeAgentId: f.writerId })
      .where(eq(issueThreadInteractions.id, f.interactionId));
    expect(await project()).toMatchObject({ unansweredDecision: { mayAnswer: { board: true, agentIds: [] } } });
    await db.update(issueThreadInteractions).set({ addresseeAgentId: null }).where(eq(issueThreadInteractions.id, f.interactionId));
    expect(await project()).toMatchObject({ unansweredDecision: { addresseeAgentId: null, mayAnswer: { board: true, agentIds: [f.reviewerId] } } });
    expect((await executionProjectionsForRuns(db, randomUUID(), [f.runId])).size).toBe(0);
  });

  it("never offers an answered, superseded, or no-longer-newest review attempt", async () => {
    const f = await failedReview();
    const project = async () => (await executionProjectionsForRuns(db, f.companyId, [f.runId])).get(f.runId);
    expect(await project()).toHaveProperty("unansweredDecision");
    for (const status of ["answered", "superseded"]) {
      await db.update(issueThreadInteractions).set({ status }).where(eq(issueThreadInteractions.id, f.interactionId));
      expect(await project()).not.toHaveProperty("unansweredDecision");
    }
    await db.update(issueThreadInteractions).set({ status: "pending" }).where(eq(issueThreadInteractions.id, f.interactionId));
    const newerRunId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: newerRunId, companyId: f.companyId, agentId: f.reviewerId,
      nativeIssueId: f.issueId, status: "queued", createdAt: new Date(f.failedAt.getTime() + 1000),
      contextSnapshot: { issueId: f.issueId, nativeReviewInteractionId: f.interactionId } });
    // The newest run is intentionally outside the requested projection batch.
    expect(await project()).not.toHaveProperty("unansweredDecision");
    expect((await executionProjectionsForRuns(db, f.companyId, [newerRunId])).get(newerRunId)).not.toHaveProperty("unansweredDecision");
  });

  it("never changes another run's projection for a task with an unanswered review", async () => {
    const f = await failedReview();
    const unrelatedId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: unrelatedId, companyId: f.companyId, agentId: f.writerId,
      nativeIssueId: f.issueId, status: "failed", contextSnapshot: { issueId: f.issueId }, errorCode: "adapter_error" });
    const before = (await executionProjectionsForRuns(db, f.companyId, [unrelatedId])).get(unrelatedId);
    await db.update(issueThreadInteractions).set({ status: "superseded" }).where(eq(issueThreadInteractions.id, f.interactionId));
    expect((await executionProjectionsForRuns(db, f.companyId, [unrelatedId])).get(unrelatedId)).toEqual(before);
    await db.update(issueThreadInteractions).set({ status: "pending" }).where(eq(issueThreadInteractions.id, f.interactionId));
    for (const status of ["succeeded", "cancelled", "timed_out", "running", "scheduled_retry"]) {
      await db.update(heartbeatRuns).set({ status }).where(eq(heartbeatRuns.id, f.runId));
      expect((await executionProjectionsForRuns(db, f.companyId, [f.runId])).get(f.runId)).not.toHaveProperty("unansweredDecision");
    }
    await db.update(heartbeatRuns).set({ status: "failed" }).where(eq(heartbeatRuns.id, f.runId));
    await db.update(issueThreadInteractions).set({ payload: { version: 1, prompt: "Another confirmation",
      target: { type: "custom", key: "not_a_review" } } }).where(eq(issueThreadInteractions.id, f.interactionId));
    expect((await executionProjectionsForRuns(db, f.companyId, [f.runId])).get(f.runId)).not.toHaveProperty("unansweredDecision");
  });

  it("does not count agent directory waits as failed attempts in the batched projection", async () => {
    const companyId = randomUUID(), agentId = randomUUID(), runId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Directory wait", issuePrefix: "DW" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coder", adapterType: "codex_local" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "scheduled_retry", runtimeMode: "legacy",
      scheduledRetryReason: "agent_directory_busy", scheduledRetryAttempt: 30, scheduledRetryAt: new Date(Date.now() + 10_000),
      contextSnapshot: { retryReason: "agent_directory_busy",
        executionRetryAccounting: { version: 1, failureRetries: 0, maxTurnContinuations: 0, agentDirectoryWaits: 30 } } });
    expect((await executionProjectionsForRuns(db, companyId, [runId])).get(runId)).toMatchObject({
      phase: "retry_scheduled", label: "Waiting for agent files", attempt: 1,
    });
  });

  it.each([
    ["ai_connection_default_missing", "no_ai_connection", "No AI connection attached"],
    ["ai_connection_required", "ai_connection_unavailable", "AI connection needs attention"],
    ["harness_auth_failed", "authentication_failed", "AI authentication failed"],
    ["harness_model_unavailable", "model_unavailable", "Selected AI model unavailable"],
    ["harness_command_unavailable", "command_unavailable", "Agent execution command unavailable"],
    ["harness_cwd_invalid", "working_directory_unavailable", "Agent working directory unavailable"],
    ["test_environment_unavailable", "environment_unavailable", "Agent environment unavailable"],
    ["harness_test_failed", "verification_failed", "Agent verification failed"],
    ["private-internal-code", "setup_failed", "Agent setup failed"],
    ["__proto__", "setup_failed", "Agent setup failed"],
    [undefined, "setup_failed", "Agent setup failed"],
  ])("classifies persisted setup %s without exposing internal text, and clears it after readiness", async (failureCode, code, title) => {
    const companyId = randomUUID(), agentId = randomUUID(), runId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Setup wait", issuePrefix: `S${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Reviewer", adapterType: "paperclip_runner",
      status: "paused", lifecycleState: "verifying", lifecycleHolds: [],
      lifecycleOperation: { id: randomUUID(), hostComplete: false, completedPluginIds: [], attempts: 1, retryRequired: true },
      lifecycleError: "private provider text must not leave setup" });
    await db.update(agents).set({ lifecycleOperation: sql`${agents.lifecycleOperation} || ${JSON.stringify({ failureCode })}::jsonb` })
      .where(eq(agents.id, agentId));
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "queued" });
    const projected = (await executionProjectionsForRuns(db, companyId, [runId])).get(runId);
    expect(projected).toMatchObject({
      phase: "queued", label: "Agent setup needs attention", cause: "agent_setup_failed", canStop: true,
      setupFailure: { code, title }, nextAction: expect.any(String),
    });
    expect(JSON.stringify(projected)).not.toMatch(/private|__proto__/);
    await db.update(agents).set({
      lifecycleError: "Execution configuration check failed. The remote Runner is being updated.",
      lifecycleOperation: { id: randomUUID(), hostComplete: false, completedPluginIds: [], attempts: 1,
        retryAt: new Date(Date.now() + 60_000).toISOString(), ...{ failureCode } },
    }).where(eq(agents.id, agentId));
    expect((await executionProjectionsForRuns(db, companyId, [runId])).get(runId)).toMatchObject({
      phase: "queued", label: "Waiting for agent setup", cause: "agent_setup_pending",
      nextAction: "This turn starts automatically after the agent finishes setup and verification.",
    });
    expect((await executionProjectionsForRuns(db, companyId, [runId])).get(runId)).not.toHaveProperty("setupFailure");
    expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]).toMatchObject({ status: "queued", startedAt: null });
    expect((await executionProjectionsForRuns(db, randomUUID(), [runId])).size).toBe(0);
    await db.update(agents).set({ lifecycleState: "ready", status: "idle", lifecycleError: null }).where(eq(agents.id, agentId));
    expect((await executionProjectionsForRuns(db, companyId, [runId])).get(runId)).toMatchObject({ label: "Queued", cause: null });
    expect((await executionProjectionsForRuns(db, companyId, [runId])).get(runId)).not.toHaveProperty("setupFailure");
    // Historical or started work must not inherit a later setup failure.
    await db.update(agents).set({ lifecycleState: "verifying", status: "paused", lifecycleError: "safe failure" }).where(eq(agents.id, agentId));
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    expect((await executionProjectionsForRuns(db, companyId, [runId])).get(runId)?.label).toBe("Completed");
  });

  it("reads recovered files on a cancelled run through the real batched query", async () => {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Stopped workspace", issuePrefix: "SWP" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Reviewer", adapterType: "paperclip_runner" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Review current changes", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId,
      runtimeMode: "native", status: "cancelled", finishedAt: new Date(),
      contextSnapshot: { issueId }, resultJson: { workspaceRestoreFailure: "restore_failed" } });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "observed" });
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      cause: "native_continuation_requires_reconciliation", fingerprint: `native-workspace:${runId}`,
      ownerType: "system", status: "resolved", outcome: "blocked", resolvedAt: new Date(),
      nextAction: "The original sandbox is retained for workspace repair.",
      evidence: { runId, continuationDelivery: "invalidated",
        automaticRecovery: { replay: "blocked", actionOutcome: "unknown", policy: "preserve_without_replay_v1" },
        workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId, status: "recovered",
          stage: "saving_receipts", attempt: 1, attemptLimit: 6, retryable: true, requestIds: [] },
      } });
    const projections = await executionProjectionsForRuns(db, companyId, [runId]);
    expect(projections.get(runId)).toMatchObject({ phase: "recovery_needed", label: "Stopped",
      nextAction: "Saved work recovered. Send a message to continue.", permittedActions: ["inspect_run"] });
  });
  it("advertises Stop for a failed native retry from the real batched coordinator read", async () => {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Pending native retry", issuePrefix: "PNR" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Pending retry", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId,
      runtimeMode: "native", status: "failed", finishedAt: new Date(), contextSnapshot: { issueId } });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "retryable_failure", resultId: null });
    const projections = await executionProjectionsForRuns(db, companyId, [runId]);
    expect(projections.get(runId)).toMatchObject({ canStop: true });
    await db.update(heartbeatRuns).set({ driverKind: "grok_bot_mcp" }).where(eq(heartbeatRuns.id, runId));
    expect((await executionProjectionsForRuns(db, companyId, [runId])).get(runId)?.canStop).toBe(false);
    await db.update(heartbeatRuns).set({ driverKind: "codex_app_server" }).where(eq(heartbeatRuns.id, runId));
    for (const status of ["succeeded", "cancelled", "timed_out"] as const) {
      await db.update(heartbeatRuns).set({ status }).where(eq(heartbeatRuns.id, runId));
      expect((await executionProjectionsForRuns(db, companyId, [runId])).get(runId)?.canStop).toBe(false);
    }
    await db.update(heartbeatRuns).set({ status: "failed", runtimeMode: "legacy" }).where(eq(heartbeatRuns.id, runId));
    expect((await executionProjectionsForRuns(db, companyId, [runId])).get(runId)?.canStop).toBe(false);
    await db.update(heartbeatRuns).set({ runtimeMode: "native" }).where(eq(heartbeatRuns.id, runId));
    for (const phase of ["observed", "terminal_failure", "committed"] as const) {
      await db.update(nativeRunFinalizations).set({ phase }).where(eq(nativeRunFinalizations.runId, runId));
      expect((await executionProjectionsForRuns(db, companyId, [runId])).get(runId)?.canStop).toBe(false);
    }
    await db.update(nativeRunFinalizations).set({ phase: "retryable_failure" }).where(eq(nativeRunFinalizations.runId, runId));
    const [contract] = await db.insert(completionContracts).values({ companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test", risk: "low", completionAuthority: "server",
      incompleteCriteriaPolicy: "deny", contractJson: {}, canonicalSha256: randomUUID(), createdByActorType: "agent", createdByActorId: agentId }).returning();
    await db.update(heartbeatRuns).set({ completionContractId: contract.id }).where(eq(heartbeatRuns.id, runId));
    const [accepted] = await db.insert(nativeRunResults).values({ companyId, issueId, runId, completionContractId: contract.id,
      schemaStatus: "accepted", serverFingerprint: randomUUID(), canonicalSha256: randomUUID(), resultJson: { summary: "Accepted result" } }).returning();
    await db.update(nativeRunFinalizations).set({ resultId: accepted.id }).where(eq(nativeRunFinalizations.runId, runId));
    expect((await executionProjectionsForRuns(db, companyId, [runId])).get(runId)?.canStop).toBe(false);
    expect((await executionProjectionsForRuns(db, randomUUID(), [runId])).has(runId)).toBe(false);
    await db.delete(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    expect((await executionProjectionsForRuns(db, companyId, [runId])).get(runId)?.canStop).toBe(false);
  });

  it("names the wait when a stopped predecessor still holds the task's runner", async () => {
    // Staging: a hung native run was stopped by the board, then a resume
    // comment queued a successor. The stopped run's controller still held its
    // execution lease, so the successor sat "Queued" with no reason.
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    const stoppedRunId = randomUUID(), successorRunId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Stopped predecessor", issuePrefix: "SPR" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Long foreground tool", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: stoppedRunId, companyId, agentId, nativeIssueId: issueId,
      runtimeMode: "native", status: "cancelled", finishedAt: new Date(), contextSnapshot: { issueId } });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: stoppedRunId, phase: "observed",
      leaseOwner: "controller-a", leaseExpiresAt: new Date(Date.now() + 60_000) });
    await db.insert(heartbeatRuns).values({ id: successorRunId, companyId, agentId,
      runtimeMode: "native", status: "queued", contextSnapshot: { issueId } });
    expect((await executionProjectionsForRuns(db, companyId, [successorRunId])).get(successorRunId)).toMatchObject({
      phase: "queued", label: "Waiting for previous run to stop", cause: "previous_run_settling", canStop: true,
    });
    // An expired lease still owned by a controller still holds admission.
    await db.update(nativeRunFinalizations).set({ leaseExpiresAt: new Date(Date.now() - 60_000) })
      .where(eq(nativeRunFinalizations.runId, stoppedRunId));
    expect((await executionProjectionsForRuns(db, companyId, [successorRunId])).get(successorRunId)?.cause)
      .toBe("previous_run_settling");
    // A released claim whose finalization is still unsettled keeps holding admission.
    await db.update(nativeRunFinalizations).set({ leaseOwner: null, leaseExpiresAt: null })
      .where(eq(nativeRunFinalizations.runId, stoppedRunId));
    expect((await executionProjectionsForRuns(db, companyId, [successorRunId])).get(successorRunId)?.cause)
      .toBe("previous_run_settling");
    // Once finalization settles, the wait is ordinary.
    await db.update(nativeRunFinalizations).set({ phase: "terminal_failure" })
      .where(eq(nativeRunFinalizations.runId, stoppedRunId));
    expect((await executionProjectionsForRuns(db, companyId, [successorRunId])).get(successorRunId)).toMatchObject({
      phase: "queued", label: "Queued", cause: null,
    });
    // Another agent's held run on the same task is not this turn's predecessor.
    const otherAgentId = randomUUID(), otherRunId = randomUUID();
    await db.insert(agents).values({ id: otherAgentId, companyId, name: "Other", adapterType: "paperclip_runner" });
    await db.insert(heartbeatRuns).values({ id: otherRunId, companyId, agentId: otherAgentId, nativeIssueId: issueId,
      runtimeMode: "native", status: "cancelled", finishedAt: new Date(), contextSnapshot: { issueId } });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: otherRunId, phase: "observed",
      leaseOwner: "controller-b", leaseExpiresAt: new Date(Date.now() + 60_000) });
    expect((await executionProjectionsForRuns(db, companyId, [successorRunId])).get(successorRunId)?.cause).toBeNull();
  });
});
