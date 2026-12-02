import { randomUUID, createHash } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, companies, createDb, heartbeatRuns, issueComments, issueRecoveryActions,
  heartbeatRunEvents, issues, environmentLeases, nativeRunFinalizations,
  agentWakeupRequests, approvals, issueApprovals, type Db,
} from "@paperclipai/db";
import type { ExecutionContinuationEnvelope } from "@paperclipai/shared";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { buildNativeExecutionInput } from "./native-runtime/native-execution-input.js";
import { nativeRuntimeContextFixture } from "./native-runtime/runtime-context.test-fixture.js";
import { NativeTurnPromptExceedsCommandBoundError, NATIVE_TURN_PROMPT_EXCEEDS_COMMAND_BOUND, nativeInputRevision } from "./native-runtime/native-turn-budget.js";
import { buildHeartbeatRunStopMetadata, mergeHeartbeatRunStopMetadata } from "./heartbeat-stop-metadata.js";
import { legacyExecutionNeedsReconciliationWithEvidence, terminalizeLegacyExecution } from "./legacy-execution-recovery.js";
import { isFailedNativePreparation } from "./cancelled-native-startup.js";
import { admitExplicitNativeContinuation } from "./explicit-native-continuation.js";
import { remoteTerminationReceipt } from "./remote-execution-termination.js";
import { getExecutionBlocker } from "./execution-blocker.js";

// No mocks: the input builder, evidence readers, recovery writer and human
// continuation gate all run unchanged against an isolated, migrated Postgres.
describe("G5: a preparation size refusal must not require a board reconciliation", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("g5-size-preparation-");
    db = createDb(database.connectionString);
  }, 90_000);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

  function sizeError(companyId: string, issueId: string, agentId: string, runId: string) {
    const message = { id: randomUUID(), authorType: "user", authorId: "person", createdByRunId: null,
      body: "x".repeat(600_000), createdAt: "2026-01-01T00:00:00Z", updatedAt: "2026-01-01T00:00:00Z", deleted: false, sourceTrust: null };
    const continuation: ExecutionContinuationEnvelope = { version: 1, companyId, issueId, objective: "Continue",
      objectiveSource: { kind: "comment", id: message.id, revision: message.updatedAt },
      trigger: { reason: "issue_commented", interactionId: null, sourceRunId: null }, originCommentIds: [], messages: [message],
      completedActions: [], humanResponses: [], interactionOutcomes: [], completedWork: null, unresolvedInteractionIds: [],
      coverage: { kind: "full_task_history", throughCommentId: message.id, summaryThroughCommentId: null } };
    const issue = { id: issueId, title: "Continue", description: null, workMode: "standard" };
    try {
      buildNativeExecutionInput({ companyId, runId, agentId, provider: "pi_rpc", normalizedSessionId: randomUUID(),
        resumedSession: true, previousTurn: { runId: randomUUID(), task: issue }, issue, taskPrompt: "Continue",
        workspace: { id: runId, cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
        wakePayload: { reason: "issue_commented", executionContinuation: continuation }, boundCommandBytes: true,
        runtimeContext: nativeRuntimeContextFixture(),
        completionContract: { id: "contract", sha256: "a".repeat(64), schemaVersion: "paperclip.run-result.v1",
          contract: { revision: "1", objective: "Continue", criteria: [{ id: "output", requirement: "Continue" }] } } });
    } catch (error) {
      expect(error).toBeInstanceOf(NativeTurnPromptExceedsCommandBoundError);
      const refusal = error as NativeTurnPromptExceedsCommandBoundError;
      expect(refusal.code).toBe(NATIVE_TURN_PROMPT_EXCEEDS_COMMAND_BOUND);
      expect(refusal.promptCause?.bytes).toBeGreaterThanOrEqual(600_000);
      return { refusal, revision: nativeInputRevision(issue, [message]) };
    }
    throw new Error("G5 test trigger did not refuse the oversized selected input");
  }

  async function seed(leased = false, attempt = 0) {
    const companyId = randomUUID(), issueId = randomUUID(), agentId = randomUUID(), runId = randomUUID();
    const commentId = randomUUID(), successorRunId = randomUUID();
    const { refusal, revision } = sizeError(companyId, issueId, agentId, runId);
    const resultJson = mergeHeartbeatRunStopMetadata({
      executionRecovery: { kind: "bootstrap", providerWorkStarted: false },
      nativeTurnPromptRefusalCause: refusal.promptCause, nativeTurnPromptRefusalInput: revision,
    }, buildHeartbeatRunStopMetadata({ adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc" },
      outcome: "failed", errorCode: refusal.code, errorMessage: refusal.message }));
    await db.insert(companies).values({ id: companyId, name: "G5", defaultResponsibleUserId: "person", issuePrefix: `G${companyId.replaceAll("-", "")}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Native", role: "engineer", adapterType: "paperclip_runner", status: "idle" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Continue", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, scopeKind: "issue", issueId,
      status: "failed", runtimeMode: "legacy", executionStage: "preparing", errorCode: refusal.code, error: refusal.message,
      startedAt: new Date("2026-01-01T10:00:00Z"), finishedAt: new Date("2026-01-01T10:00:04Z"),
      contextSnapshot: { issueId }, scheduledRetryAttempt: attempt,
      runnerProfileJson: { adapterDispatch: { adapterType: "paperclip_runner" } }, resultJson,
      ...(leased ? { logStore: "s3_segments", logRef: `${companyId}/${agentId}/${runId}`, logBytes: 0,
        logSha256: createHash("sha256").digest("hex") } : {}),
    });
    let leaseId: string | undefined;
    if (leased) {
      leaseId = randomUUID();
      const lease = { id: leaseId, companyId, heartbeatRunId: runId, issueId, provider: "sandbox_plugin", providerLeaseId: "box-g5" };
      await db.insert(environmentLeases).values({ ...lease, status: "released", leasePolicy: "reuse_by_environment",
        releasedAt: new Date("2026-01-01T10:00:05Z"), cleanupStatus: "success", metadata: {
          remoteExecutionTermination: remoteTerminationReceipt(lease, { providerLeaseId: lease.providerLeaseId, state: "stopped" }),
        } });
      await db.insert(heartbeatRunEvents).values([
        { companyId, agentId, runId, seq: 1, eventType: "lifecycle", level: "info", stream: "system", message: "run started" },
        { companyId, agentId, runId, seq: 2, eventType: "error", level: "error", stream: "system", message: refusal.message },
        { companyId, agentId, runId, seq: 3, eventType: "lifecycle", level: "info", stream: "system", message: "task.run.measured",
          payload: { phase: "task.run.measured", outcome: "failed", durationMs: 4000, durableSettlement: true } },
      ]);
    }
    await db.insert(issueComments).values({ id: commentId, companyId, issueId, authorType: "user", authorUserId: "person",
      body: "reply exactly G5-OK", createdAt: new Date("2026-01-01T11:00:00Z") });
    return { companyId, issueId, agentId, runId, commentId, successorRunId, leaseId, resultJson };
  }
  type Fixture = Awaited<ReturnType<typeof seed>>;
  async function source(f: Fixture) {
    return (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0];
  }
  async function historicalHold(f: Fixture) {
    await db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: f.issueId,
      kind: "active_run_watchdog", ownerType: "board", cause: "legacy_execution_requires_reconciliation",
      fingerprint: `legacy-execution:${f.runId}`, status: "active", nextAction: "Reconcile unknown actions", evidence: { runId: f.runId } });
  }
  async function admit(f: Fixture, mode: "message" | "retry" | "task_retry", dryRun = false) {
    const requestId = randomUUID();
    if (mode === "task_retry") await db.insert(agentWakeupRequests).values({ id: requestId, companyId: f.companyId, agentId: f.agentId,
      source: "on_demand", triggerDetail: "manual", status: "deferred_issue_execution", reason: "task_retry",
      requestedByActorType: "user", requestedByActorId: "person", payload: { issueId: f.issueId,
        taskRetry: { schema: "paperclip.task-retry.v1", generationId: requestId, sourceRunId: f.runId,
          actorId: "person", actorSource: "session", strategy: "evaluate" } } });
    const blocked: string[] = [];
    const result = await db.transaction(async tx => {
      await tx.select().from(issues).where(eq(issues.id, f.issueId)).for("update");
      const result = await admitExplicitNativeContinuation({ db: tx as unknown as Db, companyId: f.companyId, issueId: f.issueId,
        agentId: f.agentId, actorType: "user", actorId: "person", successorRunId: f.successorRunId,
        commentId: mode === "message" ? f.commentId : null, reason: mode === "retry" ? "retry_failed_run" : mode === "message" ? "issue_commented" : "task_retry",
        ...(mode === "retry" ? { failedRunId: f.runId } : {}),
        ...(mode === "task_retry" ? { taskRetryRequestId: requestId } : {}), dryRun,
        onBlocked: reason => blocked.push(reason) });
      if (result && !dryRun) await tx.insert(heartbeatRuns).values({ id: f.successorRunId, companyId: f.companyId, agentId: f.agentId,
        scopeKind: "issue", issueId: f.issueId, status: "queued", contextSnapshot: { issueId: f.issueId, previousRunId: result.previousRunId } });
      return result;
    });
    return { result, blocked };
  }

  it.each([0, 2])("does not create a board-owned action after honest bootstrap size refusal (attempt %s)", async attempt => {
    const f = await seed(false, attempt), run = await source(f);
    expect(await legacyExecutionNeedsReconciliationWithEvidence(db, run)).toBe(false);
    await terminalizeLegacyExecution({ db, run, status: "failed", reconcileIfNeeded: true });
    expect(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId))).toHaveLength(0);
  });

  it.each([false, true])("recognizes the real size code as stopped preparation (leased %s)", async leased => {
    const f = await seed(leased);
    expect(await isFailedNativePreparation(db, await source(f), undefined)).toBe(true);
  });

  for (const leased of [false, true]) for (const mode of ["message", "retry", "task_retry"] as const) {
    it(`admits ${mode} after a ${leased ? "released sandbox" : "pre-box"} refusal without a board act`, async () => {
      const f = await seed(leased);
      await historicalHold(f);
      const before = await source(f);
      const result = await admit(f, mode);
      expect(result.blocked).toEqual([]);
      expect(result.result).toMatchObject({ previousRunId: f.runId });
      expect(await getExecutionBlocker(db, f.companyId, f.issueId)).toBeNull();
      const after = await source(f);
      expect(after.errorCode).toBe(NATIVE_TURN_PROMPT_EXCEEDS_COMMAND_BOUND);
      expect(after.resultJson).toEqual(before.resultJson);
      expect(await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.status, "queued")))).toHaveLength(1);
      const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId));
      expect(hold.status).toBe("resolved");
      expect(hold.evidence).not.toHaveProperty("executionReconciliation");
      console.log(JSON.stringify({ cell: "G5", leased, mode, refusedRunId: f.runId, successorRunId: f.successorRunId,
        refusalCode: after.errorCode, originalCause: after.resultJson?.nativeTurnPromptRefusalCause, blocked: result.blocked,
        oracle: "admission only; not a provider answer or 15-minute scheduler proof" }));
    });
  }

  const contradictions: Array<[string, Partial<typeof heartbeatRuns.$inferInsert>]> = [
    ["unknown error", { errorCode: "unknown_error" }], ["final command size error", { errorCode: "command_payload_too_large" }],
    ["missing bootstrap", { resultJson: {} }], ["provider started", { resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: true } } }],
    ["unknown provider work", { resultJson: { executionRecovery: { kind: "bootstrap" } } }],
    ["process id", { processPid: 999999999 }], ["process group", { processGroupId: 999999999 }], ["process time", { processStartedAt: new Date() }],
    ["native selected", { runtimeModeResolvedAt: new Date() }], ["session after", { sessionIdAfter: "some-session" }],
    ["native session", { nativeSessionId: randomUUID() }], ["input persisted", { runnerProfileJson: { adapterDispatch: { adapterType: "paperclip_runner" }, nativeExecutionInput: {} } }],
    ["sync prepared", { runnerProfileJson: { adapterDispatch: { adapterType: "paperclip_runner" }, nativeWorkspaceSync: {} } }],
    ["wrong adapter", { runnerProfileJson: { adapterDispatch: { adapterType: "process" } } }],
    ["still controlled", { controllerLeaseExpiresAt: new Date(Date.now() + 60_000) }], ["wrong stage", { executionStage: "running" }],
    ["not finished", { finishedAt: null }], ["operator Stop", { status: "cancelled", errorCode: "operator_interrupted" }],
  ];
  it.each(contradictions)("keeps contradictory/unknown preparation held: %s", async (_label, patch) => {
    const f = await seed();
    await db.update(heartbeatRuns).set(patch).where(eq(heartbeatRuns.id, f.runId));
    expect(await isFailedNativePreparation(db, await source(f), undefined)).toBe(false);
    await historicalHold(f);
    const admission = await admit(f, "message", true);
    expect(admission.result).toBeNull();
    expect(await getExecutionBlocker(db, f.companyId, f.issueId)).not.toBeNull();
  });
  it.each(["missing_receipt", "active", "cleanup_failed", "wrong_issue", "pending_cleanup", "provider_event", "unsafe_archive", "unrecovered_files"])("keeps leased preparation held: %s", async kind => {
    const f = await seed(true);
    if (kind === "missing_receipt") await db.update(environmentLeases).set({ metadata: {} }).where(eq(environmentLeases.id, f.leaseId!));
    if (kind === "active") await db.update(environmentLeases).set({ releasedAt: null, status: "active" }).where(eq(environmentLeases.id, f.leaseId!));
    if (kind === "cleanup_failed") await db.update(environmentLeases).set({ cleanupStatus: "failed" }).where(eq(environmentLeases.id, f.leaseId!));
    if (kind === "wrong_issue") await db.update(environmentLeases).set({ issueId: null }).where(eq(environmentLeases.id, f.leaseId!));
    if (kind === "pending_cleanup") {
      const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, f.leaseId!));
      await db.update(environmentLeases).set({ metadata: { ...lease.metadata, pendingCleanupInFlight: true } }).where(eq(environmentLeases.id, f.leaseId!));
    }
    if (kind === "provider_event") await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, agentId: f.agentId, runId: f.runId,
      seq: 4, eventType: "turn.submitted", stream: "system", level: "info", message: "provider work" });
    if (kind === "unsafe_archive" || kind === "unrecovered_files") await db.update(heartbeatRuns).set({ resultJson: { ...f.resultJson,
      workspaceRestoreFailure: kind === "unsafe_archive" ? "restore_unsafe_archive" : "remote_workspace_restore_failed" } }).where(eq(heartbeatRuns.id, f.runId));
    expect(await isFailedNativePreparation(db, await source(f), undefined)).toBe(false);
    await historicalHold(f);
    expect((await admit(f, "message", true)).result).toBeNull();
  });

  it("does not reinterpret an exhausted unknown bootstrap code as an acknowledged preparation", async () => {
    const f = await seed(false, 2);
    await db.update(heartbeatRuns).set({ errorCode: "unknown_error" }).where(eq(heartbeatRuns.id, f.runId));
    expect(await legacyExecutionNeedsReconciliationWithEvidence(db, await source(f))).toBe(true);
  });
  it("keeps pending approval and pre-stop message controls", async () => {
    const f = await seed(); await historicalHold(f);
    const [approval] = await db.insert(approvals).values({ companyId: f.companyId, type: "hire_agent", status: "pending", payload: {} }).returning();
    await db.insert(issueApprovals).values({ companyId: f.companyId, issueId: f.issueId, approvalId: approval.id });
    expect((await admit(f, "message", true)).blocked).toEqual(["decision_pending"]);
    await db.delete(issueApprovals).where(eq(issueApprovals.issueId, f.issueId));
    await db.update(issueComments).set({ createdAt: new Date("2026-01-01T09:00:00Z") }).where(eq(issueComments.id, f.commentId));
    expect((await admit(f, "message", true)).blocked).toEqual(["message_predates_stop"]);
  });
});
