// Past runs a process agent cannot produce. Write only to the fast-flow server's disposable database.
// The normal routes do all the reading, recovery and delivery.
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { and, eq, sql } from "drizzle-orm";
import {
  agents, agentWakeupRequests, createDb, environmentLeases, environments, heartbeatRunEvents, heartbeatRuns,
  issueComments, issueRecoveryActions, issues, nativeRunFinalizations, workspaceOperations,
} from "@paperclipai/db";
import { createSystemRecovery } from "../../services/system-recovery-state.js";
import { buildStrandedRecoveryEscalationNotice } from "../../services/recovery/stranded-notice.js";
import { offerRetryWithout, REMOTE_WORKSPACE_SAVE_MISSING, savedFilesMissing } from "../../services/remote-workspace-missing-save-reason.fork.js";

const { database } = JSON.parse(readFileSync(process.argv[2]!, "utf8"));
const { companyId, agentId, userId, issueId, chat, runId, action } = JSON.parse(readFileSync(0, "utf8"));
const db = createDb(database.connectionString);
const startedAt = new Date(Date.now() - 60_000), finishedAt = new Date();
const run = { id: runId, companyId, agentId, issueId, scopeKind: "issue", invocationSource: "automation",
  contextSnapshot: { issueId, taskId: issueId, ...(chat ? { conversationSessionGeneration: 0 } : {}) },
  createdAt: startedAt, startedAt, finishedAt };

async function missing() {
  const error = offerRetryWithout(`remote_workspace_restore_failed: step=snapshot_download; ${REMOTE_WORKSPACE_SAVE_MISSING}`,
    randomUUID(), action === "many", action === "again");
  await db.insert(heartbeatRuns).values({ ...run, status: "failed", errorCode: "remote_workspace_restore_failed", error,
    resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } });
  const notice = buildStrandedRecoveryEscalationNotice({ recoveryActionId: randomUUID(), recoveryOwner: null, retryOffered: true,
    sourceRun: { id: runId, agentId, status: "failed", errorCode: "remote_workspace_restore_failed", savedFilesMissing: savedFilesMissing(error) } });
  await db.insert(issueComments).values({ companyId, issueId, authorType: "system", ...notice });
}

// The files have been saved but there is no receipt yet for the remote process ending.
async function stopped() {
  const actionId = randomUUID(), leaseId = randomUUID(), savedId = randomUUID(), recordedAt = finishedAt.toISOString();
  const restore = { workspaceRestoreFailure: "restore_failed", workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1", leaseIds: [leaseId] } };
  await db.insert(heartbeatRuns).values({ ...run, status: "cancelled", errorCode: "cancelled", error: "Cancelled by a board operator",
    runtimeMode: "native", runtimeModeResolvedAt: startedAt, nativeIssueId: issueId, responsibleUserId: userId, resultJson: {
      ...restore, startupPreparationSettledAt: recordedAt,
      cancellation: { reason: "Cancelled by a board operator", source: "operator", expected: true, initiator: { type: "user", id: userId }, recordedAt },
      nativeCancellation: { schema: "paperclip.native-cancellation.v1", runId, companyId, issueId, scope: "run", effects: ["release_run_resources"],
        reasonCode: "cancellation_run_only", dispatchState: "acknowledged", dispatched: false, recordedAt, acknowledgedAt: recordedAt },
    } });
  await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "terminal_failure" });
  await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 1, eventType: "native.process_start_requested",
    stream: "system", level: "info", message: "runner start requested" });
  const [environment] = await db.insert(environments).values({ name: `env-${runId}`, driver: "sandbox" }).returning();
  await db.insert(environmentLeases).values({ id: leaseId, companyId, issueId, heartbeatRunId: runId, environmentId: environment!.id,
    provider: "sandbox-test", providerLeaseId: `lease-${runId}`, leasePolicy: "reuse_by_environment", status: "released", cleanupStatus: "success",
    releasedAt: finishedAt, metadata: {} });
  await db.insert(workspaceOperations).values([
    { id: savedId, companyId, issueId, heartbeatRunId: runId, phase: "workspace_recovery", status: "succeeded", finishedAt,
      metadata: { recoveryActionId: actionId, leaseId, storage: "remote_workspace", generation: 1 } },
    { companyId, issueId, heartbeatRunId: runId, phase: "workspace_finalize", status: "succeeded", finishedAt,
      metadata: { owningService: "workspace_recovery", preservationOperationIds: [savedId] } }]);
  await db.insert(issueRecoveryActions).values({ id: actionId, companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
    cause: "native_continuation_requires_reconciliation", fingerprint: `native-workspace:${runId}`, status: "resolved", outcome: "blocked", ownerType: "system",
    resolvedAt: finishedAt, attemptCount: 1, nextAction: "Recovering saved work…", evidence: {
      ...restore, runId, originalFailureCode: "cancelled", continuationDelivery: "invalidated", systemRecoveryActiveAt: Date.now(),
      automaticRecovery: { policy: "preserve_without_replay_v1", runId, replay: "blocked", actionOutcome: "unknown", recordedAt },
      systemRecovery: { ...createSystemRecovery(runId), phase: "reconcile_effects", state: "complete", attemptId: randomUUID(),
        attempts: 1, revision: 4, capturePolicyVersion: 3, preservationOperationIds: [savedId] },
      workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId, status: "recovered", stage: "saving_receipts", attempt: 1, attemptLimit: 6, retryable: true, requestIds: [] },
    } });
}

async function reply() {
  const at = new Date(), commentId = randomUUID();
  await db.insert(issueComments).values({ id: commentId, companyId, issueId, authorType: "user", authorUserId: userId, body: "Please check the cover." });
  await db.insert(heartbeatRuns).values({ ...run, createdAt: at, startedAt: at, finishedAt: null, status: "running",
    runtimeMode: "native", runtimeModeResolvedAt: at, nativeIssueId: issueId, responsibleUserId: userId, nextEventSeq: 2,
    contextSnapshot: { ...run.contextSnapshot, wakeCommentId: commentId, wakeCommentIds: [commentId] } });
  await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
  await append(1, "progress", "Checking the cover.");
}

async function append(seq: number, kind: string, text: string) {
  const eventType = kind === "tool" ? "item.started" : "item.completed";
  const payload = kind === "tool"
    ? { kind: "dynamicToolCall", item: { type: "tool_use", id: String(seq), name: text, input: text === "bash" ? { command: "make proof" } : {} } }
    : { kind: "agentMessage", channel: kind, text };
  await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq, eventType, stream: "system", level: "info",
    payload: { prpEvent: { schema: "paperclip.prp.event.v1", sourceEventId: String(seq), sourceSeq: seq, sourceInstanceId: "runner",
      sourceKind: "runner", runId, normalizedSessionId: runId, eventType, schemaVersion: 1, priority: 1,
      emittedAt: new Date().toISOString(), itemId: String(seq), payload } } });
  await db.update(heartbeatRuns).set({ nextEventSeq: seq + 1 }).where(eq(heartbeatRuns.id, runId));
}

async function interrupted() {
  const commentId = randomUUID();
  const opening = randomUUID();
  await db.insert(issueComments).values({ id: opening, companyId, issueId, authorType: "user", authorUserId: userId, body: "Draw a cover.", createdAt: startedAt });
  await db.insert(heartbeatRuns).values({ ...run, contextSnapshot: { ...run.contextSnapshot, wakeCommentId: opening, wakeCommentIds: [opening] }, status: "cancelled", runtimeMode: "native", nativeIssueId: issueId,
    errorCode: "operator_interrupted", resultJson: { executionCancellation: { state: "requested", requestedAt: finishedAt.toISOString() } } });
  await append(1, "progress", "Drawing the cover.");
  console.log(JSON.stringify(finishedAt.getTime()));
  await db.insert(issueComments).values({ id: commentId, companyId, issueId, authorType: "user", authorUserId: userId, body: "Use two colours." });
  await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", triggerDetail: "system", reason: "issue_commented",
    status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId, payload: { issueId, commentId,
      queuedCommentInterrupt: { actorId: userId, requestedAt: finishedAt.toISOString() },
      _paperclipWakeContext: { issueId, taskId: issueId, source: "issue.comment", wakeReason: "issue_commented", commentId, wakeCommentId: commentId, wakeCommentIds: [commentId] } } });
}

async function retries() {
  const rows = await db.select({ intent: sql<Record<string, unknown>>`${agentWakeupRequests.payload}->'taskRetry'` }).from(agentWakeupRequests)
    .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.reason, "task_retry"), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`));
  return rows.map(({ intent }) => ({ sourceRunId: intent.sourceRunId, actorSource: intent.actorSource, withoutSavedFiles: intent.withoutSavedFiles ?? false }));
}

try {
  if (action === "retries") console.log(JSON.stringify(await retries()));
  else if (Array.isArray(action)) await append(action[0], action[1], action[2]);
  else if (action === "finish") {
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt }).where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId)));
    await db.update(issues).set({ executionRunId: null }).where(and(eq(issues.id, issueId), eq(issues.executionRunId, runId)));
  } else {
    await db.update(agents).set({ adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", sessionContinuity: "continuous" },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: action === "stop" || action === "reply" } } }).where(and(eq(agents.id, agentId), eq(agents.companyId, companyId)));
    await db.update(issues).set({ status: ['stop', 'reply', 'interrupt'].includes(action) ? "in_progress" : "blocked", assigneeAgentId: agentId, responsibleUserId: userId })
      .where(and(eq(issues.id, issueId), eq(issues.companyId, companyId)));
    if (action === "interrupt") await interrupted();
    else if (action === "reply") await reply();
    else if (action === "stop") await stopped();
    else await missing();
  }
} finally { await db.$client.end(); }
