import { canActorRetryConversation } from "../lib/conversation-wake-policy.js";
import { notifyStrandedAgentStatus } from "./live-run-recovery-notifications.js";
import { notifyExternalConversationSettlement } from "./external-conversation-settlement-notifications.js";
import { writeExecutionControl } from "./execution-control-notifications.js";
import { DELIVERY_QUEUES } from "./delivery-work-notifications.js";
import { GIT_STATE_RESTORED_KEY, GIT_STATE_RESTORED_TEXT } from "./git-state-restore.js";
import { z } from "zod";
import { userStopBoundaryAt } from "./run-cancellation.js";
import { resultBesidesStartStopSql } from "./person-stop-result.js";
import { readWorkspaceRecovery } from "./workspace-recovery-receipt.js";
import { randomUUID } from "node:crypto";
import { taskRetryRunAncestry } from "./recovery-run-ancestry.js";
import { and, desc, eq, inArray, isNull, ne, or, sql } from "drizzle-orm";
import { agents, agentWakeupRequests, chatActions, chatConversations, chatEndpoints, heartbeatRuns, issues, issueComments, runIdentityContexts, issueRecoveryActions, type Db } from "@paperclipai/db";
import { conflict, forbidden, notFound, unprocessable, HttpError } from "../errors.js";
import { logActivity, persistActivity, type ActivityPublication } from "./activity-log.js";
import { WORKSPACE_BUSY_HOLDER_STALE_AFTER_MS } from "../modules/run-dispatch/index.js";
import { REMOTE_WORKSPACE_WRITER_PENDING_CODE } from "./remote-workspace-writer-hold.js";
import { remoteExecutionHasReleased } from "./remote-execution-termination.js";
import { boundRunIssueIdSql } from "./run-task-binding.js";
import { createSystemRecovery, readSystemRecovery, savedFilesUnrecoverable } from "./system-recovery-state.js";
import { adoptSystemRecovery, updateSystemRecovery } from "./system-recovery.js";
import { notifyChatActionWork } from "./chat-work-notifications.js";
import { authorizationService } from "./authorization.js";
import { preserveNativeFailedWorkspace, preserveTaskRemoteWorkspaceWriter } from "./native-runtime/native-failed-workspace-recovery.js";
import { NativeWorkspaceFinalizationBusyError } from "./native-runtime/native-workspace-finalization-ownership.js";
import { adapterExecutionControls } from "./adapter-execution-control.js";
import { hasRequiredWorkspaceRecovery } from "./workspace-restore-recovery-state.js";
import { deferredChatInputPredicate, resumeDeferredChatWake, unadmittedChatWakeupCondition } from "./durable-chat-wakeup.js";
import { notifyDeferredExecutionWork } from "./deferred-execution-notifications.js";
import { hasPendingRunCleanup } from "./execution-blocker.js";
import { beforeCapTurn, refuseCapRetry, withdrawCapForRetry } from "./native-runtime/cap-start.fork.js";
import { liveExecutionOwnerCondition, taskAttemptCondition } from "./task-retry-eligibility.js";
import { personRetryOwedQuestionIds, undeliveredContinuation } from "./fresh-continuation-retry-fold.js";
import { answerCustody } from "./question-response-delivery.js";
import { type TaskRetryModelCorrection } from "@paperclipai/shared";
import { parseObject } from "../adapters/utils.js";
import { applyPiChatModelCorrection, isPiChatStartupModelRejection, piChatModelRetrySelectionSchema, readPiChatTerminalAttempt,
  resolvePiChatModelCorrection, type PiChatModelRetrySelection } from "./native-runtime/pi-chat-model-retry.js";
import { normalizePiIssueModelSelection } from "../adapters/pi-model-selection.js";
import { PersistedExecutionWaitRefusal, writeDeferredExecutionWait } from "./deferred-execution-wait.js";
import { rearmExhaustedNativeFinalization } from "./native-runtime/exhausted-finalization-retry.js";
import { NativeChatReviewPresentationContentionError } from "./native-runtime/native-chat-review-presentation.js";
import { isExternalChatWaitAuthorizationContention } from "./native-runtime/chat-attachment-reuse.js";
import { isSupersededReviewStop } from "./superseded-review-stop.js";
import { selectTaskRetryInput } from "./chat-channels/task-retry-input.js";
import { CLAUDE_CODE_VERSION_FAILURE, claudeCodeRetryBlocks } from "./claude-code-version-failure.js";
import {
  ACCEPTED_CONFIRMATION_KINDS,
  isStoppedAcceptedConfirmationRun,
  readStrandedAcceptedConfirmationForRun,
} from "./stopped-accepted-confirmation.js";

export async function taskRetryMutationAllowed(db: Db, input: {
  companyId: string; issueId: string; actorId: string; actorSource: TaskRetryIntent["actorSource"];
}) {
  const [issue] = await db.select({ status: issues.status, assigneeAgentId: issues.assigneeAgentId,
    assigneeUserId: issues.assigneeUserId }).from(issues).where(and(eq(issues.companyId, input.companyId), eq(issues.id, input.issueId)));
  if (!issue) return false;
  const permission = await authorizationService(db).decide({
    actor: { type: "board", userId: input.actorId, source: input.actorSource }, action: "issue:mutate",
    resource: { type: "issue", companyId: input.companyId, issueId: input.issueId, ...issue },
  });
  return permission.allowed;
}

export function assertTaskRetryConversationAllowed(
  issue: { conversationAgentId?: string | null; conversationUserId?: string | null },
  actorId: string,
) {
  if (!canActorRetryConversation(issue, actorId)) throw forbidden("Only the conversation owner can retry a chat run");
}

const taskRetryIntentSchema = z.object({
  schema: z.literal("paperclip.task-retry.v1"), generationId: z.string().uuid(), sourceRunId: z.string().uuid(),
  actorId: z.string().min(1), actorSource: z.enum(["local_implicit", "session", "board_key", "cloud_tenant"]).default("session"), strategy: z.enum(["evaluate", "continue", "fresh_isolated_workspace", "finalize_result"]),
  chatActionId: z.string().uuid().optional(), canonicalIntentId: z.string().uuid().optional(),
  queuedChatRequestId: z.string().uuid().optional(),
  modelCorrection: z.lazy(() => piChatModelRetrySelectionSchema).optional(),
  initiatedBy: z.enum(["restart_recovery", "provider_limit_reset", "person_comment"]).optional(),
  restartWithoutSavedInput: z.literal(true).optional(),
  /** Fork: the person goes on without the saved files that the source run didn't find. */
  withoutSavedFiles: z.literal(true).optional(),
  wakeCommentIds: z.array(z.string().uuid()).optional(),
  boardMessageOrigin: z.object({ commentId: z.string().uuid(), identityContextId: z.string().uuid() }).optional(),
  acceptedConfirmationOrigin: z.object({
    interactionId: z.string().uuid(),
    interactionKind: z.enum(ACCEPTED_CONFIRMATION_KINDS),
    interactionStatus: z.literal("accepted"),
    resolvedByUserId: z.string().min(1),
  }).optional(),
});
export type TaskRetryIntent = z.infer<typeof taskRetryIntentSchema>;

/** Dispatch declines a Retry intent for this reason when its own requester,
 * not the task's shared state, prevents it from starting; a click by a user
 * with access replaces it. An edited saved board message
 * (`retry_source_changed`) is terminal: only new input continues. */
export const DECLINED_TASK_RETRY_REASONS = ["retry_authority_denied", "github_review_requester_mismatch"] as const;
export function isDeclinedTaskRetry(payload: Record<string, unknown> | null | undefined) {
  const wait = payload?.executionWait;
  const reason = wait && typeof wait === "object" && !Array.isArray(wait) ? (wait as Record<string, unknown>).reason : null;
  return DECLINED_TASK_RETRY_REASONS.some(value => value === reason);
}
export function readTaskRetryIntent(payload: Record<string, unknown> | null | undefined): TaskRetryIntent | null {
  const result = taskRetryIntentSchema.safeParse(payload?.taskRetry);
  return result.success ? result.data : null;
}

/** The canonical receipt of a click or the Retry a person's message
 * requested. Restart and limit recovery also record a user as their actor,
 * but neither is a new request from that person. Channel replay, model
 * changes and accepted confirmations have their own admission checks. */
export async function waitingPersonRetry(db: Pick<Db, "select">, wake: typeof agentWakeupRequests.$inferSelect) {
  if (wake.reason !== "task_retry" || wake.source !== "on_demand" || wake.triggerDetail !== "manual" ||
      wake.requestedByActorType !== "user" || !wake.idempotencyKey?.startsWith("task-retry:") || wake.runId) return null;
  const intent = readTaskRetryIntent(wake.payload);
  if (!intent || intent.generationId !== wake.id || intent.canonicalIntentId || intent.actorId !== wake.requestedByActorId ||
      !["evaluate", "continue"].includes(intent.strategy) || intent.chatActionId || intent.queuedChatRequestId ||
      intent.boardMessageOrigin || intent.acceptedConfirmationOrigin || intent.modelCorrection) return null;
  if (!intent.initiatedBy || intent.initiatedBy === "person_comment") return intent;

  // A click can join an earlier automatic request. Only that same person's
  // click for this exact source gives the shared receipt permission to reopen.
  const [joined] = await db.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, wake.companyId), eq(agentWakeupRequests.agentId, wake.agentId),
    eq(agentWakeupRequests.reason, "task_retry"), eq(agentWakeupRequests.status, "coalesced"), isNull(agentWakeupRequests.runId),
    eq(agentWakeupRequests.requestedByActorType, "user"), eq(agentWakeupRequests.requestedByActorId, intent.actorId),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${wake.payload?.issueId}`,
    sql`${agentWakeupRequests.payload}#>>'{taskRetry,sourceRunId}' = ${intent.sourceRunId}`,
    sql`${agentWakeupRequests.payload}#>>'{taskRetry,canonicalIntentId}' = ${wake.id}`,
    sql`coalesce(${agentWakeupRequests.payload}#>>'{taskRetry,initiatedBy}', 'person_comment') = 'person_comment'`,
  )).limit(1);
  const click = readTaskRetryIntent(joined?.payload);
  return click?.generationId === wake.id && click.actorId === intent.actorId ? click : null;
}

/** A board message has its own accepted user identity, not an external inbound
 * receipt. Certify its exact unchanged source and retained pre-provider evidence;
 * this selects the canonical Retry owner and never substitutes chat authority.
 * Normal queue containment and current permissions still govern dispatch. */
export async function readTaskRetryBoardMessageOrigin(db: Db, input: {
  companyId: string; issueId: string; agentId: string; sourceRunId: string; actorId: string;
}) {
  return readBoardMessageRetrySource(db, input, new Set<string>());
}

async function readBoardMessageRetrySource(db: Db, input: {
  companyId: string; issueId: string; agentId: string; sourceRunId: string; actorId: string;
}, seen: Set<string>): Promise<{ commentId: string; identityContextId: string } | null> {
  if (seen.size >= 20 || seen.has(input.sourceRunId) || adapterExecutionControls.has(input.sourceRunId)) return null;
  seen.add(input.sourceRunId);
  const [task] = await db.select({ id: issues.id }).from(issues).where(and(
    eq(issues.id, input.issueId), eq(issues.companyId, input.companyId), eq(issues.assigneeAgentId, input.agentId),
    sql`${issues.status} not in ('done', 'cancelled')`));
  if (!task) return null;
  const sourceConditions = [
      eq(heartbeatRuns.id, input.sourceRunId), eq(heartbeatRuns.companyId, input.companyId),
      eq(heartbeatRuns.agentId, input.agentId), eq(heartbeatRuns.responsibleUserId, input.actorId),
      eq(heartbeatRuns.status, "failed"), eq(heartbeatRuns.runtimeMode, "legacy"), eq(heartbeatRuns.errorCode, "setup_failed"),
      sql`${heartbeatRuns.finishedAt} is not null`,
      sql`(${heartbeatRuns.issueId} is null or ${heartbeatRuns.issueId} = ${input.issueId}::uuid)`,
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${input.issueId}`,
      sql`(${heartbeatRuns.contextSnapshot}->>'taskId' is null or ${heartbeatRuns.contextSnapshot}->>'taskId' = ${input.issueId})`,
      sql`${heartbeatRuns.resultJson}#>>'{executionRecovery,kind}' = 'bootstrap'`,
      sql`${heartbeatRuns.resultJson}#>'{executionRecovery,providerWorkStarted}' = 'false'::jsonb`,
      sql`${heartbeatRuns.resultJson}->>'stopReason' = 'adapter_failed'`,
      sql`not exists (select 1 from jsonb_object_keys(case when jsonb_typeof(${heartbeatRuns.resultJson}) = 'object'
        then ${resultBesidesStartStopSql(heartbeatRuns.resultJson)} else '{}'::jsonb end) key
        where key not in ('effectiveTimeoutSec', 'executionRecovery', 'stopReason', 'timeoutConfigured', 'timeoutFired', 'timeoutSource', 'failureCause'))`,
      sql`${heartbeatRuns.runnerProfileJson}->'adapterDispatch' = '{"adapterType":"paperclip_runner"}'::jsonb`,
      sql`not exists (select 1 from jsonb_object_keys(case when jsonb_typeof(${heartbeatRuns.runnerProfileJson}) = 'object'
        then ${heartbeatRuns.runnerProfileJson} else '{}'::jsonb end) key
        where key not in ('adapterDispatch', 'aiConnectionNonAssigneeCommentWake', 'chatControlRecoveryAdmission'))`,
      ...[heartbeatRuns.nativeIssueId, heartbeatRuns.nativeSessionId, heartbeatRuns.nativePhase,
        heartbeatRuns.runtimeModeResolvedAt, heartbeatRuns.runtimeModeResolverVersion, heartbeatRuns.runtimeModeReason, heartbeatRuns.driverKind, heartbeatRuns.driverVersion,
        heartbeatRuns.completionContractId, heartbeatRuns.runnerInstanceId, heartbeatRuns.sessionIdAfter,
        heartbeatRuns.externalRunId, heartbeatRuns.processPid, heartbeatRuns.processGroupId, heartbeatRuns.processStartedAt,
        heartbeatRuns.logStore, heartbeatRuns.logRef, heartbeatRuns.logBytes, heartbeatRuns.logSha256, heartbeatRuns.stdoutExcerpt,
        heartbeatRuns.stderrExcerpt, heartbeatRuns.lastOutputAt, heartbeatRuns.lastOutputBytes,
        heartbeatRuns.lastOutputStream, heartbeatRuns.exitCode, heartbeatRuns.signal].map(column => sql`${column} is null`),
      sql`${heartbeatRuns.lastOutputSeq} = 0`, sql`not ${heartbeatRuns.logCompressed}`,
      sql`(${heartbeatRuns.usageJson} is null or ${heartbeatRuns.usageJson} - 'ledgerScope' = '{}'::jsonb)`,
      sql`(${heartbeatRuns.controllerLeaseExpiresAt} is null or ${heartbeatRuns.controllerLeaseExpiresAt} <= now())`,
      sql`not exists (select 1 from native_run_results where company_id = ${input.companyId}::uuid and run_id = ${input.sourceRunId}::uuid)`,
      sql`not exists (select 1 from native_run_finalizations where company_id = ${input.companyId}::uuid and run_id = ${input.sourceRunId}::uuid)`,
      sql`not exists (select 1 from environment_leases where company_id = ${input.companyId}::uuid and heartbeat_run_id = ${input.sourceRunId}::uuid)`,
      sql`exists (select 1 from heartbeat_run_events where company_id = ${input.companyId}::uuid and run_id = ${input.sourceRunId}::uuid
        and event_type = 'error' and stream = 'system' and source_event_id is null and message = ${heartbeatRuns.error})`,
      sql`exists (select 1 from heartbeat_run_events where company_id = ${input.companyId}::uuid and run_id = ${input.sourceRunId}::uuid
        and event_type = 'lifecycle' and stream = 'system' and source_event_id is null and message = 'task.run.measured'
        and payload->>'durableSettlement' = 'true' and payload->>'outcome' = 'failed')`,
      sql`not exists (select 1 from heartbeat_run_events where company_id = ${input.companyId}::uuid and run_id = ${input.sourceRunId}::uuid
        and (stream <> 'system' or source_event_id is not null or source_instance_id is not null or source_seq is not null
          or source_payload_sha256 is not null or protocol_schema_version is not null or event_type not in ('error', 'agent_observability.unavailable', 'lifecycle')
          or (event_type = 'lifecycle' and (message <> 'task.run.measured' or payload->>'durableSettlement' is distinct from 'true'))
          or (event_type = 'error' and message is distinct from ${heartbeatRuns.error})))`,
  ];
  const [origin] = await db.select({ commentId: issueComments.id, identityContextId: runIdentityContexts.id })
    .from(heartbeatRuns)
    .innerJoin(runIdentityContexts, and(eq(runIdentityContexts.id, heartbeatRuns.activeIdentityContextId),
      eq(runIdentityContexts.companyId, input.companyId), eq(runIdentityContexts.runId, heartbeatRuns.id),
      eq(runIdentityContexts.status, "accepted"), eq(runIdentityContexts.responsibleUserId, input.actorId)))
    .innerJoin(issueComments, and(eq(issueComments.id, runIdentityContexts.messageId),
      eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, input.issueId),
      eq(issueComments.authorType, "user"), eq(issueComments.authorUserId, input.actorId),
      sql`${issueComments.createdByRunId} is null`, sql`${issueComments.deletedAt} is null`,
      eq(issueComments.createdAt, issueComments.updatedAt), sql`nullif(trim(${issueComments.body}), '') is not null`))
    .innerJoin(agentWakeupRequests, and(eq(agentWakeupRequests.id, heartbeatRuns.wakeupRequestId),
      eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.agentId, input.agentId),
      eq(agentWakeupRequests.runId, heartbeatRuns.id), eq(agentWakeupRequests.requestedByActorType, "user"),
      eq(agentWakeupRequests.requestedByActorId, input.actorId), eq(agentWakeupRequests.reason, "issue_reopened_via_comment"), eq(agentWakeupRequests.status, "failed"),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`,
      sql`${agentWakeupRequests.payload}->>'commentId' = ${issueComments.id}::text`))
    .where(and(...sourceConditions,
      sql`${heartbeatRuns.contextSnapshot}->>'source' = 'issue.comment.reopen'`,
      sql`${heartbeatRuns.contextSnapshot}->>'wakeCommentId' = ${issueComments.id}::text`,
      sql`${heartbeatRuns.contextSnapshot}->'wakeCommentIds' = jsonb_build_array(${issueComments.id}::text)`,
    )).limit(1);
  if (origin) return origin;
  // A repeated preparation failure must retain the same certified board
  // source through its real coalesced intent and failed dispatch receipt.
  // Every predecessor is checked again; cycles and long damaged chains fail closed.
  const [successor] = await db.select({ identityContextId: heartbeatRuns.activeIdentityContextId,
    retryId: sql<unknown>`${heartbeatRuns.contextSnapshot}->'taskRetryRequestId'`,
    previousRunId: sql<unknown>`${heartbeatRuns.contextSnapshot}->'previousRunId'`,
    dispatchKey: agentWakeupRequests.idempotencyKey }).from(heartbeatRuns)
    .innerJoin(agentWakeupRequests, and(eq(agentWakeupRequests.id, heartbeatRuns.wakeupRequestId),
      eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.agentId, input.agentId),
      eq(agentWakeupRequests.runId, heartbeatRuns.id), eq(agentWakeupRequests.status, "failed"),
      eq(agentWakeupRequests.reason, "task_retry"), eq(agentWakeupRequests.requestedByActorType, "user"),
      eq(agentWakeupRequests.requestedByActorId, input.actorId)))
    .where(and(...sourceConditions, sql`${heartbeatRuns.contextSnapshot}->'boardMessageRetry' = 'true'::jsonb`)).limit(1);
  if (!successor?.identityContextId || !z.string().uuid().safeParse(successor.retryId).success ||
      successor.dispatchKey !== `task-retry-dispatch:${successor.retryId}`) return null;
  const [receipt] = await db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.id, String(successor.retryId)), eq(agentWakeupRequests.companyId, input.companyId),
    eq(agentWakeupRequests.agentId, input.agentId), eq(agentWakeupRequests.runId, input.sourceRunId),
    eq(agentWakeupRequests.status, "coalesced"), eq(agentWakeupRequests.reason, "task_retry"),
    eq(agentWakeupRequests.requestedByActorType, "user"), eq(agentWakeupRequests.requestedByActorId, input.actorId),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`));
  const intent = readTaskRetryIntent(receipt?.payload);
  if (!intent?.boardMessageOrigin || intent.generationId !== receipt!.id || intent.actorId !== input.actorId ||
      intent.chatActionId || intent.queuedChatRequestId || intent.canonicalIntentId || intent.sourceRunId !== successor.previousRunId) return null;
  const [identity] = await db.select({ id: runIdentityContexts.id }).from(runIdentityContexts).where(and(
    eq(runIdentityContexts.id, successor.identityContextId), eq(runIdentityContexts.companyId, input.companyId),
    eq(runIdentityContexts.runId, input.sourceRunId), eq(runIdentityContexts.responsibleUserId, input.actorId),
    eq(runIdentityContexts.status, "accepted"), eq(runIdentityContexts.cause, "task_retry"),
    eq(runIdentityContexts.parentContextId, intent.boardMessageOrigin.identityContextId),
    sql`${runIdentityContexts.messageId} is null`)).limit(1);
  if (!identity) return null;
  const parent = await readBoardMessageRetrySource(db, { ...input, sourceRunId: intent.sourceRunId }, seen);
  return parent && parent.commentId === intent.boardMessageOrigin.commentId &&
    parent.identityContextId === intent.boardMessageOrigin.identityContextId
    ? { commentId: parent.commentId, identityContextId: identity.id } : null;
}

/** Under the task lock, before consuming the click or selecting a fresh workspace.
 * Cleanup and receipt recovery both come back through this same admission. */
export async function deferRetryDuringSetupCleanup(tx: Parameters<Parameters<Db["transaction"]>[0]>[0],
  wake: typeof agentWakeupRequests.$inferSelect, input: { issueId: string; workspaceId: string; runId: string }, publications: ActivityPublication[]) {
  const { companyId, agentId, id: requestId } = wake;
  const { issueId, workspaceId, runId } = input;
  const [source] = await tx.select({ finishedAt: heartbeatRuns.finishedAt, controllerLeaseExpiresAt: heartbeatRuns.controllerLeaseExpiresAt })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId),
      eq(heartbeatRuns.agentId, agentId), eq(boundRunIssueIdSql(), issueId), eq(heartbeatRuns.status, "failed"),
      eq(heartbeatRuns.runtimeMode, "legacy"), eq(heartbeatRuns.errorCode, "setup_failed"),
      sql`${heartbeatRuns.runnerProfileJson}#>>'{remoteWorkspace,workspaceId}' = ${workspaceId}`));
  if (!source) return false;
  const db = tx as unknown as Db;
  const now = new Date();
  const settling = !source.finishedAt || adapterExecutionControls.has(runId) ||
    (source.controllerLeaseExpiresAt && source.controllerLeaseExpiresAt > now);
  if (!settling) {
    // Cleanup may wake us before the file worker. Use its proof, not the end of the
    // lease, to release an unchanged folder. Normal workspace selection still decides.
    if (parseObject(wake.payload?.executionWait).reason === "setup_workspace_settling" && await remoteExecutionHasReleased(db, companyId, runId)) {
      const { releaseUnchangedRemoteWorkspaceWriterById } = await import("./remote-workspace-unchanged-release.js");
      await releaseUnchangedRemoteWorkspaceWriterById(tx, { companyId, workspaceId, runId });
    }
    return false;
  }
  const { preTurnRetrySession } = await import("./native-runtime/pre-turn-session.js");
  const saved = await preTurnRetrySession(tx, { companyId, issueId, agentId, runId, retry: "task" }, true);
  if (saved?.driverKind !== "pi_rpc") return false;
  if (now.getTime() - (source.finishedAt ?? wake.requestedAt).getTime() < WORKSPACE_BUSY_HOLDER_STALE_AFTER_MS) {
    await writeDeferredExecutionWait(db, { companyId, issueId, agentId, requestId }, { reason: "setup_workspace_settling",
      message: "Waiting for the previous setup to finish cleanup. Your message is saved." }, { replace: true, publications });
    return true;
  }
  // Expire only this click. Leave the failed setup and its unanswered input visible for Retry.
  await notifyStrandedAgentStatus(db, { companyId, agentId });
  await notifyExternalConversationSettlement(db, { companyId, issueId });
  const [expired] = await tx.update(agentWakeupRequests).set({ status: "failed", error: REMOTE_WORKSPACE_WRITER_PENDING_CODE,
    finishedAt: now, updatedAt: now }).where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.id, requestId),
      eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId))).returning({ id: agentWakeupRequests.id });
  if (expired) await logActivity(db, { companyId, actorType: "system", actorId: "task-retry", action: "issue.retry_expired",
    entityType: "issue", entityId: issueId, agentId, runId, details: { requestId, reason: REMOTE_WORKSPACE_WRITER_PENDING_CODE } }, publications);
  return true;
}

/** Caller holds the issue dispatch lock. True means this earlier receipt is
 * not available for dispatch or for a new click to join. A live intervening
 * turn takes that decision away from admission, not the person's question:
 * its release checks which inputs it actually answered. */
export async function retireSupersededTaskRetry(db: Db, input: {
  companyId: string; issueId: string; requestId: string; sourceRunId: string;
}) {
  const [latest] = await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, agentId: heartbeatRuns.agentId })
    .from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, input.companyId),
      or(eq(heartbeatRuns.issueId, input.issueId), eq(heartbeatRuns.nativeIssueId, input.issueId),
        sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${input.issueId}`), taskAttemptCondition(),
    )).orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  if (latest?.id === input.sourceRunId) return false;
  const [wake] = await db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.id, input.requestId),
    inArray(agentWakeupRequests.status, ["deferred_issue_execution", "queued", "claimed"]),
  )).for("update");
  if (!wake) return false;
  if (latest && latest.agentId === wake.agentId && wake.status === "deferred_issue_execution" &&
      wake.payload?.issueId === input.issueId && (await waitingPersonRetry(db, wake))?.sourceRunId === input.sourceRunId) {
    const [issue] = await db.select({ originKind: issues.originKind, executionRunId: issues.executionRunId,
      status: issues.status, conversationAgentId: issues.conversationAgentId }).from(issues).where(and(
      eq(issues.id, input.issueId), eq(issues.companyId, input.companyId), eq(issues.assigneeAgentId, wake.agentId)));
    // A queued run has no executionRunId yet. Conversely, an ended turn may
    // still hold the task between recording its answer and draining the queue.
    if (issue && issue.originKind !== "chat_channel" && (latest.status === "queued" || latest.status === "running" ||
        (issue.executionRunId === latest.id && (issue.status === "done" || issue.conversationAgentId)))) return true;
  }
  await notifyStrandedAgentStatus(db, { companyId: input.companyId, agentId: wake.agentId });
  await notifyExternalConversationSettlement(db, input);
  const retired = await db.update(agentWakeupRequests).set({ status: "skipped", error: "task_retry_superseded",
    finishedAt: new Date(), updatedAt: new Date() }).where(and(
    eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.id, input.requestId),
    eq(agentWakeupRequests.reason, "task_retry"), sql`${agentWakeupRequests.runId} is null`,
    sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`,
    inArray(agentWakeupRequests.status, ["deferred_issue_execution", "queued", "claimed"]),
  )).returning({ id: agentWakeupRequests.id });
  return retired.length > 0;
}

export async function retireTaskRetriesContinuedBy(db: Db, input: {
  companyId: string; issueId: string; agentId: string; sourceRunIds: string[];
}) {
  if (!input.sourceRunIds.length) return;
  const held = and(eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.agentId, input.agentId),
    eq(agentWakeupRequests.reason, "task_retry"), eq(agentWakeupRequests.status, "deferred_issue_execution"),
    isNull(agentWakeupRequests.runId), sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`,
    inArray(sql<string>`${agentWakeupRequests.payload}#>>'{taskRetry,sourceRunId}'`, input.sourceRunIds));
  const [heldRetry] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(held).limit(1);
  if (!heldRetry) return;
  await notifyStrandedAgentStatus(db, { companyId: input.companyId, agentId: input.agentId });
  await notifyExternalConversationSettlement(db, { companyId: input.companyId, issueId: input.issueId });
  await db.update(agentWakeupRequests).set({ status: "skipped", error: "task_retry_superseded",
    finishedAt: new Date(), updatedAt: new Date() }).where(held);
}

type TaskRetryRequest = {
  db: Db; companyId: string; issueId: string; actorId: string;
  idempotencyKey: string; observedRunId: string | null; actorSource?: string;
  retryAction?: "move_forward";
  modelCorrection?: TaskRetryModelCorrection;
  withoutSavedFiles?: true;
  /** Paperclip requests the user's Retry itself: after a restart lost an
   * unstarted turn, once a provider usage limit it waited on has reset, or
   * when a person's comment meets a hold that only a Retry clears. */
  initiatedBy?: "restart_recovery" | "provider_limit_reset" | "person_comment";
  /** Validated input from a lost runner, before its first provider turn. */
  restartCommentIds?: string[];
  prepareChatRetry?: (tx: Db, scope: { companyId: string; issueId: string; agentId: string;
    failedRunId: string; initiatedByUserId: string; retryIntentId?: string }) => Promise<{ actionId: string }>;
  /** Checks a model Retry's effective Pi selection (the chosen model, and the chosen or inherited reasoning level)
   * against the chat's pinned catalog before the Retry is accepted. It throws the selection's own refusal. */
  validateModelCorrection?: (tx: Db, agent: typeof agents.$inferSelect, overrides: unknown) => Promise<void>;
};

/** Activity actor for a Retry: the user, or the Paperclip hook acting for them. */
function automaticRetryActor(input: Pick<TaskRetryRequest, "initiatedBy" | "actorId">) {
  if (!input.initiatedBy) return { actorType: "user" as const, actorId: input.actorId };
  return { actorType: "system" as const,
    actorId: input.initiatedBy === "restart_recovery" ? "restart-recovery"
      : input.initiatedBy === "person_comment" ? "person-comment-retry" : "provider-limit-reset" };
}

/** Waits a person's message clears by the same Retry a click sends: a save the
 * workspace's Git state refuses, where Retry continues from the last saved state. */
export const PERSON_COMMENT_RETRY_WAITS: ReadonlySet<string> = new Set(["saved_work_user_action_required"]);

/** R53: a person's comment held by such a wait asks for the Retry that clears
 * it, for that person, under the same task-change authority a Retry click
 * needs. Without that authority the comment keeps its saved wait. The Retry's
 * own admission still decides; the comment itself is the continuation's input. */
export async function requestPersonCommentRetry(input: {
  db: Db; companyId: string; issueId: string; userId: string; commentId: string; holdRunId: string;
  resume: (companyId: string, requestId: string) => Promise<unknown>;
}) {
  if (!await taskRetryMutationAllowed(input.db, { companyId: input.companyId, issueId: input.issueId,
    actorId: input.userId, actorSource: "session" })) return { requested: false as const, reason: "retry_authority_denied" };
  const receipt = await requestTaskRetry({ db: input.db, companyId: input.companyId, issueId: input.issueId,
    actorId: input.userId, actorSource: "session", idempotencyKey: `person-comment:${input.commentId}`,
    observedRunId: input.holdRunId, initiatedBy: "person_comment" });
  if (!receipt.accepted || !receipt.requestId) return { requested: false as const, reason: "retry_stale" };
  if (!("finalizeRunId" in receipt && receipt.finalizeRunId) && !receipt.chatActionId)
    await input.resume(input.companyId, receipt.requestId);
  return { requested: true as const, requestId: receipt.requestId };
}

const TASK_RETRY_CONTENTION_ATTEMPTS = 10;
const TASK_RETRY_CONTENTION_DELAY_MS = 100;

function isExactChatReplayRefusal(error: unknown) {
  return error instanceof HttpError && error.status === 409 &&
    (error.details as Record<string, unknown> | undefined)?.code === "chat_failed_run_retry_not_authorized";
}

function isTaskRetryContention(error: unknown) {
  return error instanceof NativeChatReviewPresentationContentionError || isExternalChatWaitAuthorizationContention(error);
}

/** A task under a board hold (a paused subtree on it or an ancestor, such as a custody hold)
 * refuses every Retry by code, a click or an automatic one, and names the hold: Retry never
 * touches work the hold keeps stopped. The page shows the same words (task-interruption-presentation). */
export async function assertTaskNotHeld(db: Db, issue: { id: string; companyId: string }) {
  const { readTaskRetryHold, taskRetryHoldMessage, TASK_RETRY_HELD_CODE, visibleTaskRetryHold } = await import("./task-retry-hold.js");
  const hold = await readTaskRetryHold(db, issue);
  if (hold) throw conflict(taskRetryHoldMessage(hold), { code: TASK_RETRY_HELD_CODE, hold: visibleTaskRetryHold(hold) });
}

/** Persist a deliberate click under dispatch's issue-first lock order. This
 * transaction never contacts a provider. The normal wake queue owns execution. */
export async function requestTaskRetry(input: TaskRetryRequest) {
  for (let attempt = 1; ; attempt += 1) {
    try {
      return await admitTaskRetry(input);
    } catch (error) {
      if (!isTaskRetryContention(error)) throw error;
      // Chat authorization for the same principal is briefly locked. The whole
      // admission rolled back, so a fresh attempt rereads every fact.
      if (attempt >= TASK_RETRY_CONTENTION_ATTEMPTS)
        throw conflict("Retry is busy because chat authorization is in progress. Try again.",
          { code: "task_retry_busy", retryable: true });
    }
    await new Promise(resolve => setTimeout(resolve, TASK_RETRY_CONTENTION_DELAY_MS));
  }
}

// Fork: check under the issue lock at request and again at admission. The
// automatic Retry receipt itself is not independently saved user input.
export async function restartHasSavedInput(db: Pick<Db, "select">, companyId: string, issueId: string, key: string | null) {
  const [saved] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
    eq(agentWakeupRequests.requestedByActorType, "user"), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
    key ? sql`${agentWakeupRequests.idempotencyKey} is distinct from ${key}` : undefined)).limit(1);
  return Boolean(saved);
}

function admitTaskRetry(input: TaskRetryRequest) {
  return writeExecutionControl(input.db, DELIVERY_QUEUES.workspaceRecovery, async tx => {
    const db = tx as unknown as Db;
    const [issue] = await tx.select().from(issues).where(and(eq(issues.companyId, input.companyId),
      eq(issues.id, input.issueId))).for("update");
    if (!issue) throw notFound("Task not found");
    await assertTaskNotHeld(db, issue);
    // R53: a refused Git-state Retry already restored the last saved files; a turn
    // with no new message would repeat the last request. The person's message continues.
    const [restored] = await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, issue.companyId), eq(issueRecoveryActions.sourceIssueId, issue.id),
      inArray(issueRecoveryActions.status, ["active", "escalated"]),
      sql`${issueRecoveryActions.evidence} ? ${GIT_STATE_RESTORED_KEY}`)).limit(1);
    if (restored) throw conflict(GIT_STATE_RESTORED_TEXT, { code: "task_retry_saved_files_restored" });
    assertTaskRetryConversationAllowed(issue, input.actorId);
    const key = `task-retry:${input.idempotencyKey}`;
    const [sameRequest] = await tx.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.idempotencyKey, key)));
    if (sameRequest) {
      if (sameRequest.payload?.issueId !== issue.id || sameRequest.requestedByActorId !== input.actorId)
        throw conflict("This retry request belongs to a different task or user.");
      const intent = readTaskRetryIntent(sameRequest.payload);
      if ((input.modelCorrection || intent?.modelCorrection) && (intent?.sourceRunId !== input.observedRunId ||
          input.modelCorrection?.model !== intent?.modelCorrection?.model || input.modelCorrection?.effort !== intent?.modelCorrection?.effort))
        throw conflict("This Retry request already names a different model choice or run.");
      if (intent && intent.withoutSavedFiles !== input.withoutSavedFiles)
        throw conflict("This Retry request already says whether the task goes on without its saved files.");
      const [coalescedRun] = sameRequest.status === "coalesced" && sameRequest.runId
        ? await tx.select({ id: heartbeatRuns.id, status: heartbeatRuns.status }).from(heartbeatRuns)
          .where(and(eq(heartbeatRuns.companyId, issue.companyId), eq(heartbeatRuns.id, sameRequest.runId)))
        : [];
      return { requestId: intent?.canonicalIntentId ?? sameRequest.id, accepted: true, stale: false,
        observedRunId: intent?.sourceRunId ?? null, chatActionId: intent?.chatActionId,
        ...(coalescedRun?.status === "scheduled_retry" ? { scheduledRetryRunId: coalescedRun.id } : {}) };
    }
    const [latest] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, issue.companyId),
      or(eq(heartbeatRuns.issueId, issue.id), eq(heartbeatRuns.nativeIssueId, issue.id),
        sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issue.id}`), taskAttemptCondition()))
      .orderBy(...(input.observedRunId ? [sql`case when ${heartbeatRuns.id}::text = ${input.observedRunId}
        and ${liveExecutionOwnerCondition(issue.companyId, issue.id)} then 0 else 1 end`] : []),
        desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
    // A click on the scheduled run itself coalesces into it. Once Stop's startupCancellation fence commits,
    // promotion refuses the run (run-dispatch postgres adapter), so the click is stale. Same predicate as that guard.
    const startupFence = latest?.resultJson?.startupCancellation;
    const stoppingScheduled = latest?.status === "scheduled_retry" &&
      typeof startupFence === "object" && startupFence !== null && !Array.isArray(startupFence);
    if (["done", "cancelled"].includes(issue.status) || !issue.assigneeAgentId || !latest || stoppingScheduled ||
        latest.agentId !== issue.assigneeAgentId || input.observedRunId !== latest.id) {
      // A stalled run belongs to the agent that stopped. Retry cannot hand its conversation to the new owner.
      if (issue.assigneeAgentId && input.observedRunId && !input.initiatedBy) {
        const [stalled] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
          eq(heartbeatRuns.companyId, issue.companyId), eq(heartbeatRuns.nativeIssueId, issue.id),
          eq(heartbeatRuns.id, input.observedRunId), ne(heartbeatRuns.agentId, issue.assigneeAgentId),
          sql`${heartbeatRuns.resultJson} ? 'stallTurnStop'`));
        if (stalled) throw conflict("This run belongs to another agent. Send a message to the current assignee instead.",
          { code: "stalled_run_owner_changed" });
      }
      return { requestId: null, accepted: false, stale: true, observedRunId: latest?.id ?? null, chatActionId: undefined };
    }
    // A Retry is not a new message from the owner. A hand-back keeps the
    // original deferred input until its owner actually responds to the notice.
    const [waiting] = await tx.select({ note: issueRecoveryActions.nextAction }).from(issueRecoveryActions)
      .innerJoin(agentWakeupRequests, and(eq(agentWakeupRequests.companyId, issue.companyId),
        eq(agentWakeupRequests.agentId, issue.assigneeAgentId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
        isNull(agentWakeupRequests.runId), sql`${agentWakeupRequests.payload}->>'issueId' = ${issue.id}`,
        sql`${agentWakeupRequests.payload}#>>'{_paperclipWakeContext,savedInputFreshContinuation,sourceRunId}' =
          ${issueRecoveryActions.evidence}#>>'{freshContinuation,sourceRunId}'`))
      .where(and(eq(issueRecoveryActions.companyId, issue.companyId), eq(issueRecoveryActions.sourceIssueId, issue.id),
        eq(issueRecoveryActions.status, "resolved"), eq(issueRecoveryActions.outcome, "blocked"),
        sql`${issueRecoveryActions.evidence}->>'continuationInvalidatedReason' = 'saved_session_unverified'`)).limit(1);
    if (waiting) throw conflict(waiting.note, { code: "saved_session_unverified" });
    // An automatic Retry acts on behalf of the user, but isn't a new
    // request from that user. A direct click or comment still is.
    if (input.initiatedBy && input.initiatedBy !== "person_comment" && await refuseCapRetry(db, latest)) {
      return { requestId: null, accepted: false, stale: true, observedRunId: latest.id, chatActionId: undefined };
    }
    const provider = parseObject(parseObject(latest.runnerProfileJson?.nativeExecutionInput).provider);
    const startupModelRefused = issue.conversationAgentId === latest.agentId && latest.nativeIssueId === issue.id &&
      isPiChatStartupModelRejection(latest, typeof provider.kind === "string" ? provider.kind : null,
        await readPiChatTerminalAttempt(tx as unknown as Db, latest));
    let modelCorrection: PiChatModelRetrySelection | undefined;
    if (input.modelCorrection) {
      if (!startupModelRefused || issue.conversationUserId !== input.actorId || input.initiatedBy || input.retryAction ||
          typeof provider.model !== "string" || latest.contextSnapshot?.conversationSessionGeneration !== issue.conversationSessionGeneration ||
          !(await personRetryOwedQuestionIds(db, { companyId: issue.companyId, issueId: issue.id, agentId: latest.agentId,
            sourceRunId: latest.id, userId: input.actorId, unstopped: true }))?.length)
        throw conflict("The selected model can only retry this chat's unanswered message after a model refusal.");
      const [agent] = await tx.select().from(agents)
        .where(and(eq(agents.companyId, issue.companyId), eq(agents.id, latest.agentId)));
      if (agent?.adapterType !== "paperclip_runner" || agent.adapterConfig?.provider !== "pi_rpc")
        throw conflict("This agent no longer uses the provider that refused the model.");
      const resolvedModel = resolvePiChatModelCorrection(agent, issue.assigneeAdapterOverrides, input.modelCorrection);
      if (resolvedModel === provider.model) throw conflict("Choose a different model before retrying this message.");
      // The level the run will use: the chosen one, or the agent's own when the choice leaves it unset.
      await input.validateModelCorrection?.(tx as unknown as Db, agent, normalizePiIssueModelSelection(agent,
        applyPiChatModelCorrection(issue.assigneeAdapterOverrides, input.modelCorrection.model, input.modelCorrection.effort)));
      modelCorrection = piChatModelRetrySelectionSchema.safeParse({
        ...input.modelCorrection, resolvedModel, sessionGeneration: issue.conversationSessionGeneration,
      }).data;
      if (!modelCorrection) throw unprocessable("Choose a valid provider/model before retrying this message.");
    }
    const versionBlock = (await claudeCodeRetryBlocks(db, issue.companyId, [{
      issueId: issue.id,
      run: { ...latest, claudeExecutionPolicy: latest.contextSnapshot?.executionPolicy },
    }])).get(issue.id);
    if (versionBlock) throw conflict(versionBlock, { code: CLAUDE_CODE_VERSION_FAILURE });
    if (input.retryAction === "move_forward" && !["queued", "running"].includes(latest.status) &&
        !(await undeliveredContinuation(tx, { companyId: issue.companyId, issueId: issue.id, agentId: issue.assigneeAgentId })))
      return { requestId: null, accepted: false, stale: false, alreadyMovedOn: true, observedRunId: latest.id, chatActionId: undefined };
    let active = (await tx.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, issue.companyId), eq(agentWakeupRequests.agentId, issue.assigneeAgentId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issue.id}`,
      sql`${agentWakeupRequests.payload}->'taskRetry'->>'schema' = 'paperclip.task-retry.v1'`,
      inArray(agentWakeupRequests.status, ["deferred_issue_execution", "queued", "claimed"]),
    )).orderBy(desc(agentWakeupRequests.requestedAt)).limit(1)).at(0);
    const activeIntent = readTaskRetryIntent(active?.payload);
    if (active && !active.runId && activeIntent && await retireSupersededTaskRetry(db, {
      companyId: issue.companyId, issueId: issue.id, requestId: active.id, sourceRunId: activeIntent.sourceRunId,
    })) active = undefined;
    if (active && !active.runId && issue.conversationAgentId && active.requestedByActorId !== issue.conversationUserId) {
      // A former owner's unadmitted receipt cannot own the new owner's Retry.
      await tx.update(agentWakeupRequests).set({ status: "failed", finishedAt: new Date(), updatedAt: new Date() })
        .where(eq(agentWakeupRequests.id, active.id));
      active = undefined;
    }
    // An accepted result that only failed to finalize is applied again, never
    // replaced by a new provider run. The receipt coalesces into that run.
    const finalizeId = randomUUID();
    const savedResult = latest.runtimeMode === "native" && latest.status === "succeeded"
      ? await rearmExhaustedNativeFinalization(db, { companyId: issue.companyId, issueId: issue.id, runId: latest.id,
        generationId: active?.id ?? finalizeId, actorId: input.actorId })
      : { kind: "not_eligible" as const };
    if (savedResult.kind !== "not_eligible") {
      // A later click joins the saved-result Retry already under way (or applied).
      const canonicalId = (savedResult.kind === "joined" ? savedResult.generationId : null) ?? active?.id ?? null;
      const finalizeIntent: TaskRetryIntent = { schema: "paperclip.task-retry.v1", generationId: canonicalId ?? finalizeId,
        sourceRunId: latest.id, actorId: input.actorId,
        actorSource: taskRetryIntentSchema.shape.actorSource.parse(input.actorSource ?? "session"), strategy: "finalize_result",
        ...(canonicalId ? { canonicalIntentId: canonicalId } : {}) };
      const settled = { status: "coalesced", runId: latest.id, finishedAt: new Date(), updatedAt: new Date() } as const;
      // An unadmitted Retry for this run would start a provider turn; it joins the re-finalization instead.
      if (active && !active.runId) await tx.update(agentWakeupRequests).set({ ...settled,
        payload: sql`jsonb_set(${agentWakeupRequests.payload}, '{taskRetry,strategy}', '"finalize_result"'::jsonb)` })
        .where(eq(agentWakeupRequests.id, active.id));
      await tx.insert(agentWakeupRequests).values({ id: finalizeId, companyId: issue.companyId, agentId: issue.assigneeAgentId,
        source: "on_demand", triggerDetail: "manual", reason: "task_retry", idempotencyKey: key,
        requestedByActorType: "user", requestedByActorId: input.actorId, ...settled,
        payload: { issueId: issue.id, taskRetry: finalizeIntent } });
      await persistActivity(db, { companyId: issue.companyId, ...automaticRetryActor(input),
        action: "issue.retry_requested", entityType: "issue", entityId: issue.id, runId: latest.id,
        details: { requestId: canonicalId ?? finalizeId, sourceRunId: latest.id, attachedToExistingWork: Boolean(canonicalId),
          strategy: "finalize_result",
          ...(input.initiatedBy ? { initiatedBy: input.initiatedBy, onBehalfOfUserId: input.actorId } : {}) } });
      const finalizing = savedResult.kind === "rearmed" || savedResult.finalizing;
      return { requestId: canonicalId ?? finalizeId, accepted: true, stale: false, observedRunId: latest.id,
        chatActionId: undefined, ...(finalizing ? { finalizeRunId: latest.id } : {}) };
    }
    // An unreserved cap can still stand down without doing any work. It
    // cannot stand in for an accepted Retry, even if it has been claimed.
    const withdraw = !active && beforeCapTurn(latest) && latest.issueId === issue.id &&
      ["queued", "running", "scheduled_retry"].includes(latest.status);
    if (withdraw) {
      const held = await withdrawCapForRetry(db, latest);
      if (!held) return { requestId: null, accepted: false, stale: true, observedRunId: latest.id, chatActionId: undefined };
      Object.assign(latest, held);
    }
    const busy = !withdraw && ["queued", "running", "scheduled_retry"].includes(latest.status);
    if (!busy) {
      await preserveTaskRemoteWorkspaceWriter(db, issue.companyId, issue.id);
      // Historical deadline failures can predate their preservation record.
      // Register the exact prepared source; this proves neither a stopped
      // executor nor permission to replay its work.
      try { await preserveNativeFailedWorkspace(db, latest); }
      catch (error) { if (!(error instanceof NativeWorkspaceFinalizationBusyError)) throw error; }
    }
    const retrySources = !busy ? await taskRetryRunAncestry({ db, companyId: issue.companyId,
      issueId: issue.id, agentId: issue.assigneeAgentId, sourceRunId: latest.id }) : null;
    const records = await tx.select().from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, issue.companyId), eq(issueRecoveryActions.sourceIssueId, issue.id),
      inArray(sql`${issueRecoveryActions.evidence}->>'runId'`, retrySources ?? [latest.id]))).for("update");
    // One physical recovery owner per source run: the newest hold, the one
    // preserved-result finalization reads. Sibling holds of the same run never
    // get a second generation, so one Retry does one physical save (R53).
    const recoveryOwner = new Map<string, string>();
    for (const action of [...records].sort((a, b) => b.createdAt.getTime() - a.createdAt.getTime() || b.id.localeCompare(a.id))) {
      const runId = String(action.evidence.runId);
      if (!recoveryOwner.has(runId) && (hasRequiredWorkspaceRecovery(action.evidence) || readSystemRecovery(action.evidence)))
        recoveryOwner.set(runId, action.id);
    }
    for (let index = 0; !busy && index < records.length; index++) {
      const action = records[index];
      if (!hasRequiredWorkspaceRecovery(action.evidence) || readSystemRecovery(action.evidence)) continue;
      if (recoveryOwner.get(String(action.evidence.runId)) !== action.id) continue;
      await adoptSystemRecovery(db, { companyId: issue.companyId, issueId: issue.id,
        runId: String(action.evidence.runId), actionId: action.id });
      [records[index]] = await tx.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, action.id));
    }
    // An unadmitted request can outlive its exhausted repair. A new deliberate
    // click replaces that generation; a replay of the same key returned above.
    if (active && !busy && !active.runId && records.some(action => {
      const recovery = readSystemRecovery(action.evidence);
      return recovery?.state === "exhausted" && recovery.sourceRunId === action.evidence.runId;
    })) {
      await tx.update(agentWakeupRequests).set({ status: "failed", finishedAt: new Date(), updatedAt: new Date() })
        .where(eq(agentWakeupRequests.id, active.id));
      active = undefined;
    }
    // Dispatch declined this unadmitted intent for a reason bound to the intent
    // itself (its requester's access or saved source), so it can never start.
    // A new deliberate click (new key) replaces it with a fresh attempt under the
    // clicker's current authority instead of joining it. Waits on shared state
    // (cleanup, recovery, an active run) keep coalescing: that intent starts by
    // itself once the gate clears. An automatic hook never replaces a user's click.
    let replacedRequestId: string | undefined;
    if (active && !busy && !active.runId && active.status === "deferred_issue_execution" &&
        !input.initiatedBy && activeIntent && !activeIntent.chatActionId &&
        !activeIntent.queuedChatRequestId && isDeclinedTaskRetry(active.payload)) {
      await tx.update(agentWakeupRequests).set({ status: "skipped", error: "task_retry_replaced",
        finishedAt: new Date(), updatedAt: new Date() }).where(and(eq(agentWakeupRequests.id, active.id),
        eq(agentWakeupRequests.status, "deferred_issue_execution"), sql`${agentWakeupRequests.runId} is null`));
      replacedRequestId = active.id;
      active = undefined;
    }
    if (active && modelCorrection && (activeIntent?.modelCorrection?.resolvedModel !== modelCorrection.resolvedModel ||
        activeIntent.modelCorrection.effort !== modelCorrection.effort))
      throw conflict("A Retry is already waiting for this message with another model selection.");
    const id = randomUUID();
    const intent: TaskRetryIntent = { schema: "paperclip.task-retry.v1", generationId: active?.id ?? id,
      sourceRunId: latest.id, actorId: input.actorId,
      actorSource: taskRetryIntentSchema.shape.actorSource.parse(input.actorSource ?? "session"), strategy: "evaluate",
      ...(active && activeIntent?.chatActionId ? { chatActionId: activeIntent.chatActionId } : {}),
      ...(active && activeIntent?.queuedChatRequestId ? { queuedChatRequestId: activeIntent.queuedChatRequestId } : {}),
      ...(active ? { canonicalIntentId: active.id } : {}),
      ...(modelCorrection ? { modelCorrection } : {}),
      ...(input.withoutSavedFiles ? { withoutSavedFiles: true } : {}),
      ...(input.initiatedBy === "restart_recovery" && !input.restartCommentIds?.length && !await restartHasSavedInput(db, issue.companyId, issue.id, key)
        ? { restartWithoutSavedInput: true } : {}),
      ...(input.initiatedBy ? { initiatedBy: input.initiatedBy } : {}) };
    if (intent.initiatedBy === "restart_recovery" && input.restartCommentIds?.length) {
      intent.wakeCommentIds = input.restartCommentIds;
    }
    // Preserve external chat authority through its existing admission owner.
    // Generic board Retry must never manufacture a chat-inbound request.
    const [chat] = await tx.select({ id: chatConversations.id }).from(chatConversations)
      .innerJoin(chatEndpoints, eq(chatEndpoints.id, chatConversations.endpointId)).where(and(
        eq(chatConversations.companyId, issue.companyId), eq(chatConversations.issueId, issue.id),
        eq(chatEndpoints.externalExecutionPolicy, "restricted"))).limit(1);
    if (chat && modelCorrection) throw conflict("Model Retry is only available in Agent Chat.");
    const boardMessageOrigin = chat && !active && !busy
      ? await readTaskRetryBoardMessageOrigin(db, { companyId: issue.companyId,
        issueId: issue.id, agentId: issue.assigneeAgentId, sourceRunId: latest.id, actorId: input.actorId }) : null;
    if (boardMessageOrigin) intent.boardMessageOrigin = boardMessageOrigin;
    if (!active && !busy && !boardMessageOrigin && (await isStoppedAcceptedConfirmationRun(db, latest))) {
      const strandedCard = await readStrandedAcceptedConfirmationForRun(db, {
        companyId: issue.companyId,
        issueId: issue.id,
        run: latest,
      });
      if (strandedCard && strandedCard.resolvedByUserId) {
        intent.acceptedConfirmationOrigin = {
          interactionId: strandedCard.id,
          interactionKind: strandedCard.kind as (typeof ACCEPTED_CONFIRMATION_KINDS)[number],
          interactionStatus: "accepted",
          resolvedByUserId: strandedCard.resolvedByUserId,
        };
      }
    }
    // Fork: a review that the system stopped for a newer version is history too. Its Retry is for the newest saved request.
    if (chat && !active && (latest.status === "succeeded" || isSupersededReviewStop(latest))) {
      const [savedInput] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, issue.companyId), eq(agentWakeupRequests.agentId, issue.assigneeAgentId),
        eq(agentWakeupRequests.status, "deferred_issue_execution"), sql`${agentWakeupRequests.runId} is null`,
        sql`${agentWakeupRequests.payload}->>'issueId' = ${issue.id}`, deferredChatInputPredicate(db),
      )).orderBy(desc(agentWakeupRequests.requestedAt), desc(agentWakeupRequests.id)).limit(1).for("update");
      // A completed turn stays history. Only independently admitted input can
      // continue, with its original identity and current inbound authorization.
      if (savedInput) {
        intent.queuedChatRequestId = savedInput.id;
        await notifyDeferredExecutionWork(tx, { companyId: issue.companyId, requestId: id });
      }
    }
    const savedBoardTurn = Boolean(chat && !active && !busy && !boardMessageOrigin && !intent.queuedChatRequestId &&
      (latest.contextSnapshot?.source === "issue.comment.reopen" || latest.contextSnapshot?.boardMessageRetry === true) &&
      latest.responsibleUserId === input.actorId);
    const hasUnadmittedChatInput = () => taskHasUnadmittedChatInput(db, { companyId: issue.companyId, issueId: issue.id,
      agentId: issue.assigneeAgentId!, failedRunId: latest.id });
    if (savedBoardTurn && (input.initiatedBy || await hasUnadmittedChatInput())) {
      throw conflict("This saved message can't be repeated exactly as it was sent. Retry continues the task from its saved work instead.",
        { code: "chat_failed_run_retry_not_authorized", reason: "saved_board_message_not_replayable" });
    }
    await tx.insert(agentWakeupRequests).values({ id, companyId: issue.companyId, agentId: issue.assigneeAgentId,
      source: "on_demand", triggerDetail: "manual", reason: "task_retry", idempotencyKey: key,
      requestedByActorType: "user", requestedByActorId: input.actorId,
      status: active || busy ? "coalesced" : "deferred_issue_execution",
      runId: active?.runId ?? (busy ? latest.id : null),
      payload: { issueId: issue.id, taskRetry: intent }, finishedAt: active || busy ? new Date() : null });
    if (busy && !input.initiatedBy && (!active?.runId || active.runId === latest.id) && latest.agentId === issue.assigneeAgentId &&
        latest.retryOfRunId && key !== `task-retry:budget-resume:${latest.id}`) {
      const [open] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
        eq(heartbeatRuns.companyId, issue.companyId), eq(heartbeatRuns.id, latest.id),
        inArray(heartbeatRuns.status, ["queued", "scheduled_retry", "running"]),
        sql`${heartbeatRuns.contextSnapshot}->'firstTurnQueuedInput' is null and ${heartbeatRuns.resultJson}->'firstTurnDispatchCommitted' is null
          and ${heartbeatRuns.usageJson}#>>'{budgetDispatch,handedOffAt}' is null`)).for("update");
      if (open) await answerCustody.reserve(tx, { companyId: issue.companyId, issueId: issue.id,
        agentId: latest.agentId, runId: latest.id }, input.actorId, id);
    }
    if (chat && !boardMessageOrigin && !intent.queuedChatRequestId && !active && !busy && !savedBoardTurn) {
      if (!input.prepareChatRetry && input.initiatedBy) throw conflict("Retry is unavailable for this connected conversation.");
      const prepareChatRetry = input.prepareChatRetry ?? (() => { throw conflict("Retry is unavailable for this connected conversation.",
        { code: "chat_failed_run_retry_not_authorized" }); });
      const scope = { companyId: issue.companyId, issueId: issue.id, agentId: issue.assigneeAgentId,
        failedRunId: latest.id, initiatedByUserId: input.actorId, retryIntentId: id };
      const prepared = await tx.transaction(savepoint => prepareChatRetry(savepoint as unknown as Db, scope))
        .catch(async error => {
          if (input.initiatedBy || !isExactChatReplayRefusal(error)) throw error;
          if (await hasUnadmittedChatInput()) throw error;
          return null;
        });
      if (prepared) {
        intent.chatActionId = prepared.actionId;
        await tx.update(agentWakeupRequests).set({ payload: { issueId: issue.id, taskRetry: intent } })
          .where(eq(agentWakeupRequests.id, id));
      }
    }
    if (!busy && records.length) {
      // A new Retry is new person intent: an earlier fallback decision that the
      // task waits for a Retry is due again at once (R53).
      await tx.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence} - 'freshContinuationCheck'` })
        .where(and(eq(issueRecoveryActions.companyId, issue.companyId), inArray(issueRecoveryActions.id, records.map(action => action.id)),
          sql`${issueRecoveryActions.evidence}#>>'{freshContinuationCheck,kind}' = 'person_owned'`));
    }
    if (!busy) {
      // One new generation per source run: sibling holds of the same run (the
      // export hold and its restore hold) would each repeat the same physical save.
      const renewedSources = new Set<string>();
      for (const action of records) {
        const previous = readSystemRecovery(action.evidence);
        if (!previous || previous.sourceRunId !== action.evidence.runId) continue;
        // The look at the saved files left this hold to the interrupted start, which goes on in the old folder by itself. A new
        // generation would send the task into an empty one.
        const leftToInterruption = previous.state === "exhausted"
          && (action.evidence.retainedSourceFallbackCheck as { reason?: unknown } | undefined)?.reason === "interruption_owns_retired_attach";
        const bindsOnly = leftToInterruption || previous.state === "complete" || previous.state === "running" || savedFilesUnrecoverable(previous)
          || (previous.state === "exhausted" && previous.failure?.retryClass === "use_alternative_strategy" && !previous.freshAttemptRunId);
        if (!bindsOnly && (recoveryOwner.get(String(action.evidence.runId)) !== action.id || renewedSources.has(previous.sourceRunId))) continue;
        // A completed preservation still owns its snapshot evidence. Bind the
        // new intent so sibling holds can select that same continuation, without
        // repeating recovery or renewing its attempt budget.
        if (leftToInterruption || previous.state === "complete" || previous.state === "running" || savedFilesUnrecoverable(previous) || (previous.state === "exhausted"
            && previous.failure?.retryClass === "use_alternative_strategy" && !previous.freshAttemptRunId)) {
          await updateSystemRecovery(db, { companyId: issue.companyId, issueId: issue.id, runId: previous.sourceRunId,
            actionId: action.id }, previous, { ...previous, intentId: active?.id ?? id });
          continue;
        }
        // Active repair keeps its attempt and cooldown. An exhausted generation
        // gets a new budget only because this click is a new durable intent.
        const next = previous.state === "exhausted"
          ? { ...createSystemRecovery(previous.sourceRunId, id), revision: previous.revision + 1,
            preservationOperationIds: previous.preservationOperationIds,
            providerCooldownAt: previous.providerCooldownAt, nextAttemptAt: previous.providerCooldownAt }
          : { ...previous, revision: previous.revision + 1, intentId: active?.id ?? id,
            // Retry may advance our backoff, never a provider's cooldown and
            // never an operation whose physical owner is still running.
            nextAttemptAt: Math.max(Date.now(), previous.providerCooldownAt ?? 0) };
        if (previous.state === "exhausted") renewedSources.add(previous.sourceRunId);
        if (next.generationId !== previous.generationId) await persistActivity(db, {
          companyId: issue.companyId, actorType: "system", actorId: "task-retry", entityType: "issue", entityId: issue.id,
          action: "issue.recovery_generation_replaced", runId: latest.id,
          details: { recoveryActionId: action.id, previousGeneration: previous, nextGenerationId: next.generationId },
        });
        await updateSystemRecovery(db, { companyId: issue.companyId, issueId: issue.id, runId: previous.sourceRunId,
          actionId: action.id }, previous, next);
      }
    }
    await persistActivity(db, { companyId: issue.companyId, ...automaticRetryActor(input),
      action: "issue.retry_requested", entityType: "issue", entityId: issue.id, runId: latest.id,
      details: { requestId: active?.id ?? id, sourceRunId: latest.id, attachedToExistingWork: Boolean(active || busy),
        ...(replacedRequestId ? { replacedRequestId } : {}),
        ...(modelCorrection ? { modelCorrection: { model: modelCorrection.resolvedModel, effort: modelCorrection.effort } } : {}),
        ...(input.initiatedBy ? { initiatedBy: input.initiatedBy, onBehalfOfUserId: input.actorId } : {}) } });
    return { requestId: active?.id ?? id, accepted: true, stale: false, observedRunId: latest.id,
      chatActionId: intent.chatActionId,
      ...(!active && latest.status === "scheduled_retry" ? { scheduledRetryRunId: latest.id } : {}) };
  }, { companyId: input.companyId });
}

async function taskHasUnadmittedChatInput(db: Db, input: { companyId: string; issueId: string; agentId: string; failedRunId: string }) {
  const [held] = await db.select({ id: issues.id }).from(issues).where(and(eq(issues.id, input.issueId),
    eq(issues.companyId, input.companyId), unadmittedChatWakeupCondition(issues.id, issues.companyId))).limit(1);
  return Boolean(held) || Boolean((await selectTaskRetryInput(db, input))?.sourceActionIds.length);
}

async function continueRefusedTaskChatRetry(db: Db, wake: typeof agentWakeupRequests.$inferSelect,
  intent: TaskRetryIntent, chat: typeof chatActions.$inferSelect) {
  if (intent.canonicalIntentId || intent.queuedChatRequestId || intent.generationId !== wake.id ||
      wake.requestedByActorType !== "user" || wake.requestedByActorId !== intent.actorId ||
      !wake.idempotencyKey?.startsWith("task-retry:") || chat.status !== "failed" ||
      chat.payload.taskRetryIntentId !== wake.id) return false;
  const issueId = String(wake.payload?.issueId);
  return db.transaction(async tx => {
    const [issue] = await tx.select().from(issues).where(and(eq(issues.id, issueId),
      eq(issues.companyId, wake.companyId))).for("update");
    if (!issue || issue.assigneeAgentId !== wake.agentId || ["done", "cancelled"].includes(issue.status)) return false;
    const [latest] = await tx.select({ id: heartbeatRuns.id, finishedAt: heartbeatRuns.finishedAt, status: heartbeatRuns.status,
      startedAt: heartbeatRuns.startedAt, errorCode: heartbeatRuns.errorCode, resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, wake.companyId), or(eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.nativeIssueId, issueId),
        sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`), taskAttemptCondition()))
      .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
    if (latest?.id !== intent.sourceRunId || !latest.finishedAt) return false;
    if (intent.initiatedBy) {
      const [joined] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, wake.companyId), eq(agentWakeupRequests.agentId, wake.agentId),
        eq(agentWakeupRequests.reason, "task_retry"), eq(agentWakeupRequests.status, "coalesced"),
        isNull(agentWakeupRequests.runId), eq(agentWakeupRequests.requestedByActorType, "user"),
        eq(agentWakeupRequests.requestedByActorId, intent.actorId),
        sql`${agentWakeupRequests.payload}#>>'{taskRetry,canonicalIntentId}' = ${wake.id}`,
        sql`${agentWakeupRequests.payload}#>'{taskRetry,initiatedBy}' is null`)).limit(1);
      if (!joined) return false;
    }
    const heldBy = latest.status === "cancelled" && !latest.startedAt && latest.errorCode === "execution_reconciliation_required"
      ? z.string().uuid().safeParse((latest.resultJson?.executionWait as Record<string, unknown> | undefined)?.recoveryActionId) : null;
    const [blockingAction] = heldBy?.success ? await tx.select({ evidence: issueRecoveryActions.evidence })
      .from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, wake.companyId),
        eq(issueRecoveryActions.sourceIssueId, issueId), eq(issueRecoveryActions.id, heldBy.data))) : [];
    const recoveredRunIds = [intent.sourceRunId, ...(typeof blockingAction?.evidence.runId === "string"
      ? [blockingAction.evidence.runId] : [])];
    const recoveries = await tx.select({ evidence: issueRecoveryActions.evidence }).from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, wake.companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
      inArray(sql<string>`${issueRecoveryActions.evidence}->>'runId'`, recoveredRunIds)));
    if (!recoveries.some(({ evidence }) => {
      const workspace = readWorkspaceRecovery(evidence);
      return readSystemRecovery(evidence)?.state === "complete" && workspace?.status === "recovered" &&
        workspace.runId === evidence.runId && recoveredRunIds.includes(workspace.runId);
    })) return false;
    if (!await taskRetryMutationAllowed(tx as unknown as Db, { companyId: wake.companyId, issueId,
      actorId: intent.actorId, actorSource: intent.actorSource })) return false;
    const [chatReceipt] = await tx.select({ status: agentWakeupRequests.status, runId: agentWakeupRequests.runId })
      .from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, wake.companyId), eq(agentWakeupRequests.id, chat.id)));
    if (chatReceipt && (chatReceipt.runId || !["failed", "skipped", "cancelled"].includes(chatReceipt.status))) return false;
    const [unadmitted] = await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.id, issueId),
      eq(issues.companyId, wake.companyId), unadmittedChatWakeupCondition(issues.id, issues.companyId))).limit(1);
    if (unadmitted) return false;
    const savedInputIds = (await selectTaskRetryInput(tx, { companyId: wake.companyId, issueId, agentId: wake.agentId,
      failedRunId: intent.sourceRunId }))?.sourceActionIds ?? [];
    const stopBoundary = userStopBoundaryAt(latest);
    const savedInputs = savedInputIds.length ? await tx.select({ id: chatActions.id, authorizedAt: issueComments.createdAt })
      .from(chatActions).innerJoin(issueComments, and(eq(issueComments.companyId, chatActions.companyId),
        eq(issueComments.issueId, issueId), sql`${issueComments.id}::text = ${chatActions.payload}->>'commentId'`))
      .where(and(eq(chatActions.companyId, wake.companyId), inArray(chatActions.id, savedInputIds))) : [];
    if (!stopBoundary || savedInputs.length !== savedInputIds.length ||
        savedInputs.some(input => input.authorizedAt > stopBoundary)) return false;
    const { chatActionId: _replaced, initiatedBy: _automatic, ...continuation } = intent;
    await notifyDeferredExecutionWork(tx, { companyId: wake.companyId, requestId: wake.id });
    const [converted] = await tx.update(agentWakeupRequests).set({ updatedAt: new Date(),
      payload: { ...wake.payload, taskRetry: continuation, refusedChatRetry: { chatActionId: chat.id,
        code: typeof chat.result?.code === "string" ? chat.result.code : null } } })
      .where(and(eq(agentWakeupRequests.id, wake.id), eq(agentWakeupRequests.companyId, wake.companyId),
        eq(agentWakeupRequests.status, "deferred_issue_execution"), sql`${agentWakeupRequests.runId} is null`,
        sql`${agentWakeupRequests.payload}#>>'{taskRetry,chatActionId}' = ${chat.id}`))
      .returning({ id: agentWakeupRequests.id });
    if (!converted) return false;
    if (savedInputIds.length) await tx.update(agentWakeupRequests).set({ status: "coalesced", finishedAt: new Date(),
      updatedAt: new Date(), payload: sql`coalesce(${agentWakeupRequests.payload}, '{}'::jsonb) || ${JSON.stringify({
        coalescedIntoWakeupRequestId: wake.id })}::jsonb` }).where(and(eq(agentWakeupRequests.companyId, wake.companyId),
      inArray(agentWakeupRequests.id, savedInputIds), eq(agentWakeupRequests.status, "deferred_issue_execution"),
      isNull(agentWakeupRequests.runId)));
    await persistActivity(tx as unknown as Db, { companyId: wake.companyId, actorType: "system", actorId: "task-retry",
      action: "issue.retry_continued_from_saved_work", entityType: "issue", entityId: issueId, runId: intent.sourceRunId,
      details: { requestId: wake.id, sourceRunId: intent.sourceRunId, refusedChatActionId: chat.id,
        ...(savedInputIds.length ? { heldInputRequestIds: savedInputIds } : {}) } });
    return true;
  });
}

export async function settleRefusedTaskChatRetry(db: Db, chat: typeof chatActions.$inferSelect) {
  const intentId = chat.payload.taskRetryIntentId;
  if (typeof intentId !== "string") return;
  const unadmitted = and(eq(agentWakeupRequests.companyId, chat.companyId), eq(agentWakeupRequests.id, intentId),
    eq(agentWakeupRequests.reason, "task_retry"), isNull(agentWakeupRequests.runId),
    inArray(agentWakeupRequests.status, ["deferred_issue_execution", "queued", "claimed"]),
    sql`${agentWakeupRequests.payload}#>>'{taskRetry,chatActionId}' = ${chat.id}`);
  const [wake] = await db.select().from(agentWakeupRequests).where(unadmitted);
  const intent = readTaskRetryIntent(wake?.payload);
  if (!wake || intent && await continueRefusedTaskChatRetry(db, wake, intent, chat)) return;
  await db.update(agentWakeupRequests).set({ status: "failed", finishedAt: new Date(), updatedAt: new Date() }).where(unadmitted);
}

/** Chat owns admission and authorization. The task receipt follows that
 * durable outcome; it never launches a parallel generic board execution. */
export async function reconcileTaskChatRetryReceipts(db: Db, scope: { companyId?: string; requestId?: string; settleOnly?: boolean } = {}) {
  const pending = await db.select().from(agentWakeupRequests).where(and(
    scope.companyId ? eq(agentWakeupRequests.companyId, scope.companyId) : undefined,
    scope.requestId ? eq(agentWakeupRequests.id, scope.requestId) : undefined,
    eq(agentWakeupRequests.reason, "task_retry"),
    sql`${agentWakeupRequests.status} = 'deferred_issue_execution'`,
    or(sql`${agentWakeupRequests.payload}#>>'{taskRetry,chatActionId}' is not null`,
      sql`${agentWakeupRequests.payload}#>>'{taskRetry,queuedChatRequestId}' is not null`),
  )).orderBy(agentWakeupRequests.updatedAt).limit(50);
  for (const wake of pending) {
    const intent = readTaskRetryIntent(wake.payload);
    if (!intent || (!intent.chatActionId && !intent.queuedChatRequestId)) continue;
    const actionId = intent.queuedChatRequestId ?? intent.chatActionId!;
    const [chat] = await db.select().from(chatActions).where(and(eq(chatActions.companyId, wake.companyId),
      eq(chatActions.id, actionId), eq(chatActions.kind, intent.queuedChatRequestId ? "inbound_wakeup" : "failed_run_retry"),
      sql`${chatActions.payload}->>'issueId' = ${String(wake.payload?.issueId)}`));
    let [receipt] = chat ? await db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, wake.companyId), eq(agentWakeupRequests.id, chat.id),
      eq(agentWakeupRequests.agentId, wake.agentId))) : [];
    let inputDenied = false;
    if (intent.queuedChatRequestId && !scope.settleOnly && !receipt?.runId) {
      const issueId = String(wake.payload?.issueId);
      const admission = await db.transaction(async tx => {
        if (intent.generationId !== wake.id || intent.canonicalIntentId ||
            wake.requestedByActorType !== "user" || wake.requestedByActorId !== intent.actorId ||
            !wake.idempotencyKey?.startsWith("task-retry:")) return "denied";
        const [issue] = await tx.select().from(issues).where(and(eq(issues.id, issueId),
          eq(issues.companyId, wake.companyId))).for("update");
        if (!issue || issue.assigneeAgentId !== wake.agentId || ["done", "cancelled"].includes(issue.status)) return "denied";
        if (await retireSupersededTaskRetry(tx as unknown as Db, { companyId: wake.companyId, issueId,
          requestId: wake.id, sourceRunId: intent.sourceRunId })) return "denied";
        if (!await taskRetryMutationAllowed(tx as unknown as Db, { companyId: wake.companyId, issueId,
          actorId: intent.actorId, actorSource: intent.actorSource })) return "denied";
        if (issue.conversationAgentId && issue.conversationUserId !== intent.actorId) return "denied";
        if (adapterExecutionControls.has(intent.sourceRunId) ||
            await hasPendingRunCleanup(tx as unknown as Db, wake.companyId, intent.sourceRunId)) return "waiting";
        return "ready";
      });
      inputDenied = admission === "denied" || !chat || !receipt;
      if (!inputDenied && admission === "ready" && receipt?.status === "deferred_issue_execution") {
        try {
          await resumeDeferredChatWake(db, { companyId: wake.companyId, agentId: wake.agentId, issueId, requestId: actionId });
        } catch (error) {
          if (!(error instanceof PersistedExecutionWaitRefusal)) {
            if (!(error instanceof HttpError) || ![403, 404, 409].includes(error.status)) throw error;
            inputDenied = true;
          }
        }
        [receipt] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, wake.companyId),
          eq(agentWakeupRequests.id, actionId), eq(agentWakeupRequests.agentId, wake.agentId)));
      }
      inputDenied ||= Boolean(receipt && ["failed", "skipped", "cancelled"].includes(receipt.status));
    }
    // A deferred chat receipt is admitted input, not a completed dispatch.
    // Re-stage that exact action through chat's owner; it rechecks authority
    // and normal queue policy before updating the existing receipt.
    if (!intent.queuedChatRequestId && !scope.settleOnly && chat?.status === "processed" && chat.payload.taskRetryIntentId === wake.id &&
        chat.payload.failedRunId === intent.sourceRunId && receipt?.status === "deferred_issue_execution" &&
        !receipt.runId && receipt.payload?.taskRetryRequestId === wake.id) {
      await db.transaction(async tx => {
        await notifyChatActionWork(tx, "failed_run_retry");
        await tx.update(chatActions).set({ status: "issued", updatedAt: new Date() })
          .where(and(eq(chatActions.id, chat.id), eq(chatActions.companyId, wake.companyId),
            eq(chatActions.status, "processed"), eq(chatActions.updatedAt, chat.updatedAt)));
      });
    }
    if (!intent.queuedChatRequestId && chat && !receipt?.runId && await continueRefusedTaskChatRetry(db, wake, intent, chat)) continue;
    const failed = inputDenied || (chat && ["failed", "cancelled"].includes(chat.status));
    const write = (writer: Pick<Db, "update">) => writer.update(agentWakeupRequests).set({
      ...(receipt?.runId ? { status: "coalesced", runId: receipt.runId, finishedAt: new Date() }
        : failed ? { status: "failed", finishedAt: new Date() } : {}),
      updatedAt: new Date(),
    }).where(and(eq(agentWakeupRequests.id, wake.id), eq(agentWakeupRequests.status, "deferred_issue_execution"),
      intent.queuedChatRequestId
        ? sql`${agentWakeupRequests.payload}#>>'{taskRetry,queuedChatRequestId}' = ${intent.queuedChatRequestId}`
        : sql`${agentWakeupRequests.payload}#>>'{taskRetry,chatActionId}' = ${intent.chatActionId!}`));
    if (receipt?.runId || failed) await db.transaction(async tx => {
      await notifyStrandedAgentStatus(tx, { companyId: wake.companyId, agentId: wake.agentId });
      await notifyExternalConversationSettlement(tx, { companyId: wake.companyId,
        issueId: typeof wake.payload?.issueId === "string" ? wake.payload.issueId : undefined });
      await write(tx);
    });
    else await write(db);
  }
}
