import { and, eq, inArray, sql } from "drizzle-orm";
import { agentTaskSessions, agentWakeupRequests, chatConversations, heartbeatRunEvents, heartbeatRuns, issueComments, issues, issueThreadInteractions,
  nativeHarnessBackups, runIdentityContexts, statusDecisionEffects, statusDecisions, type Db } from "@paperclipai/db";
import { boundRunIssueIdSql } from "../run-task-binding.js";
import { currentRunFailureText } from "./native-exact-resume-failure.js";
import { isFailedTurnContinuationRun } from "./native-failed-turn-continuation.js";
import { isPiChatStartupModelRejection, readPiChatTerminalAttempt } from "./pi-chat-model-retry.js";

/** A stopped run that says its own session can never be loaded again. */
const SESSION_CANNOT_CONTINUE_CODES = new Set(["native_provider_state_incompatible", "native_provider_side_effect_pending",
  "native_session_cleanup_quarantined"]);
const RETAINED_BINDING_MISSING = "native_controller_recovery_missing_evidence:retained_sandbox_binding";
const record = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
/** Run failure codes that record a lost Runner process, not a provider or session error. */
const RUNNER_PROCESS_LOST_CODES = new Set(["native_runner_process_exited", "process_lost"]);
/** The Pi driver's own failed turn when its Pi process died on a signal (paperclip-pi-driver pi-rpc-driver.ts). An
 * exit code is not process loss: Pi can exit on its own for a session or provider error. */
const PI_KILLED_ON_SIGNAL = "^Pi exited unexpectedly \\(SIG[A-Z0-9]+\\)$";

function keptSessionOnRetry(context: Record<string, unknown> | null) {
  return typeof context?.taskRetryRequestId === "string" && context.forceFreshSession !== true;
}

/** A failed-turn continuation gets a new context, not its parent's Retry marker, and a continuation promoted from a
 * deferred wake has no retryOfRunId. Its parent is the run of the applied status decision whose delivered retry effect
 * created this continuation's wake intent. Only allow the exception when this continuation lost its process, its own
 * backup is current, and that same-session parent did not already keep the session on a person's Retry. */
async function canResumeLostContinuation(tx: Db, run: typeof heartbeatRuns.$inferSelect, issueId: string): Promise<boolean> {
  const intentId = record(run.contextSnapshot).nativeStatusWakeIntentId;
  if (typeof intentId !== "string" || !run.nativeSessionId) return false;
  const [lost] = RUNNER_PROCESS_LOST_CODES.has(run.errorCode ?? "") ? [{ id: run.id }]
    : await tx.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.id),
      eq(heartbeatRunEvents.eventType, "turn.failed"),
      sql`${heartbeatRunEvents.payload}#>>'{prpEvent,sourceKind}' = 'runner'`,
      sql`${heartbeatRunEvents.payload}#>>'{prpEvent,runId}' = ${run.id}::text`,
      sql`${heartbeatRunEvents.payload}#>>'{prpEvent,payload,error,message}' ~ ${PI_KILLED_ON_SIGNAL}`)).limit(1);
  if (!lost) return false;
  const [parent] = await tx.select({ context: heartbeatRuns.contextSnapshot }).from(agentWakeupRequests)
    .innerJoin(statusDecisionEffects, and(eq(statusDecisionEffects.companyId, agentWakeupRequests.companyId),
      eq(statusDecisionEffects.issueId, issueId), eq(statusDecisionEffects.effectKind, "schedule_retry"),
      eq(statusDecisionEffects.targetType, "agent_wakeup_request"), sql`${statusDecisionEffects.targetId} = ${agentWakeupRequests.id}::text`,
      eq(statusDecisionEffects.deliveryState, "delivered")))
    .innerJoin(statusDecisions, and(eq(statusDecisions.companyId, statusDecisionEffects.companyId),
      eq(statusDecisions.issueId, statusDecisionEffects.issueId), eq(statusDecisions.id, statusDecisionEffects.decisionId),
      sql`${statusDecisions.id}::text = ${agentWakeupRequests.payload}->>'nativeDecisionId'`,
      eq(statusDecisions.applicationState, "applied"), sql`${statusDecisions.appliedAt} is not null`))
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, statusDecisions.companyId), eq(heartbeatRuns.id, statusDecisions.runId),
      eq(heartbeatRuns.agentId, run.agentId), eq(heartbeatRuns.nativeIssueId, issueId),
      eq(heartbeatRuns.nativeSessionId, run.nativeSessionId)))
    .innerJoin(nativeHarnessBackups, and(eq(nativeHarnessBackups.companyId, run.companyId),
      eq(nativeHarnessBackups.issueId, issueId), eq(nativeHarnessBackups.runId, run.id),
      eq(nativeHarnessBackups.status, "current")))
    .where(and(eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.id, intentId),
      eq(agentWakeupRequests.agentId, run.agentId), eq(agentWakeupRequests.requestedByActorId, "native-status-committer"))).limit(1);
  return parent?.context != null && !keptSessionOnRetry(parent.context);
}

/** Ours. The caller holds the issue lock and has already authenticated the task Retry
 * (a person's click, or the sweeper pressing it under a board user's Retry grant).
 * True only when the stopped run is the assignee's failed Pi run of this task, its own checkpoint names its own
 * session, the task's saved session pointer was written by that run and names that same session, no exact resume of
 * it was refused, the task has no external chat, and no earlier resume of that session failed too (one resume per
 * failed chain, unless that resume was the automatic continuation and it ended by process loss). An empty or
 * older pointer, or a session already refused as unusable, leaves Retry stock.
 * It only withdraws the Retry's own fresh request: stock preparation (workspace, configuration, credential identity,
 * deleted content), checkpoint selection, the sandbox and the provider still decide whether the session resumes. */
export async function retryKeepsSession(tx: Db, input: {
  companyId: string; issueId: string; agentId: string; adapterType: string; sourceRunId: string;
}): Promise<boolean> {
  if (input.adapterType !== "paperclip_runner") return false;
  const [source] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId),
    eq(heartbeatRuns.id, input.sourceRunId), eq(heartbeatRuns.agentId, input.agentId))).limit(1);
  const sessionId = source?.nativeSessionId;
  if (!source || !sessionId || source.status !== "failed" || source.driverKind !== "pi_rpc"
      || (source.nativeIssueId ?? source.issueId) !== input.issueId
      || SESSION_CANNOT_CONTINUE_CODES.has(source.errorCode ?? "")
      // An exact resume of this session was already refused; `error` then holds a composite text, the refusal is kept apart.
      || record(source.resultJson).nativeExactResumeRefusal !== undefined
      || currentRunFailureText(source)?.trim() === RETAINED_BINDING_MISSING) return false;
  const checkpoint = record(record(record(source.runnerProfileJson).sessionCheckpoint).identity);
  if (checkpoint.runId !== source.id || checkpoint.sessionId !== sessionId) return false;
  // A turn the provider refused at startup for its model left its own failure as the session pointer's run
  // (run-completion's failure upsert), but its reopen had already rotated the Runner's authority to it, and no resume
  // takes a refused attach back. Its model Retry starts a fresh session, as the next message and recovery do.
  if (isPiChatStartupModelRejection(source, source.driverKind, await readPiChatTerminalAttempt(tx, source))) return false;
  // One resume per failed chain: stock's own continuation, or an earlier Retry that kept the session (or a bounded
  // retry that copied that Retry's context), already tried it. Stock's own Retry context always asks for fresh.
  // One exception (smarty-dev#23133): this person's Retry may resume after the automatic continuation when that
  // continuation ended by process loss with its session backup current; a lost process does not show the session
  // is unusable. Only a person's Retry reaches this check; automatic retries stay fresh.
  if (keptSessionOnRetry(source.contextSnapshot)) return false;
  if (await isFailedTurnContinuationRun(tx, source, input.issueId)
      && !await canResumeLostContinuation(tx, source, input.issueId)) return false;
  // A task bound to an external chat continues a Board Retry in a fresh session as the person who pressed it, never
  // with the external requester's authority (doc/connections/GITHUB.md): it stays stock.
  const [connected] = await tx.select({ id: chatConversations.id }).from(chatConversations).where(and(
    eq(chatConversations.companyId, input.companyId), eq(chatConversations.issueId, input.issueId))).limit(1);
  if (connected) return false;
  const [saved] = await tx.select({ params: agentTaskSessions.sessionParamsJson, lastRunId: agentTaskSessions.lastRunId })
    .from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, input.companyId),
      eq(agentTaskSessions.agentId, input.agentId), eq(agentTaskSessions.adapterType, input.adapterType),
      eq(agentTaskSessions.taskKey, input.issueId))).limit(1);
  return saved?.lastRunId === source.id && record(saved.params).sessionId === sessionId;
}

/** Ours. The caller holds the issue lock and has already admitted a person's queued-comment INTERRUPT of this task
 * (explicitContinuation.queuedCommentInterruptId). True only in the owner's own Agent Chat with this agent, for the owner's own Interrupt
 * (that person's click on that queue item, recorded on the run and on the queue item) and the owner's own messages, when the interrupted
 * run is the assignee's own CANCELLED native Pi run of this task that the owner stopped (errorCode operator_interrupted), its own checkpoint names its own session with nothing active
 * (no active turn, no pending runtime request), the task's saved session pointer names that same session (the pointer's run may be
 * the interrupted run or the last run that saved it: only the session id has to match), no exact resume was refused, nothing in
 * SESSION_CANNOT_CONTINUE_CODES, and the task has no external chat. It only withdraws the interrupt's own reset: stock preparation
 * (workspace, configuration, credential identity, deleted content), checkpoint selection, the sandbox and the provider still decide.
 * RISK: an interrupt that cut a turn mid tool call. The provider must resume a session whose last turn ended turn.cancelled; the
 * checkpoint's activeTurnId must be null (the stopped turn is settled), which is what is checked, but whether the provider's own
 * saved state is consistent after a cut tool call is not proven here (Pi: the session file ends at the last durable entry; Codex: unproven). */
export async function interruptKeepsSession(tx: Db, input: {
  companyId: string; issueId: string; agentId: string; adapterType: string; sourceRunId: string;
  /** The wake's own authenticated requester and its queue item: the Interrupt must be THIS person's click on THIS queue item. */
  queuedCommentInterruptId: string; actorType: string | null | undefined; actorId: string | null | undefined;
  /** Every message this wake adopts (the wake's comment ids), each of which must be written by that same person. */
  adoptedCommentIds: readonly string[];
}): Promise<boolean> {
  if (input.adapterType !== "paperclip_runner" || input.actorType !== "user" || !input.actorId || input.adoptedCommentIds.length === 0) return false;
  const [source] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId),
    eq(heartbeatRuns.id, input.sourceRunId), eq(heartbeatRuns.agentId, input.agentId))).limit(1);
  const sessionId = source?.nativeSessionId;
  if (!source || !sessionId || source.status !== "cancelled" || source.errorCode !== "operator_interrupted"
      || source.driverKind !== "pi_rpc" || (source.nativeIssueId ?? source.issueId) !== input.issueId
      || SESSION_CANNOT_CONTINUE_CODES.has(source.errorCode ?? "")
      || record(source.resultJson).nativeExactResumeRefusal !== undefined) return false;
  // The exact live cancellation by THIS writer: the run records the person who clicked and the queue item, and the queue item records its target run and that same person. Another
  // person's Interrupt, a manager's Send, or a steer turned Interrupt does not carry this record for this actor and queue item, and starts fresh as before.
  const stop = record(source.resultJson);
  if (stop.operatorInterrupted !== true || stop.interruptionSource !== "issue_comment_interrupt" || stop.interruptedIssueId !== input.issueId
      || stop.interruptedByActorType !== "user" || stop.interruptedByActorId !== input.actorId
      || stop.queuedCommentInterruptQueueId !== input.queuedCommentInterruptId) return false;
  const [queued] = await tx.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.id, input.queuedCommentInterruptId))).limit(1);
  const intent = record(record(queued?.payload).queuedCommentInterrupt);
  if (intent.targetRunId !== source.id || intent.actorId !== input.actorId) return false;
  // The session is that writer's own: only the owner's Agent Chat with this agent, where no other person can write (the comment route refuses
  // any other user, routes/issues.ts "Only the conversation owner"), so neither the interrupted run's messages nor any message that joins the
  // successor, now or later, can be another person's. An ordinary task is not: a run one person launched can carry another person's message
  // (Send on their waiting message makes the run the sender's), and admission adopts every waiting message of the task, whoever wrote it.
  const [issue] = await tx.select({ conversationAgentId: issues.conversationAgentId, conversationUserId: issues.conversationUserId }).from(issues)
    .where(and(eq(issues.companyId, input.companyId), eq(issues.id, input.issueId))).limit(1);
  if (issue?.conversationAgentId !== input.agentId || issue?.conversationUserId !== input.actorId) return false;
  // ... but the chat route is not the only way in: the headless comment route and a person-attributing plugin save a member's comment under
  // ordinary issue access, and it can be steered into the owner's live turn before the owner interrupts. So the session's whole provenance must
  // be the owner's, whatever the ingress and whether or not it still waits: every comment the chat ever held (deleted ones included) is the
  // owner's own, the agent's own or the system's; every answered question was the owner's; every run of the chat acted for the owner only
  // (its identity contexts record each steer's sender). Anything else, or anything unattributed, starts fresh.
  const [foreignComment] = await tx.select({ id: issueComments.id }).from(issueComments).where(and(
    eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, input.issueId),
    sql`not coalesce((${issueComments.authorUserId} = ${input.actorId} and ${issueComments.authorAgentId} is null
        and ${issueComments.derivedAuthorAgentId} is null and coalesce(${issueComments.authorType}, 'user') = 'user')
      or (${issueComments.authorAgentId} = ${input.agentId} and ${issueComments.authorUserId} is null)
      or (${issueComments.authorType} = 'system' and ${issueComments.authorUserId} is null and ${issueComments.authorAgentId} is null), false)`)).limit(1);
  if (foreignComment) return false;
  const [foreignAnswer] = await tx.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions).where(and(
    eq(issueThreadInteractions.companyId, input.companyId), eq(issueThreadInteractions.issueId, input.issueId),
    sql`${issueThreadInteractions.resolvedByUserId} is not null and ${issueThreadInteractions.resolvedByUserId} <> ${input.actorId}`)).limit(1);
  if (foreignAnswer) return false;
  const [foreignIdentity] = await tx.select({ id: runIdentityContexts.id }).from(runIdentityContexts)
    .innerJoin(heartbeatRuns, eq(heartbeatRuns.id, runIdentityContexts.runId)).where(and(
      eq(runIdentityContexts.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId), sql`${boundRunIssueIdSql()} = ${input.issueId}`,
      sql`${runIdentityContexts.responsibleUserId} is not null and ${runIdentityContexts.responsibleUserId} <> ${input.actorId}`)).limit(1);
  if (foreignIdentity) return false;
  const [foreignRun] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId), sql`${boundRunIssueIdSql()} = ${input.issueId}`,
    sql`${heartbeatRuns.responsibleUserId} is not null and ${heartbeatRuns.responsibleUserId} <> ${input.actorId}`)).limit(1);
  if (foreignRun) return false;
  // Every message the wake adopts (the ones it carries and the ones its queue item holds) is that writer's own comment.
  const queuedIds = (Array.isArray(record(record(queued?.payload)._paperclipWakeContext).wakeCommentIds) ? record(record(queued?.payload)._paperclipWakeContext).wakeCommentIds as unknown[] : [])
    .concat(record(queued?.payload).commentId).filter((id): id is string => typeof id === "string");
  const adoptedIds = [...new Set([...input.adoptedCommentIds, ...queuedIds])];
  const adopted = await tx.select({ id: issueComments.id, authorType: issueComments.authorType, authorUserId: issueComments.authorUserId, authorAgentId: issueComments.authorAgentId })
    .from(issueComments).where(and(eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, input.issueId), inArray(issueComments.id, adoptedIds)));
  if (adopted.length !== adoptedIds.length
      || adopted.some(row => row.authorUserId !== input.actorId || row.authorAgentId !== null || (row.authorType ?? "user") !== "user")) return false;
  const checkpoint = record(record(source.runnerProfileJson).sessionCheckpoint);
  const identity = record(checkpoint.identity);
  if (identity.runId !== source.id || identity.sessionId !== sessionId || checkpoint.activeTurnId != null
      || (Array.isArray(checkpoint.pendingRuntimeRequests) && checkpoint.pendingRuntimeRequests.length > 0)) return false;
  const [connected] = await tx.select({ id: chatConversations.id }).from(chatConversations).where(and(
    eq(chatConversations.companyId, input.companyId), eq(chatConversations.issueId, input.issueId))).limit(1);
  if (connected) return false;
  const [saved] = await tx.select({ params: agentTaskSessions.sessionParamsJson })
    .from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, input.companyId),
      eq(agentTaskSessions.agentId, input.agentId), eq(agentTaskSessions.adapterType, input.adapterType),
      eq(agentTaskSessions.taskKey, input.issueId))).limit(1);
  return record(saved?.params).sessionId === sessionId;
}
