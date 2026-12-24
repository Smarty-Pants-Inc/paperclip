import { and, eq, inArray, ne, or, sql } from "drizzle-orm";
import { isUuidLike } from "@paperclipai/shared";
import { agentTaskSessions, agentWakeupRequests, chatConversations, chatExternalPrincipals, chatMessageLinks, heartbeatRunEvents, heartbeatRuns, issueComments,
  issueThreadInteractions, nativeHarnessBackups, runIdentityContexts, statusDecisionEffects, statusDecisions, type Db } from "@paperclipai/db";
import { queuedCommentIdsFromRunContext } from "../../lib/queued-comment-context.js";
import { boundRunIssueIdSql } from "../run-task-binding.js";
import { currentRunFailureText } from "./native-exact-resume-failure.js";
import { readHistoryCutStop } from "./native-history-cut.fork.js";
import { isFailedTurnContinuationRun } from "./native-failed-turn-continuation.js";
import { isPiChatStartupModelRejection, readPiChatTerminalAttempt } from "./pi-chat-model-retry.js";

/** A stopped run that says its own session can never be loaded again. */
/** Failure codes whose session cannot be resumed: the saved provider state cannot be restored, a provider
 * side effect is awaiting explicit reconciliation, or the session's cleanup is quarantined. */
export const SESSION_CANNOT_CONTINUE_CODES = new Set(["native_provider_state_incompatible", "native_provider_side_effect_pending",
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

const DISPATCHED = "native-status-wake-dispatch:";
/** The run that the server's own continuation goes on from, by the decision that asked for it. */
async function continuedRunId(tx: Db, run: { companyId: string; agentId: string }, dispatchedBy: string | null, issueId: string): Promise<string | null> {
  if (!dispatchedBy?.startsWith(DISPATCHED)) return null;
  const [parent] = await tx.select({ id: statusDecisions.runId }).from(agentWakeupRequests).innerJoin(statusDecisions, and(
    eq(statusDecisions.companyId, run.companyId), eq(statusDecisions.issueId, issueId),
    sql`${statusDecisions.id}::text = ${agentWakeupRequests.payload}->>'nativeDecisionId'`)).where(and(
    eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
    eq(agentWakeupRequests.requestedByActorId, "native-status-committer"),
    sql`${agentWakeupRequests.id}::text = ${dispatchedBy.slice(DISPATCHED.length)}`)).limit(1);
  return parent?.id ?? null;
}

/** Whether the run took in words of somebody else: in its opening, or as a message or a card's answer that reached it while it worked. */
async function heardAnother(tx: Db, run: { id: string; companyId: string; contextSnapshot: Record<string, unknown> | null }, issueId: string, person: string) {
  const context = run.contextSnapshot;
  const opening = [context?.wakeCommentId, context?.commentId, ...queuedCommentIdsFromRunContext(context),
    context?.interactionId, ...(Array.isArray(context?.interactionIds) ? context.interactionIds : [])].filter((id): id is string => typeof id === "string");
  const reached = await tx.select({ id: runIdentityContexts.messageId }).from(runIdentityContexts).where(and(
    eq(runIdentityContexts.companyId, run.companyId), eq(runIdentityContexts.runId, run.id), ne(runIdentityContexts.status, "rejected")));
  const ids = [...new Set([...opening, ...reached.flatMap(({ id }) => id ?? [])])].filter(isUuidLike);
  if (!ids.length) return false;
  // Words of a sender without an account here have no user as their author, only their link to the chat.
  const [other] = await tx.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, run.companyId),
    eq(issueComments.issueId, issueId), inArray(issueComments.id, ids), sql`${issueComments.authorUserId} is distinct from ${person}`,
    or(eq(issueComments.authorType, "user"), sql`exists (select 1 from ${chatMessageLinks} where ${chatMessageLinks.companyId} = ${run.companyId}
      and ${chatMessageLinks.commentId} = ${issueComments.id} and ${chatMessageLinks.direction} = 'inbound')`))).limit(1);
  if (other) return true;
  // Fork: the answer to a card is its person's words too, and its id is the card's, not a comment's.
  const [card] = await tx.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions).where(and(
    eq(issueThreadInteractions.companyId, run.companyId), eq(issueThreadInteractions.issueId, issueId),
    inArray(issueThreadInteractions.id, ids), ne(issueThreadInteractions.resolvedByUserId, person))).limit(1);
  return card !== undefined;
}

export type ChatRetryPerson = "no_chat" | "same" | "another" | "unproven";
const CHAT_RETRY_CHAIN = 32;

/** Ours. Whether the person who pressed Retry in a task with an outside chat is proven to be the one who started the failed
 * run. Only then may the Retry go on in the conversation (doc/connections/GITHUB.md). Any other task has no such question.
 * The proof is the wakes and the messages that the run took in: every person among them is this one. A run of the server's
 * own is followed back to the run it went on from. A run's responsible user is no proof: for a sender without
 * an account here it is the task's own responsible user. */
export async function chatRetryPerson(tx: Db, input: { companyId: string; issueId: string; agentId: string; sourceRunId: string;
  person: string }): Promise<ChatRetryPerson> {
  const { companyId, issueId, agentId, person } = input;
  const [connected] = await tx.select({ id: chatConversations.id }).from(chatConversations).where(and(
    eq(chatConversations.companyId, companyId), eq(chatConversations.issueId, issueId))).limit(1);
  if (!connected) return "no_chat";
  const seen = new Set<string>();
  for (let runId: string | null = input.sourceRunId; runId && !seen.has(runId) && seen.size < CHAT_RETRY_CHAIN;) {
    seen.add(runId);
    const [run] = await tx.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId,
      retryOfRunId: heartbeatRuns.retryOfRunId, wakeupRequestId: heartbeatRuns.wakeupRequestId, contextSnapshot: heartbeatRuns.contextSnapshot })
      .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId),
        eq(heartbeatRuns.id, runId), eq(boundRunIssueIdSql(), issueId)));
    if (!run?.wakeupRequestId) return "unproven";
    const wakes = await tx.select({ id: agentWakeupRequests.id, type: agentWakeupRequests.requestedByActorType,
      actor: agentWakeupRequests.requestedByActorId,
      // A sender without an account here: the wake names the sender in the chat, not a user.
      sender: sql<boolean>`exists (select 1 from ${chatExternalPrincipals} where ${chatExternalPrincipals.companyId} = ${companyId}
        and ${chatExternalPrincipals.id}::text = ${agentWakeupRequests.requestedByActorId})` })
      .from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId),
        or(eq(agentWakeupRequests.id, run.wakeupRequestId), eq(agentWakeupRequests.runId, run.id),
          sql`${agentWakeupRequests.payload}->>'coalescedIntoWakeupRequestId' = ${run.wakeupRequestId}`)));
    if (wakes.some(wake => wake.sender || (wake.type === "user" && wake.actor !== person)) || await heardAnother(tx, run, issueId, person)) return "another";
    const own = wakes.find(wake => wake.id === run.wakeupRequestId);
    if (own?.type === "user") return "same";
    if (own?.type !== "system") return "unproven";
    runId = run.retryOfRunId ?? await continuedRunId(tx, run, own.actor, issueId);
  }
  return "unproven";
}

/** Ours. The caller holds the issue lock and has already authenticated the task Retry
 * (a person's click, or the sweeper pressing it under a board user's Retry grant).
 * True only when the stopped run is the assignee's failed Pi run of this task, its own checkpoint names its own
 * session, the task's saved session pointer was written by that run and names that same session, no exact resume of
 * it was refused, an external chat's Retry comes from the person who started that run, and no earlier resume of that session failed too (one resume per
 * failed chain, unless that resume was the automatic continuation and it ended by process loss). An empty or
 * older pointer, or a session already refused as unusable, leaves Retry stock.
 * It only withdraws the Retry's own fresh request: stock preparation (workspace, configuration, credential identity,
 * deleted content), checkpoint selection, the sandbox and the provider still decide whether the session resumes. */
export async function retryKeepsSession(tx: Db, input: RetrySource): Promise<boolean> {
  return await retrySessionDecision(tx, input) === true;
}

type RetrySource = { companyId: string; issueId: string; agentId: string; adapterType: string; sourceRunId: string;
  /** From `chatRetryPerson`, under the same lock. */
  chatPerson?: ChatRetryPerson };

/** Only the crash disposition worker waits for publication. An ordinary Retry still needs a positive proof now. */
export async function retrySessionDecision(tx: Db, input: RetrySource): Promise<boolean | "awaiting_publication"> {
  if (input.adapterType !== "paperclip_runner") return false;
  const [source] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId),
    eq(heartbeatRuns.id, input.sourceRunId), eq(heartbeatRuns.agentId, input.agentId))).limit(1);
  const sessionId = source?.nativeSessionId;
  // Fork: the history guard's cuts say nothing against the conversation; only its saving was slow. A person's Retry goes on in it,
  // also when the last cut ended 'cancelled' (saved whole) and after an earlier Retry (native-history-cut.fork.ts).
  const historyCut = readHistoryCutStop(record(source?.resultJson).historyCutStop) !== null;
  if (!source || !sessionId || (source.status !== "failed" && !(historyCut && source.status === "cancelled")) || source.driverKind !== "pi_rpc"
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
  if (!historyCut && keptSessionOnRetry(source.contextSnapshot)) return false;
  if (!historyCut && await isFailedTurnContinuationRun(tx, source, input.issueId)
      && !await canResumeLostContinuation(tx, source, input.issueId)) return false;
  // A task bound to an external chat continues another person's Retry in a fresh session as that person, never
  // with the external requester's authority (doc/connections/GITHUB.md): it stays stock.
  const [connected] = input.chatPerson === "same" ? [] : await tx.select({ id: chatConversations.id }).from(chatConversations).where(and(
    eq(chatConversations.companyId, input.companyId), eq(chatConversations.issueId, input.issueId))).limit(1);
  if (connected) return false;
  const [saved] = await tx.select({ params: agentTaskSessions.sessionParamsJson, lastRunId: agentTaskSessions.lastRunId })
    .from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, input.companyId),
      eq(agentTaskSessions.agentId, input.agentId), eq(agentTaskSessions.adapterType, input.adapterType),
      eq(agentTaskSessions.taskKey, input.issueId))).limit(1);
  if (!saved || record(saved.params).sessionId !== sessionId) return false;
  return saved.lastRunId === source.id ? true : "awaiting_publication";
}
