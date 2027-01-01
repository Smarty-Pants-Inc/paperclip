import { and, desc, eq, exists, lt, sql } from "drizzle-orm";
import { agentTaskSessions, agentWakeupRequests, chatConversations, heartbeatRunEvents, heartbeatRuns, nativeHarnessBackups,
  statusDecisionEffects, statusDecisions, type Db } from "@paperclipai/db";
import { readProviderFailure } from "@paperclipai/shared";
import { heartbeatRunJsonKeys } from "../heartbeat/run-json-keys.js";
import { currentRunFailureText } from "./native-exact-resume-failure.js";
import { isFailedTurnContinuationRun } from "./native-failed-turn-continuation.js";
import { hasOutput, lastTurnRefused } from "./native-provider-failure-evidence.js";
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
 * created this continuation's wake intent. A crash before open keeps the prior checkpoint; process loss during
 * a turn instead requires a current backup from that turn. Both need a parent that did not already keep on Retry. */
async function canResumeLostContinuation(tx: Db, run: Failure, issueId: string): Promise<boolean> {
  const intentId = record(run.contextSnapshot).nativeStatusWakeIntentId;
  if (typeof intentId !== "string" || !run.nativeSessionId) return false;
  const unopened = crashedBeforeAnyTurn(run);
  const [lost] = unopened || RUNNER_PROCESS_LOST_CODES.has(run.errorCode ?? "") ? [{ id: run.id }]
    : await tx.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.id),
      eq(heartbeatRunEvents.eventType, "turn.failed"),
      sql`${heartbeatRunEvents.payload}#>>'{prpEvent,sourceKind}' = 'runner'`,
      sql`${heartbeatRunEvents.payload}#>>'{prpEvent,runId}' = ${run.id}::text`,
      sql`${heartbeatRunEvents.payload}#>>'{prpEvent,payload,error,message}' ~ ${PI_KILLED_ON_SIGNAL}`)).limit(1);
  if (!lost) return false;
  const [parent] = await tx.select({ context: heartbeatRunJsonKeys(heartbeatRuns.contextSnapshot, ["taskRetryRequestId", "forceFreshSession"]) }).from(agentWakeupRequests)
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
    .where(and(eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.id, intentId),
      unopened ? undefined : exists(tx.select({ id: nativeHarnessBackups.runId }).from(nativeHarnessBackups).where(and(
        eq(nativeHarnessBackups.companyId, run.companyId), eq(nativeHarnessBackups.issueId, issueId),
        eq(nativeHarnessBackups.runId, run.id), eq(nativeHarnessBackups.status, "current")))),
      eq(agentWakeupRequests.agentId, run.agentId), eq(agentWakeupRequests.requestedByActorId, "native-status-committer"))).limit(1);
  return parent?.context != null && !keptSessionOnRetry(parent.context);
}

/** Fork: a run whose Pi never opened the saved conversation ran no turn, so the chain's one resume is still unused. A second
 * crash in a row on this session still goes to the board (firstPiCrashSession). */
function crashedBeforeAnyTurn(run: Failure): boolean {
  const stage = record(record(run.resultJson).providerCrash).failedStage;
  return run.errorCode === "native_provider_process_crashed" && (stage === "initialize" || stage === "thread_open");
}

/** Fork: a person presses Retry after the server's own second try, or an earlier Retry, broke off too. The press goes on in the saved
 * conversation, as a message does, as long as one of its last two runs got something done. After two runs that did nothing it begins a new
 * one. So it does after a refusal, for the refused text still stands in the conversation, and when the provider rejected the request as such,
 * for example because it is too long: the press would only send the same once more. A later run that did nothing doesn't take that back. */
async function whyConversationIsOver(tx: Db, run: Failure, issueId: string): Promise<RetryFreshReason | null> {
  const rejected = (providerFailure: unknown) => readProviderFailure(providerFailure)?.category === "invalid_request";
  // A refusal is recorded as an invalid request too.
  const refused = await lastTurnRefused(tx, { companyId: run.companyId, issueId, agentId: run.agentId });
  if (refused?.nativeSessionId === run.nativeSessionId) return "refused";
  if (rejected(record(run.resultJson).providerFailure)) return "rejected";
  if (await hasOutput(tx, run, null)) return null;
  const [before] = await tx.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId,
    failure: sql<unknown>`${heartbeatRuns.resultJson}->'providerFailure'` }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.agentId, run.agentId), eq(heartbeatRuns.nativeIssueId, issueId),
    eq(heartbeatRuns.nativeSessionId, run.nativeSessionId!), lt(heartbeatRuns.createdAt, run.createdAt)))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  if (before && rejected(before.failure)) return "rejected";
  return before !== undefined && await hasOutput(tx, before, null) ? null : "nothing_done";
}

/** Ours. The caller holds the issue lock and has already authenticated the task Retry
 * (a person's click, or the sweeper pressing it under a board user's Retry grant).
 * True only when the stopped run is the assignee's failed Pi run of this task, its own checkpoint names its own
 * session, the task's saved session pointer was written by that run and names that same session, no exact resume of
 * it was refused, the task has no external chat, and no earlier resume of that session failed too, unless that
 * resume was the automatic continuation and it ended by process loss, or the session still works for the person who
 * presses (whyConversationIsOver). An empty or older pointer, or a session already refused as unusable, leaves Retry stock.
 * It only withdraws the Retry's own fresh request: stock preparation (workspace, configuration, credential identity,
 * deleted content), checkpoint selection, the sandbox and the provider still decide whether the session resumes. */
export async function retryKeepsSession(tx: Db, input: RetrySource): Promise<boolean> {
  return await retrySessionDecision(tx, input) === true;
}

type Failure = Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId" | "contextSnapshot" | "nativeSessionId" | "errorCode" | "createdAt" | "resultJson">;
/** `pressed`: a person pressed Retry. The server's own starts leave it out: they resume once per failed chain. */
type RetrySource = { companyId: string; issueId: string; agentId: string; adapterType: string; sourceRunId: string; pressed?: boolean };

/** Fork: why Retry begins a new conversation. The words for a person are in retry-conversation.fork.ts. */
export type RetryFreshReason = "refused" | "rejected" | "nothing_done" | "outside_chat" | "other_program" | "stopped" | "timed_out" | "unusable" | "not_saved" | "another_person";
type RetryDecision = { keep: true | "awaiting_publication" } | { keep: false; why: RetryFreshReason | null };
const anew = (why: RetryFreshReason | null): RetryDecision => ({ keep: false, why });

/** Only the crash disposition worker waits for publication. An ordinary Retry still needs a positive proof now. */
export async function retrySessionDecision(tx: Db, input: RetrySource): Promise<boolean | "awaiting_publication"> {
  return (await retryDecision(tx, input)).keep;
}

/** Fork: the same decision with its reason. */
export async function retryDecision(tx: Db, input: RetrySource): Promise<RetryDecision> {
  if (input.adapterType !== "paperclip_runner") return anew(null);
  const r = heartbeatRuns;
  const [source] = await tx.select({
    id: r.id, companyId: r.companyId, agentId: r.agentId, issueId: r.issueId, nativeIssueId: r.nativeIssueId,
    nativeSessionId: r.nativeSessionId, status: r.status, driverKind: r.driverKind, runtimeMode: r.runtimeMode,
    errorCode: r.errorCode, error: r.error, createdAt: r.createdAt, finishedAt: r.finishedAt,
    resultJson: heartbeatRunJsonKeys(r.resultJson, ["nativeExactResumeRefusal", "providerFailure", "providerCrash", "personStop",
      "personStopHeld", "personStopped", "cancelledByUserId", "cancellation"]),
    wakeupRequestId: r.wakeupRequestId, retryOfRunId: r.retryOfRunId, runnerProfileJson: heartbeatRunJsonKeys(r.runnerProfileJson, ["sessionCheckpoint"], { sessionCheckpoint: ["identity"] }),
    contextSnapshot: heartbeatRunJsonKeys(r.contextSnapshot, ["taskRetryRequestId", "forceFreshSession", "nativeStatusWakeIntentId"]),
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId),
    eq(heartbeatRuns.id, input.sourceRunId), eq(heartbeatRuns.agentId, input.agentId))).limit(1);
  const sessionId = source?.nativeSessionId;
  if (!source || !sessionId || (source.nativeIssueId ?? source.issueId) !== input.issueId) return anew(null);
  if (source.status === "timed_out") return anew("timed_out");
  if (source.status === "cancelled" || source.status === "interrupted") return anew("stopped");
  if (source.status !== "failed") return anew(null);
  if (source.driverKind !== "pi_rpc") return anew("other_program");
  if (SESSION_CANNOT_CONTINUE_CODES.has(source.errorCode ?? "")
      // An exact resume of this session was already refused; `error` then holds a composite text, the refusal is kept apart.
      || record(source.resultJson).nativeExactResumeRefusal !== undefined
      || currentRunFailureText(source)?.trim() === RETAINED_BINDING_MISSING) return anew("unusable");
  const checkpoint = record(record(source.runnerProfileJson?.sessionCheckpoint).identity);
  if (checkpoint.runId !== source.id || checkpoint.sessionId !== sessionId) return anew("not_saved");
  // A turn the provider refused at startup for its model left its own failure as the session pointer's run
  // (run-completion's failure upsert), but its reopen had already rotated the Runner's authority to it, and no resume
  // takes a refused attach back. Its model Retry starts a fresh session, as the next message and recovery do.
  if (isPiChatStartupModelRejection(source, source.driverKind, await readPiChatTerminalAttempt(tx, source))) return anew(null);
  // One resume per failed chain: stock's own continuation, or an earlier Retry that kept the session (or a bounded
  // retry that copied that Retry's context), already tried it. Stock's own Retry context always asks for fresh.
  // Process loss and an unopened second try still need proof from the applied retry effect and its parent. A person's own
  // press is asked anew each time: it goes on while the session still works.
  const kept = keptSessionOnRetry(source.contextSnapshot);
  if ((kept || await isFailedTurnContinuationRun(tx, source, input.issueId))
      && (kept || !await canResumeLostContinuation(tx, source, input.issueId))) {
    if (!input.pressed) return anew(null);
    const why = await whyConversationIsOver(tx, source, input.issueId);
    if (why) return anew(why);
  }
  // A task bound to an external chat continues a Board Retry in a fresh session as the person who pressed it, never
  // with the external requester's authority (doc/connections/GITHUB.md): it stays stock.
  const [connected] = await tx.select({ id: chatConversations.id }).from(chatConversations).where(and(
    eq(chatConversations.companyId, input.companyId), eq(chatConversations.issueId, input.issueId))).limit(1);
  if (connected) return anew("outside_chat");
  const [saved] = await tx.select({ sessionId: sql<unknown>`${agentTaskSessions.sessionParamsJson}->'sessionId'`, lastRunId: agentTaskSessions.lastRunId })
    .from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, input.companyId),
      eq(agentTaskSessions.agentId, input.agentId), eq(agentTaskSessions.adapterType, input.adapterType),
      eq(agentTaskSessions.taskKey, input.issueId))).limit(1);
  if (!saved || saved.sessionId !== sessionId) return anew(null);
  return { keep: saved.lastRunId === source.id ? true : "awaiting_publication" };
}
