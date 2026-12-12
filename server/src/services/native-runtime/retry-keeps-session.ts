import { and, eq, sql } from "drizzle-orm";
import { agentTaskSessions, chatConversations, heartbeatRunEvents, heartbeatRuns, nativeHarnessBackups, type Db } from "@paperclipai/db";
import { currentRunFailureText } from "./native-exact-resume-failure.js";
import { isFailedTurnContinuationRun } from "./native-failed-turn-continuation.js";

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

/** A failed-turn continuation gets a new context, not its parent's Retry marker. The queue records
 * retryOfRunId from the applied status decision. Only allow the exception if that same-session
 * parent did not already spend the person's Retry and this continuation lost its process. */
async function canResumeLostContinuation(tx: Db, run: typeof heartbeatRuns.$inferSelect, issueId: string): Promise<boolean> {
  if (!run.retryOfRunId || !run.nativeSessionId) return false;
  const [lost] = RUNNER_PROCESS_LOST_CODES.has(run.errorCode ?? "") ? [{ id: run.id }]
    : await tx.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.id),
      eq(heartbeatRunEvents.eventType, "turn.failed"),
      sql`${heartbeatRunEvents.payload}#>>'{prpEvent,sourceKind}' = 'runner'`,
      sql`${heartbeatRunEvents.payload}#>>'{prpEvent,runId}' = ${run.id}::text`,
      sql`${heartbeatRunEvents.payload}#>>'{prpEvent,payload,error,message}' ~ ${PI_KILLED_ON_SIGNAL}`)).limit(1);
  if (!lost) return false;
  const [parent] = await tx.select({ context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns)
    .innerJoin(nativeHarnessBackups, and(eq(nativeHarnessBackups.companyId, heartbeatRuns.companyId),
      eq(nativeHarnessBackups.issueId, heartbeatRuns.nativeIssueId), eq(nativeHarnessBackups.runId, run.id),
      eq(nativeHarnessBackups.status, "current")))
    .where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.retryOfRunId),
      eq(heartbeatRuns.agentId, run.agentId), eq(heartbeatRuns.nativeIssueId, issueId),
      eq(heartbeatRuns.nativeSessionId, run.nativeSessionId))).limit(1);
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
