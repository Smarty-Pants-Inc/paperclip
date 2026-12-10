import { and, eq } from "drizzle-orm";
import { agentTaskSessions, chatConversations, heartbeatRuns, type Db } from "@paperclipai/db";
import { currentRunFailureText } from "./native-exact-resume-failure.js";
import { isFailedTurnContinuationRun } from "./native-failed-turn-continuation.js";

/** A stopped run that says its own session can never be loaded again. */
const SESSION_CANNOT_CONTINUE_CODES = new Set(["native_provider_state_incompatible", "native_provider_side_effect_pending",
  "native_session_cleanup_quarantined"]);
const RETAINED_BINDING_MISSING = "native_controller_recovery_missing_evidence:retained_sandbox_binding";
const record = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

/** Ours. The caller holds the issue lock and has already authenticated the task Retry
 * (a person's click, or the sweeper pressing it under a board user's Retry grant).
 * True only when the stopped run is the assignee's failed Pi run of this task, its own checkpoint names its own
 * session, the task's saved session pointer was written by that run and names that same session, no exact resume of
 * it was refused, the task has no external chat, and no earlier resume of that session failed too (one resume per
 * failed chain). An empty or older pointer, or a session already refused as unusable, leaves Retry stock.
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
  const sourceContext = record(source.contextSnapshot);
  if ((typeof sourceContext.taskRetryRequestId === "string" && sourceContext.forceFreshSession !== true)
      || await isFailedTurnContinuationRun(tx, source, input.issueId)) return false;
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
