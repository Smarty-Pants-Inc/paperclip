import { and, eq, exists, inArray, isNull, or, sql } from "drizzle-orm";
import { agentWakeupRequests, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { readWorkspaceBusyWait } from "../../modules/run-dispatch/index.js";
import { isUuidLike } from "@paperclipai/shared";
import { NATIVE_SESSION_RESUMPTION_ISSUE_STATUSES } from "./native-session-resumption-statuses.js";
import { NATIVE_WARM_OWNER_HANDOVER_TIMEOUT } from "./native-recovery-wait-codes.js";

/** Check the current task under its lock, not the status at the time a comment was saved. */
export function waiterTaskUnavailable(issue: {
  status: string; assigneeAgentId: string | null; executionRunId: string | null; checkoutRunId: string | null;
}, agentId: string, runId?: string) {
  return !(NATIVE_SESSION_RESUMPTION_ISSUE_STATUSES as readonly string[]).includes(issue.status)
    || issue.assigneeAgentId !== agentId || (issue.executionRunId !== null && issue.executionRunId !== runId)
    || (issue.checkoutRunId !== null && issue.checkoutRunId !== runId);
}

/** Called under the task lock only when the task is unavailable. A workspace retry
 * names its former holder, not necessarily the run it retries. A board block clears
 * both run pointers, but not the input parked atomically with the terminal marker. */
export async function referencesRefusedWaiter(tx: Pick<Db, "select">, companyId: string, issueId: string, agentId: string,
  run: { scheduledRetryReason: string | null; contextSnapshot: Record<string, unknown> | null } | null, ...sources: unknown[]) {
  if (run) sources.push(run.contextSnapshot?.previousRunId,
    readWorkspaceBusyWait(run.scheduledRetryReason, run.contextSnapshot)?.holderRunId);
  const ids = sources.filter((id): id is string => typeof id === "string" && isUuidLike(id));
  const parked = tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests)
    .innerJoin(issues, and(eq(issues.companyId, companyId), eq(issues.id, issueId), eq(issues.conversationAgentId, agentId)))
    .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId),
      eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
      sql`${agentWakeupRequests.payload}->'preDispatchInputOnly' = 'true'::jsonb`,
      sql`${agentWakeupRequests.payload}#>'{_paperclipWakeContext,conversationSessionGeneration}' = to_jsonb(${issues.conversationSessionGeneration})`,
      sql`${agentWakeupRequests.idempotencyKey} = 'continuous-unanswered:' || ${nativeRunFinalizations.runId}::text`));
  const [waiter] = await tx.select({ id: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(and(
    eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.issueId, issueId),
    or(ids.length ? inArray(nativeRunFinalizations.runId, ids) : undefined, exists(parked)),
    eq(nativeRunFinalizations.phase, "terminal_failure"),
    sql`${nativeRunFinalizations.failureDetail}->>'originalFailureCode' = ${NATIVE_WARM_OWNER_HANDOVER_TIMEOUT}`,
    sql`${nativeRunFinalizations.failureDetail} ? 'refusedBy'`,
  )).limit(1);
  return !!waiter;
}
