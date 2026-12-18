import { and, eq, inArray, sql } from "drizzle-orm";
import { nativeRunFinalizations, type Db } from "@paperclipai/db";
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

/** The terminal marker exists before cleanup records the hold, and survives that hold changing the failure code. */
export async function referencesRefusedWaiter(tx: Pick<Db, "select">, companyId: string, issueId: string, ...sources: unknown[]) {
  const ids = sources.filter((id): id is string => typeof id === "string" && isUuidLike(id));
  if (!ids.length) return false;
  const [waiter] = await tx.select({ id: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(and(
    eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.issueId, issueId),
    inArray(nativeRunFinalizations.runId, ids), eq(nativeRunFinalizations.phase, "terminal_failure"),
    sql`${nativeRunFinalizations.failureDetail}->>'originalFailureCode' = ${NATIVE_WARM_OWNER_HANDOVER_TIMEOUT}`,
    sql`${nativeRunFinalizations.failureDetail} ? 'refusedBy'`,
  )).limit(1);
  return !!waiter;
}
