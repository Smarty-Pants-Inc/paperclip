// Fork: the saved conversation of a task can be damaged or gone for good. A start that needs a new sandbox then ends before it
// has one, and so would every Retry after it. The first Retry tries it once more; the next one goes on without the conversation,
// in the task's own folder with its saved files. A message always tries it again.
import { and, desc, eq, or, isNull, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, type Db } from "@paperclipai/db";

/** The check of the saved conversation is all that a start reads from the store before it has a sandbox. */
const NEVER_OPENS = /^Failed to acquire lease for environment [^]*: (?:native_harness_storage_(?:hash_mismatch|size_mismatch|plaintext_mismatch|reference_invalid|binding_mismatch)|Object not found|runner_harness_backup_unavailable: [^]*)$/;
const LOOKED_AT = 20;

/** Whether a person's Retry has met this refusal, and every start since then has too. */
export async function retryMetRefusedConversation(db: Db, input: { companyId: string; issueId: string; agentId: string; sourceRunId: string }): Promise<boolean> {
  const runs = await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, errorCode: heartbeatRuns.errorCode, error: heartbeatRuns.error,
    // Retry on the task, or on the page of the failed run.
    retry: sql<boolean>`${heartbeatRuns.contextSnapshot}->>'taskRetryRequestId' is not null or exists (select 1 from ${agentWakeupRequests} asked
      where asked.id = ${heartbeatRuns.wakeupRequestId} and asked.reason = 'retry_failed_run' and asked.requested_by_actor_type = 'user')` }).from(heartbeatRuns).where(and(
    // Not coalesce(): no index serves that, and each half has one.
    eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId), or(eq(heartbeatRuns.nativeIssueId, input.issueId),
      and(isNull(heartbeatRuns.nativeIssueId), eq(heartbeatRuns.issueId, input.issueId)))))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(LOOKED_AT);
  for (const run of runs.slice(Math.max(0, runs.findIndex(({ id }) => id === input.sourceRunId)))) {
    if (run.status !== "failed" || run.errorCode !== "setup_failed" || !NEVER_OPENS.test(run.error ?? "")) return false;
    if (run.retry) return true;
  }
  return false;
}

/** Whether this start was let go without the saved conversation: by the Retry above, or because its backup was refused. */
export async function goesOnWithoutConversation(db: Db, input: { companyId: string; heartbeatRunId: string | null }): Promise<boolean> {
  if (!input.heartbeatRunId) return false;
  const [run] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.heartbeatRunId),
    sql`${heartbeatRuns.contextSnapshot}->>'forceFreshSession' = 'true' and ${heartbeatRuns.contextSnapshot}->>'refusedBackupSourceRunId' = ${heartbeatRuns.contextSnapshot}->>'previousRunId'`)).limit(1);
  return !!run;
}
