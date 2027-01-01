// Fork: the saved conversation of a task can be damaged or gone for good. A start that needs a new sandbox then ends before it
// has one, and so would every Retry after it. A person's Retry goes on without the conversation, in the task's own folder with its
// saved files: at the first press where the sandbox's own check proves that nothing opens it (`oldConversationForRetry`), and at the
// latest once a Retry has met this refusal, which is what is asked here. Or it is older than the server's record: it never gets
// newer, so the first Retry already goes on without it, also when a message made another start in between. A message always tries
// the saved conversation again.
import { nativeCheckpointRefusalInText } from "./native-runtime/native-checkpoint-resume-stop.js";
import { and, desc, eq, or, isNull, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRunEvents, heartbeatRuns, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";

/** The check of the saved conversation is all that a start reads from the store before it has a sandbox. */
const NEVER_OPENS = /^Failed to acquire lease for environment [^]*: (?:native_harness_storage_(?:hash_mismatch|size_mismatch|plaintext_mismatch|reference_invalid|binding_mismatch)|Object not found|runner_harness_backup_unavailable: [^]*)$/;
/** Each message and each Retry of a stopped task can leave several failed starts. */
const LOOKED_AT = 100;

/** Automatic attempts have a task Retry ID too. Only the recorded request says who initiated it. */
const pressedByPerson = (issueId: string) => sql`asked.reason = 'task_retry' and asked.requested_by_actor_type = 'user'
      and asked.payload->>'issueId' = ${issueId} and asked.payload#>>'{taskRetry,generationId}' = asked.id::text
      and asked.payload#>>'{taskRetry,actorId}' = asked.requested_by_actor_id
      and asked.payload#>'{taskRetry,initiatedBy}' is null`;
export function personTaskRetry(issueId: string) {
  return sql<boolean>`exists (select 1 from ${agentWakeupRequests} asked
    where asked.company_id = ${heartbeatRuns.companyId} and asked.agent_id = ${heartbeatRuns.agentId}
      and asked.run_id = ${heartbeatRuns.id} and asked.id::text = ${heartbeatRuns.contextSnapshot}->>'taskRetryRequestId'
      and ${pressedByPerson(issueId)})`;
}

/** Whether a run carries a person's Retry: its own start, or one of the server's next tries of it. */
export function carriesPersonsRetrySql(issueId: string) {
  const requestId = sql`${heartbeatRuns.contextSnapshot}->>'taskRetryRequestId'`;
  return sql<boolean>`exists (select 1 from ${agentWakeupRequests} asked
    where asked.id = case when ${requestId} ~* '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$' then (${requestId})::uuid end
      and asked.company_id = ${heartbeatRuns.companyId} and asked.agent_id = ${heartbeatRuns.agentId} and ${pressedByPerson(issueId)})`;
}

/** The same for the request that a start carries. The server's own next try of that Retry carries it too, and does what the person chose. */
export async function carriesPersonsRetry(db: Db, input: { companyId: string; agentId: string; issueId: string; requestId: unknown }): Promise<boolean> {
  if (typeof input.requestId !== "string" || !isUuidLike(input.requestId)) return false;
  const [asked] = await db.execute<{ found: boolean }>(sql`select exists (select 1 from ${agentWakeupRequests} asked where asked.id = ${input.requestId}
    and asked.company_id = ${input.companyId} and asked.agent_id = ${input.agentId} and ${pressedByPerson(input.issueId)}) as found`);
  return asked?.found === true;
}

/** Whether a person's Retry has met this refusal, and every start since then has too; or whether the save was too old for the last
 * start that looked at it, and none since then began a turn. */
export async function retryMetRefusedConversation(db: Db, input: { companyId: string; issueId: string; agentId: string; sourceRunId: string }): Promise<boolean> {
  const runs = await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, errorCode: heartbeatRuns.errorCode, error: heartbeatRuns.error,
    turn: sql<boolean>`${heartbeatRuns.status} = 'succeeded' or coalesce(${heartbeatRuns.resultJson}->>'firstTurnDispatchCommitted', '') = 'true'
      or exists (select 1 from ${heartbeatRunEvents} e where e.company_id = heartbeat_runs.company_id and e.run_id = heartbeat_runs.id
        and e.event_type like 'turn.%')`,
    // Retry on the task, or on the page of the failed run.
    retry: sql<boolean>`${personTaskRetry(input.issueId)} or exists (select 1 from ${agentWakeupRequests} asked
      where asked.company_id = ${heartbeatRuns.companyId} and asked.id = ${heartbeatRuns.wakeupRequestId}
        and asked.reason = 'retry_failed_run' and asked.requested_by_actor_type = 'user')` }).from(heartbeatRuns).where(and(
    // Not coalesce(): no index serves that, and each half has one.
    eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId), or(eq(heartbeatRuns.nativeIssueId, input.issueId),
      and(isNull(heartbeatRuns.nativeIssueId), eq(heartbeatRuns.issueId, input.issueId))),
    // Never past a /new.
    sql`coalesce(${heartbeatRuns.contextSnapshot}->>'conversationSessionGeneration', '0') = (select coalesce(source.context_snapshot->>'conversationSessionGeneration', '0')
      from ${heartbeatRuns} source where source.company_id = ${input.companyId} and source.id = ${input.sourceRunId})`))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(LOOKED_AT);
  // Without the run that this Retry is about there is nothing to count from: another run's refusal says nothing about it.
  const source = runs.findIndex(({ id }) => id === input.sourceRunId);
  if (source < 0) return false;
  const starts = runs.slice(source);
  const tooOld = (run: (typeof runs)[number]) => run.status === "failed" && nativeCheckpointRefusalInText(run.error) === "stale_backup";
  const looked = starts.find(run => run.turn || tooOld(run));
  if (looked && !looked.turn) return true;
  for (const run of starts) {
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
