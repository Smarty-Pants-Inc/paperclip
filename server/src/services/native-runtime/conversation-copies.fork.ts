// Fork: where the masked copy of an interrupted conversation lies (earlier-conversation.fork.ts), and how it goes when content is deleted.
// Its name holds only the company and the run, so that it can be found whatever else has changed, also when no receipt was ever written:
// the copy is stored first, and the receipt only once the work folder is saved.
// It is a copy of a trace. So it is queued as one, and goes when run logs go: while deletion is switched off it waits with them.
import { and, eq, gte, inArray, or, sql } from "drizzle-orm";
import { heartbeatRuns, storedObjectDeletions, workspaceOperations, type Db } from "@paperclipai/db";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../delivery-work-notifications.js";

const FOLDER = "workspace-recovery/conversations";
export const conversationCopyKey = (run: { companyId: string; id: string }) => `${run.companyId}/${FOLDER}/${run.id}`;
const keySql = sql`${heartbeatRuns.companyId}::text || ${`/${FOLDER}/`}::text || ${heartbeatRuns.id}::text`;
/** Only such a run is ever copied (keepEarlierConversation). */
const mayHaveCopySql = sql`${heartbeatRuns.runtimeMode} = 'native' and ${heartbeatRuns.driverKind} = 'pi_rpc' and ${heartbeatRuns.nativeSessionId} is not null
  and ${heartbeatRuns.status} in ('failed', 'interrupted', 'timed_out')`;

/** For the queue of a deleted company: company, kind, log store, key. */
export const companyConversationCopiesSql = (companyId: string) => sql`select ${heartbeatRuns.companyId}, 'saved_response', null, ${keySql} from ${heartbeatRuns}
  where ${heartbeatRuns.companyId} = ${companyId} and ${mayHaveCopySql}`;

/** For a query on runs: a receipt still names a copy of this one. */
export const conversationCopyRemainsSql = (run: { id: unknown; companyId: unknown }) => sql`exists (select 1 from ${workspaceOperations} saved
  where saved.company_id = ${run.companyId} and saved.heartbeat_run_id = ${run.id} and saved.metadata ? 'conversationObject')`;

/**
 * The content of this run is deleted. A copy holds the turns before its own as well, and a new conversation can have read an earlier copy. So the
 * copies of later runs on the task go too, as their handoffs do (run-copies.ts). The receipts go at once: nobody is given such a copy any more.
 */
export async function forgetConversationCopies(tx: Db, companyId: string, runId: string): Promise<boolean> {
  const [run] = await tx.select({ issueId: heartbeatRuns.nativeIssueId, createdAt: heartbeatRuns.createdAt }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
  if (!run) return false;
  const concerned = and(eq(heartbeatRuns.companyId, companyId), mayHaveCopySql, or(eq(heartbeatRuns.id, runId),
    run.issueId ? and(eq(heartbeatRuns.nativeIssueId, run.issueId), gte(heartbeatRuns.createdAt, run.createdAt)) : undefined));
  await tx.execute(sql`insert into ${storedObjectDeletions} (company_id, kind, object_key) select ${heartbeatRuns.companyId}, 'saved_response', ${keySql} from ${heartbeatRuns}
    where ${concerned} and not exists (select 1 from ${storedObjectDeletions} queued where queued.company_id = ${companyId} and queued.object_key = ${keySql})`);
  const named = await tx.update(workspaceOperations)
    .set({ metadata: sql`(${workspaceOperations.metadata} - 'conversationObject') || '{"earlierConversation":"deleted"}'::jsonb` })
    .where(and(eq(workspaceOperations.companyId, companyId), sql`${workspaceOperations.metadata} ? 'conversationObject'`,
      inArray(workspaceOperations.heartbeatRunId, tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(concerned))))
    .returning({ id: workspaceOperations.id });
  return named.length > 0;
}

/** Content that this conversation can hold was deleted while it lasted: that of one of its own turns, or of one whose copy it was given to read. */
export async function conversationHoldsDeletedContent(db: Pick<Db, "select">, run: { companyId: string; nativeIssueId: string | null; nativeSessionId: string | null }): Promise<boolean> {
  if (!run.nativeIssueId || !run.nativeSessionId) return false;
  const [deleted] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.nativeIssueId, run.nativeIssueId),
    sql`(${heartbeatRuns.resultJson}->>'contentDeletedAt')::timestamptz >= (select min(coalesce(own.started_at, own.created_at)) from ${heartbeatRuns} own
      where own.company_id = ${run.companyId} and own.native_issue_id = ${run.nativeIssueId} and own.native_session_id = ${run.nativeSessionId})`)).limit(1);
  return deleted !== undefined;
}

/** The deletion came while the copy was being stored: it goes again, by the same queue. */
export async function dropConversationCopy(db: Db, run: { companyId: string; id: string }): Promise<void> {
  await db.transaction(async tx => {
    await tx.insert(storedObjectDeletions).values({ companyId: run.companyId, kind: "saved_response", objectKey: conversationCopyKey(run) });
    await notifyDeliveryWork(tx as unknown as Db, DELIVERY_QUEUES.toolConnectionContentDeletion);
  });
}
