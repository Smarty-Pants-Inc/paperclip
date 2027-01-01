// Fork: where the masked copy of an interrupted conversation lies (earlier-conversation.fork.ts), and how it goes when content is deleted.
// Its name holds only the company and the run, so that it can be found whatever else has changed, also when no receipt was ever written:
// the copy is stored first, and the receipt only once the work folder is saved.
// It is a copy of a trace. So it is queued as one, and goes when run logs go: while deletion is switched off it waits with them.
import { and, asc, eq, inArray, isNotNull, or, sql } from "drizzle-orm";
import { alias } from "drizzle-orm/pg-core";
import { heartbeatRuns, storedObjectDeletions, workspaceOperations, type Db } from "@paperclipai/db";
import type { StorageService } from "../../storage/types.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../delivery-work-notifications.js";

const FOLDER = "workspace-recovery/conversations";
export const conversationCopyKey = (run: { companyId: string; id: string }) => `${run.companyId}/${FOLDER}/${run.id}`;
const keySql = sql`${heartbeatRuns.companyId}::text || ${`/${FOLDER}/`}::text || ${heartbeatRuns.id}::text`;
/** Only such a run is ever copied (keepEarlierConversation). */
const mayHaveCopySql = sql`${heartbeatRuns.runtimeMode} = 'native' and ${heartbeatRuns.driverKind} = 'pi_rpc' and ${heartbeatRuns.nativeSessionId} is not null
  and ${heartbeatRuns.status} in ('running', 'failed', 'interrupted', 'timed_out')`;

/** For the queue of a deleted company: company, kind, log store, key. */
export const companyConversationCopiesSql = (companyId: string) => sql`select ${heartbeatRuns.companyId}, 'saved_response', null, ${keySql} from ${heartbeatRuns}
  where ${heartbeatRuns.companyId} = ${companyId} and ${mayHaveCopySql}`;

/** For a query on runs: a receipt still names a copy of this one. */
export const conversationCopyRemainsSql = (run: { id: unknown; companyId: unknown }) => sql`exists (select 1 from ${workspaceOperations} saved
  where saved.company_id = ${run.companyId} and saved.heartbeat_run_id = ${run.id} and saved.metadata ? 'conversationObject')`;

// As in last-saved-turn: a queued run can start after one created later. Keep full database precision.
// Only a proved /new boundary separates two runs: a fresh session can still read its predecessor.
export const other = alias(heartbeatRuns, "other_run");
type Turn = typeof heartbeatRuns | typeof other;
export function canFollow(first: Turn, next: Turn) {
  const order = (t: Turn) => sql`(coalesce(${t.startedAt}, ${t.createdAt}), ${t.createdAt}, ${t.id})`;
  const generation = (t: Turn) => sql`${t.contextSnapshot}->>'conversationSessionGeneration'`;
  return sql`${order(next)} >= ${order(first)} and (${generation(first)} is null or ${generation(next)} is null
    or ${generation(first)} = ${generation(next)})`;
}

/**
 * The content of this run is deleted. A copy holds the turns before its own as well, and a new conversation can have read an earlier copy. So the
 * copies of this agent's later runs on the task go too. Another agent is never given them. The receipts go at once: nobody is given such a copy any more.
 */
export async function forgetConversationCopies(tx: Db, companyId: string, runId: string): Promise<boolean> {
  const concerned = tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .innerJoin(other, and(eq(other.id, runId), eq(other.companyId, companyId)))
    .where(and(eq(heartbeatRuns.companyId, companyId), mayHaveCopySql, or(eq(heartbeatRuns.id, runId),
      and(eq(heartbeatRuns.nativeIssueId, other.nativeIssueId), eq(heartbeatRuns.agentId, other.agentId), canFollow(other, heartbeatRuns)))));
  await tx.execute(sql`insert into ${storedObjectDeletions} (company_id, kind, object_key) select ${heartbeatRuns.companyId}, 'saved_response', ${keySql} from ${heartbeatRuns}
    where ${inArray(heartbeatRuns.id, concerned)} and not exists (select 1 from ${storedObjectDeletions} queued where queued.company_id = ${companyId} and queued.object_key = ${keySql})`);
  return (await forgetReceipts(tx, companyId, concerned)).length > 0;
}

const forgetReceipts = (tx: Pick<Db, "update">, companyId: string, runs: Parameters<typeof inArray>[1]) => tx.update(workspaceOperations)
  .set({ metadata: sql`(${workspaceOperations.metadata} - 'conversationObject') || '{"earlierConversation":"deleted"}'::jsonb` })
  .where(and(eq(workspaceOperations.companyId, companyId), sql`${workspaceOperations.metadata} ? 'conversationObject'`, inArray(workspaceOperations.heartbeatRunId, runs as string[])))
  .returning({ id: workspaceOperations.id });

/** The copies of these very turns, at once and whatever the switch says (clearOneConversation). */
export async function removeConversationCopies(db: Db, storage: StorageService, companyId: string, runIds: string[], signal: AbortSignal): Promise<void> {
  await forgetReceipts(db, companyId, runIds);
  for (const id of runIds) await storage.deleteObject(companyId, conversationCopyKey({ companyId, id }), { signal, allVersions: true });
}

type Source = Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId" | "nativeIssueId" | "nativeSessionId">;
// contentDeletedAt is assigned BEFORE commit. A new session may read an old file while the
// deletion is still invisible. Carry the oldest possible source across each file handoff.
// A retry can copy a context into another run. Only the entry under the row's OWN id counts.
export const oldestSourceSql = sql`min(least(coalesce(own.started_at, own.created_at),
    (own.context_snapshot->'paperclipConversationSource'->>(own.id::text))::timestamptz))`;
const since = (run: Source) => sql`(select ${oldestSourceSql}
  from ${heartbeatRuns} own where own.company_id = ${run.companyId} and own.native_issue_id = ${run.nativeIssueId}
    and own.native_session_id = ${run.nativeSessionId})`;

// Commit before placement. A repeated attempt can only move the bound back. This is not
// evidence of workspace activity and retains neither the source's id nor any of its words.
export async function noteConversationSource(db: Db, run: Source, recipient: string) {
  if (!run.nativeIssueId || !run.nativeSessionId) throw new Error("conversation_source_missing");
  const note = sql`(${heartbeatRuns.contextSnapshot}->'paperclipConversationSource'->>(${heartbeatRuns.id}::text))::timestamptz`;
  const [written] = await db.update(heartbeatRuns).set({
    contextSnapshot: sql`jsonb_set(coalesce(${heartbeatRuns.contextSnapshot}, '{}'::jsonb), '{paperclipConversationSource}',
      jsonb_build_object(${heartbeatRuns.id}::text, least(${note}, ${since(run)})))`,
  }).where(and(eq(heartbeatRuns.id, recipient), eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.agentId, run.agentId),
    eq(heartbeatRuns.nativeIssueId, run.nativeIssueId), isNotNull(heartbeatRuns.nativeSessionId), eq(heartbeatRuns.status, "running")))
    .returning({ recorded: sql<boolean>`${note} is not null` });
  if (!written?.recorded) throw new Error("conversation_source_not_recorded");
}

/** Content that this conversation can hold was deleted while it lasted: that of one of its own turns, or of one whose copy it was given to read. */
export const conversationHoldsDeletedContent = async (db: Pick<Db, "select">, run: Source): Promise<boolean> => await firstDeletedTurnIn(db, run) !== null;
export async function firstDeletedTurnIn(db: Pick<Db, "select">, run: Source): Promise<string | null> {
  if (!run.nativeIssueId || !run.nativeSessionId) return null;
  const [deleted] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .innerJoin(other, and(eq(other.companyId, run.companyId), eq(other.id, run.id)))
    .where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.agentId, run.agentId), eq(heartbeatRuns.nativeIssueId, run.nativeIssueId),
      sql`${heartbeatRuns.resultJson} ? 'contentDeletedAt'`, canFollow(heartbeatRuns, other),
      sql`(${heartbeatRuns.resultJson}->>'contentDeletedAt')::timestamptz >= ${since(run)}`)).orderBy(asc(heartbeatRuns.createdAt)).limit(1);
  return deleted?.id ?? null;
}

/** The deletion came while the copy was being stored: it goes again, by the same queue. */
export async function dropConversationCopy(db: Db, run: { companyId: string; id: string }): Promise<void> {
  await db.transaction(async tx => {
    await tx.insert(storedObjectDeletions).values({ companyId: run.companyId, kind: "saved_response", objectKey: conversationCopyKey(run) });
    await notifyDeliveryWork(tx as unknown as Db, DELIVERY_QUEUES.toolConnectionContentDeletion);
  });
}
