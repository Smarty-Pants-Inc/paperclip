import { and, eq, sql } from "drizzle-orm";
import { activityLog, activityPluginCallers, routines, type Db } from "@paperclipai/db";
import type { LogActivityInput } from "./activity-log.js";

/** How long it is kept whose turn made a plugin change a routine. Much longer than a person's message waits for its answer. */
const HOLD_MS = 30 * 24 * 60 * 60 * 1000;
/** And how many for one agent, the newest. That one made a routine that is still there stays beside them. */
const ROWS_PER_AGENT = 5_000;

const ofAgent = (companyId: string, agentId: string) => and(eq(activityPluginCallers.companyId, companyId), eq(activityPluginCallers.agentId, agentId),
  eq(activityLog.companyId, companyId), eq(activityLog.id, activityPluginCallers.activityId));
/** A change, or the making of a routine that is gone. */
const mayGo = (companyId: string) => sql`(${activityLog.action} <> 'plugin.managed_routine.created'
  or not exists (select 1 from ${routines} where ${routines.companyId} = ${companyId} and ${routines.id}::text = ${activityLog.entityId}))`;

/**
 * Keeps apart from a plugin's entry whose tool call made it write that entry (person-decided-since.ts reads it). The plugin's change always
 * goes through and the log keeps its entries; only these rows are kept few:
 * - None for an entry that says that nothing changed.
 * - One for the same change of a routine by the same run, the first: whatever a person does about it comes after that one. So calling the tool
 *   again and again adds no rows. It doesn't matter what the log holds by then, since an entry of theirs can still be on its way.
 * - What mayGo names goes after HOLD_MS, for a routine that is gone counted from its last entry, and the oldest beyond ROWS_PER_AGENT.
 */
export async function keepPluginCaller(tx: Db, entry: LogActivityInput, activityId: string, caller: { agentId: string; runId: string | null }) {
  const { companyId, details } = entry;
  const changedKeys = details?.changedKeys;
  if (Array.isArray(changedKeys) && changedKeys.length === 0) return;
  const rows = (where: ReturnType<typeof sql>) => tx.select({ id: activityPluginCallers.activityId }).from(activityPluginCallers)
    .innerJoin(activityLog, ofAgent(companyId, caller.agentId)).where(and(eq(activityPluginCallers.companyId, companyId), where));
  const [first] = !caller.runId ? [] : await rows(sql`(${activityPluginCallers.runId} = ${caller.runId} and ${activityLog.entityId} = ${entry.entityId} and ${activityLog.action} = ${entry.action}
    and ${activityLog.details} -> 'changedKeys' is not distinct from ${changedKeys === undefined ? null : JSON.stringify(changedKeys)}::jsonb)`).limit(1);
  if (first) return;
  const holdFrom = sql`${new Date(Date.now() - HOLD_MS).toISOString()}::timestamptz`;
  /** Whether the log has a newer entry of the same routine, or of one of its triggers. */
  const stillUsed = sql`exists (select 1 from ${activityLog} as later where later.company_id = ${companyId} and later.created_at >= ${holdFrom}
    and ((later.entity_type = 'routine' and later.entity_id = ${activityLog.entityId}) or (later.entity_type = 'routine_trigger' and later.details ->> 'routineId' = ${activityLog.entityId})))`;
  const overdue = sql`(${activityLog.createdAt} < ${holdFrom} and ${mayGo(companyId)} and (${activityLog.action} <> 'plugin.managed_routine.created' or not ${stillUsed}))`;
  await tx.delete(activityPluginCallers).where(and(eq(activityPluginCallers.companyId, companyId), sql`${activityPluginCallers.activityId} in ${rows(overdue)}`));
  await tx.insert(activityPluginCallers).values({ activityId, companyId, ...caller });
  await tx.delete(activityPluginCallers).where(and(eq(activityPluginCallers.companyId, companyId), sql`${activityPluginCallers.activityId} in ${rows(mayGo(companyId))
    .orderBy(sql`${activityLog.createdAt} desc`, activityLog.id).offset(ROWS_PER_AGENT)}`));
}

/**
 * Since when every such row of the agent is still there. Once half of the limit is used the oldest ones may have gone, also before HOLD_MS:
 * the rows left can only become fewer than half by getting that old themselves.
 */
export async function pluginCallersKeptSince(db: Db, { companyId, agentId }: { companyId: string; agentId: string }): Promise<Date> {
  const held = new Date(Date.now() - HOLD_MS);
  const [kept] = await db.select({ rows: sql<number>`count(*)::int`, oldest: sql`min(${activityLog.createdAt})`.mapWith(activityLog.createdAt) })
    .from(activityPluginCallers).innerJoin(activityLog, ofAgent(companyId, agentId)).where(and(eq(activityPluginCallers.companyId, companyId), mayGo(companyId)));
  return kept && kept.rows >= ROWS_PER_AGENT / 2 && kept.oldest > held ? kept.oldest : held;
}
