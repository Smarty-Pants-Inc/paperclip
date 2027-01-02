// Fork: whatever keeps a whole conversation loses it when content is deleted: its saves (in object storage and in this server's own folder; with
// local storage only the folder has them), the Runner's journal in the database, and the history store. A save is one sealed file of all turns so far,
// so no single turn can be taken out of it: the conversation is over, and the next message begins a new one.
//
// The deletion queues one "conversation" row for each run whose content it deletes (run-copies.ts). The deletion worker clears it
// (stored-object-deletion.ts), waits while the conversation is still at work, and says "completed" only when nothing is left (content-deletion.ts).
// Like every trace it waits while deletion is switched off (content-deletion-policy.ts).
//
// Not reached from here: what the agent itself wrote down (its work folder stays), older saves that the provider made of its computer's disk, the folder of
// another server with a disk of its own, and backups of the database.
import { readFile, readdir } from "node:fs/promises";
import { join } from "node:path";
import { and, desc, eq, exists, inArray, isNotNull, isNull, or, sql } from "drizzle-orm";
import { alias } from "drizzle-orm/pg-core";
import { agentTaskSessions, environmentLeases, heartbeatRuns, nativeHarnessBackups, nativeRunFinalizations, nativeRunnerCheckpoints, storedObjectDeletions, type Db } from "@paperclipai/db";
import { logger } from "../../middleware/logger.js";
import type { StorageService } from "../../storage/types.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../delivery-work-notifications.js";
import { connectionContentDeletionDisabled } from "../tool-access/connections/content-deletion-policy.js";
import { SANDBOX_ALLOCATION_HOLDER_STATUSES } from "../sandbox-stop-and-retain.js";
import { settledRunSql } from "../tool-access/connections/tool-invocation-liveness.js";
import { clearAgentComputers, type AgentComputers } from "./conversation-computers.fork.js";
import { canFollow, conversationHoldsDeletedContent, firstDeletedTurnIn, oldestSourceSql, other, removeConversationCopies } from "./conversation-copies.fork.js";
import { historyStoreIsOn } from "./history-step-back.fork.js";
import { removeNativeHarnessBackup } from "./native-harness-backup-cleanup.js";
import { nativeHarnessStateBase } from "./native-harness-backup-stamp.js";

/** A save has this long to arrive whole (native-harness-backup-storage.ts, NATIVE_HARNESS_PERSIST_MAX_MS). After that nobody is writing it any more. */
const SAVE_ARRIVES_WITHIN = sql`interval '30 minutes'`;

const own = alias(heartbeatRuns, "own"); // As oldestSourceSql calls it.

/** In the transaction that deletes this run's content. `again`: something of it was stored afterwards, and a row that is being worked on may not have seen it. */
export async function forgetWholeConversation(tx: Pick<Db, "execute">, companyId: string, runId: string, again = false): Promise<boolean> {
  const queued = await tx.execute(sql`insert into ${storedObjectDeletions} (company_id, kind, object_key) select ${heartbeatRuns.companyId}, 'conversation', ${heartbeatRuns.id}::text
    from ${heartbeatRuns} where ${heartbeatRuns.companyId} = ${companyId} and ${heartbeatRuns.id} = ${runId} and ${heartbeatRuns.nativeSessionId} is not null
      and (${again} or not exists (select 1 from ${storedObjectDeletions} queued where queued.company_id = ${companyId} and queued.kind = 'conversation' and queued.object_key = ${runId}))
    returning id`);
  return queued.length > 0;
}

/** The next message must not go on with a conversation that holds deleted content, also when a turn of it was at work during the deletion. */
export const mayNotGoOn = async (db: Pick<Db, "select">, run: Parameters<typeof conversationHoldsDeletedContent>[1]) =>
  !connectionContentDeletionDisabled() && conversationHoldsDeletedContent(db, run);

/**
 * Clears what a "conversation" row stands for, and with it every other one queued for the same agent and task. It concerns each conversation that this agent
 * had there when the content was deleted, with its turns from the first deleted one on: a later conversation can have been given the earlier one to read.
 * Another agent is never given it. Earlier turns stay, and so does what began after the deletion. It throws while something is still at work or can't be
 * reached. Nothing is cleared before all of that is known: whoever still holds the conversation needs it whole to close it. Every step may be done again.
 */
export async function clearWholeConversation(db: Db, { storage, computers }: { storage: () => StorageService; computers?: AgentComputers },
  companyId: string, runId: string, signal: AbortSignal): Promise<void> {
  const queued = and(eq(storedObjectDeletions.companyId, companyId), eq(storedObjectDeletions.kind, "conversation"));
  const [task] = await db.select({ agentId: heartbeatRuns.agentId, issueId: heartbeatRuns.nativeIssueId, sessionId: heartbeatRuns.nativeSessionId }).from(heartbeatRuns)
    .innerJoin(storedObjectDeletions, and(queued, eq(storedObjectDeletions.objectKey, sql`${heartbeatRuns.id}::text`)))
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
  if (!task?.sessionId) return; // Cleared with another turn of its task.
  const seen = (await db.select({ id: storedObjectDeletions.id }).from(storedObjectDeletions).where(queued)).map(row => row.id);
  await noStartOnItsWay(db, companyId, task);
  // The rule of the copies (conversation-copies.fork.ts): what a conversation holds reaches back to its own start, or to that of the one it was given to read.
  const ofTask = (run: typeof heartbeatRuns | typeof other | typeof own) => and(eq(run.companyId, companyId), eq(run.agentId, task.agentId), or(eq(run.nativeSessionId, task.sessionId!), task.issueId ? eq(run.nativeIssueId, task.issueId) : undefined));
  const held = db.select({ session: own.nativeSessionId, since: oldestSourceSql.as("since") }).from(own).where(and(ofTask(own), isNotNull(own.nativeSessionId)))
    .groupBy(own.nativeSessionId).as("held");
  const runs = await db.select({ id: heartbeatRuns.id, sessionId: heartbeatRuns.nativeSessionId, settled: sql<boolean>`${settledRunSql(sql`${heartbeatRuns.id}`)}` })
    .from(heartbeatRuns).innerJoin(held, eq(held.session, heartbeatRuns.nativeSessionId)).where(and(ofTask(heartbeatRuns), exists(db.select({ id: other.id }).from(other)
      .innerJoin(storedObjectDeletions, and(queued, eq(storedObjectDeletions.objectKey, sql`${other.id}::text`)))
      .where(and(ofTask(other), canFollow(other, heartbeatRuns), sql`coalesce((${other.resultJson}->>'contentDeletedAt')::timestamptz, now()) >= ${held.since}`)))));
  const ids = await clearTurns(db, { storage, computers }, companyId, runs, signal, true);
  // Only what was queued at the beginning: a save that was stored meanwhile has a row of its own.
  await db.delete(storedObjectDeletions).where(and(inArray(storedObjectDeletions.id, seen), inArray(storedObjectDeletions.objectKey, ids)));
}

/**
 * Clears what this server keeps of ONE conversation, all its turns, whatever the switch says: its saves, folder and journal, the copies of its interrupted
 * turns, and its folder in the agent's computer. Nothing in the product calls it: it is for a removal that the owner has allowed in writing for exactly this
 * conversation. Every other conversation stays, also a later one that was given this one to read (`paperclipConversationSource` in its run's context):
 * that needs a word of its own. NOT touched: what the database has of its runs, and, unless `historyStore` is true, the history store. With it, it throws
 * as long as that store doesn't say that nothing of these turns is left there. The same checks as above keep it off a conversation in use. It may be called
 * again. It finds everything through the runs' rows and the input in them: call it BEFORE those are emptied, or it finds nothing and says nothing.
 */
export async function clearOneConversation(db: Db, deps: { storage: () => StorageService; computers?: AgentComputers },
  { companyId, sessionId, historyStore = false }: { companyId: string; sessionId: string; historyStore?: boolean }, signal: AbortSignal): Promise<void> {
  const runs = await db.select({ id: heartbeatRuns.id, agentId: heartbeatRuns.agentId, issueId: heartbeatRuns.nativeIssueId, sessionId: heartbeatRuns.nativeSessionId,
    settled: sql<boolean>`${settledRunSql(sql`${heartbeatRuns.id}`)}` }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.nativeSessionId, sessionId)));
  if (runs.length === 0) throw new Error("conversation_unknown");
  await noStartOnItsWay(db, companyId, runs[0]!);
  const ids = await clearTurns(db, deps, companyId, runs, signal, historyStore);
  await removeConversationCopies(db, deps.storage(), companyId, ids, signal);
}

/** A start reads which conversation it goes on with long before it is bound to it. One that read it before the deletion can still be on its way there. */
async function noStartOnItsWay(db: Db, companyId: string, task: { agentId: string; issueId: string | null }) {
  const [starting] = task.issueId ? await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, task.agentId),
    eq(heartbeatRuns.issueId, task.issueId), eq(heartbeatRuns.status, "running"), isNull(heartbeatRuns.nativeSessionId))).limit(1) : [];
  if (starting) throw new Error("conversation_in_use");
}

/** Clears these turns from everything that keeps a whole conversation, and says which they were. */
async function clearTurns(db: Db, { storage, computers }: { storage: () => StorageService; computers?: AgentComputers }, companyId: string,
  runs: { id: string; sessionId: string | null; settled: boolean }[], signal: AbortSignal, historyStore: boolean): Promise<string[]> {
  if (runs.some(run => !run.settled)) throw new Error("conversation_in_use");
  const ids = runs.map(run => run.id), sessions = [...new Set(runs.map(run => run.sessionId!))];

  // A conversation's folder, and its place in object storage, are named by what the conversation is bound to.
  const [{ parseNativeExecutionInput }, { nativeSessionScopeDigest, nativeSessionScopeDigestIsBusy }] = await Promise.all([
    import("../../vendor/paperclip-runner/index.js"), import("./native-session-executor.js")]);
  const scopes = new Set<string>();
  for (let page = 0; page < ids.length; page += 25) { // An input can be large.
    for (const { execution } of await db.select({ execution: sql<unknown>`${heartbeatRuns.runnerProfileJson}->'nativeExecutionInput'` }).from(heartbeatRuns)
      .where(inArray(heartbeatRuns.id, ids.slice(page, page + 25)))) {
      if (!execution) continue; // A run that never got that far: no input, no folder.
      try { scopes.add(nativeSessionScopeDigest(parseNativeExecutionInput(execution))); } catch { throw new Error("conversation_folder_unknown"); }
    }
  }
  const stamp = sql`${environmentLeases.metadata}->'nativeHarnessBackup'`;
  for (const { scope } of await db.select({ scope: sql<string>`${stamp}->>'sessionScopeSha256'` }).from(environmentLeases).where(and(eq(environmentLeases.companyId, companyId),
    inArray(environmentLeases.heartbeatRunId, ids), inArray(sql<string>`${stamp}->>'normalizedSessionId'`, sessions)))) if (/^[0-9a-f]{64}$/.test(scope)) scopes.add(scope);
  if ([...scopes].some(nativeSessionScopeDigestIsBusy)) throw new Error("conversation_in_use");
  const saves = scopes.size === 0 ? [] : await db.select({ id: nativeHarnessBackups.id, scope: nativeHarnessBackups.scopeDigest,
    arriving: sql<boolean>`${nativeHarnessBackups.status} = 'pending' and ${nativeHarnessBackups.createdAt} > now() - ${SAVE_ARRIVES_WITHIN}` })
    .from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.companyId, companyId), inArray(nativeHarnessBackups.runId, ids), inArray(nativeHarnessBackups.scopeDigest, [...scopes])));
  if (saves.some(save => save.arriving)) throw new Error("conversation_in_use");
  // Another server can hold the session open between two turns, or be closing it for the next conversation in the same computer. Here only a lease of that
  // computer says so, whoever has it now.
  const used = alias(environmentLeases, "used");
  const [open] = await db.select({ id: environmentLeases.id }).from(environmentLeases).innerJoin(used, and(eq(used.companyId, companyId), inArray(used.heartbeatRunId, ids),
    eq(used.providerLeaseId, environmentLeases.providerLeaseId))).where(and(eq(environmentLeases.companyId, companyId),
    inArray(environmentLeases.status, [...SANDBOX_ALLOCATION_HOLDER_STATUSES]))).limit(1);
  if (open) throw new Error("agent_computer_in_use");

  if (scopes.size > 0) {
    for (const { id, scope } of saves) {
      signal.throwIfAborted();
      await storage().deleteObject(companyId, `${companyId}/native-harness-backups/${scope}/${id}.pchn`, { signal, allVersions: true });
      await db.delete(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.companyId, companyId), eq(nativeHarnessBackups.id, id)));
    }
    const base = nativeHarnessStateBase(), quarantine = join(base, "quarantine");
    const setAside = (await readdir(quarantine).catch((error: NodeJS.ErrnoException) => { if (error.code === "ENOENT") return [] as string[]; throw error; }))
      .filter(name => scopes.has(name.slice(0, 64)) && name[64] === ".");
    for (const folder of [...[...scopes].map(scope => join(base, scope)), ...setAside.map(name => join(quarantine, name))]) await removeNativeHarnessBackup(folder);
  }
  signal.throwIfAborted();
  await db.transaction(async tx => {
    // As when old journals expire: whoever still held one of them can't write it again.
    await tx.update(nativeRunFinalizations).set({ controllerGeneration: sql`${nativeRunFinalizations.controllerGeneration} + 1` }).where(and(inArray(nativeRunFinalizations.runId, ids),
      sql`exists (select 1 from ${nativeRunnerCheckpoints} journal where journal.run_id = ${nativeRunFinalizations.runId})`));
    await tx.delete(nativeRunnerCheckpoints).where(and(eq(nativeRunnerCheckpoints.companyId, companyId), inArray(nativeRunnerCheckpoints.runId, ids)));
    await tx.delete(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, companyId), inArray(sql<string>`${agentTaskSessions.sessionParamsJson}->>'sessionId'`, sessions)));
  });
  if (historyStore) await deleteFromHistoryStore(db, companyId, ids, signal);
  await clearAgentComputers(db, computers, companyId, ids, sessions, signal);
  return ids;
}

/**
 * The history store has its own server and its own key for deleting, on this server only. Where a conversation was sent to a store that this server may not
 * delete from, this fails, and so does the deletion: it never says "completed" for words that are still there.
 */
async function deleteFromHistoryStore(db: Db, companyId: string, runIds: string[], signal: AbortSignal): Promise<void> {
  const token = process.env.PAPERCLIP_PI_HISTORY_DELETER_TOKEN, writer = process.env.PAPERCLIP_PI_HISTORY_WRITER_URL;
  if (!token || !writer) {
    if (await historyStoreIsOn(db, and(eq(environmentLeases.companyId, companyId), inArray(environmentLeases.heartbeatRunId, runIds)))) throw new Error("history_store_deletion_not_set_up");
    return;
  }
  const origin = new URL(writer);
  if (origin.protocol !== "https:" || origin.username || origin.password) throw new Error("history_store_url_invalid");
  for (const runId of runIds) {
    const response = await fetch(new URL(`/v1/run/${runId}`, origin), { method: "DELETE", redirect: "error", cache: "no-store",
      signal: AbortSignal.any([signal, AbortSignal.timeout(60_000)]), headers: { Authorization: `Bearer ${token}` } });
    await response.body?.cancel();
    // 204 is said only when nothing of this run is left there, also if there never was anything.
    if (response.status !== 204) throw new Error(`history_store_deletion_refused_${response.status}`);
  }
}

/** A save has just been stored. If its conversation lost content while it lasted, the save goes again, by the same queue. It never fails the save itself. */
export async function dropSaveOfDeletedContent(db: Db, companyId: string, savedRoot: string): Promise<void> {
  if (connectionContentDeletionDisabled()) return;
  try {
    const { normalizedSessionId } = JSON.parse(await readFile(join(savedRoot, "manifest.json"), "utf8")) as { normalizedSessionId: string };
    const [last] = await db.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId, nativeIssueId: heartbeatRuns.nativeIssueId,
      nativeSessionId: heartbeatRuns.nativeSessionId }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.nativeSessionId, normalizedSessionId)))
      .orderBy(desc(sql`coalesce(${heartbeatRuns.startedAt}, ${heartbeatRuns.createdAt})`), desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
    const deleted = last && await firstDeletedTurnIn(db, last);
    if (!deleted) return;
    await db.transaction(async tx => {
      if (await forgetWholeConversation(tx as unknown as Db, companyId, deleted, true)) await notifyDeliveryWork(tx as unknown as Db, DELIVERY_QUEUES.toolConnectionContentDeletion);
    });
  } catch (error) {
    logger.error({ err: error, companyId }, "could not look whether a saved conversation holds deleted content");
  }
}
