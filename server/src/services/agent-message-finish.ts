import { and, eq, inArray, sql, type SQL } from "drizzle-orm";
import { agentMessages as messages, heartbeatRunEvents, heartbeatRuns, nativeRunResults, type Db } from "@paperclipai/db";
import { conflict } from "../errors.js";
import { queuedCommentIdsFromRunContext } from "../lib/queued-comment-context.js";
import { failAgentMessageStart } from "./agent-message-state.js";
import { boundRunIssueIdSql } from "./run-task-binding.js";

type Reader = Pick<Db, "select">;
type Writer = Reader & Pick<Db, "update">;
type Finish = { issueId: string; agentId?: string | null; runId?: string | null };
const waiting = (issueId: string) => and(eq(messages.issueId, issueId), eq(messages.state, "waiting"));

/**
 * A provider that names no message on its user items (`<turn>:input:<message>`) still records one for each message that
 * enters the conversation, in the order in which it had acknowledged them. The first item of a turn is the turn's own input.
 * An acknowledgement alone says that the provider has the message, not that the model was given it; nor does a completed turn.
 */
async function enteredUnnamed(tx: Reader, runId: string, until: SQL | undefined, items: Array<{ seq: number; turn: string | null }>) {
  const entered = new Map<string, number>();
  for (const { turn } of items) if (turn) entered.set(turn, (entered.get(turn) ?? -1) + 1);
  if (![...entered.values()].some(count => count > 0)) return [];
  const e = heartbeatRunEvents;
  const acknowledged = await tx.select({ turn: sql<string | null>`${e.payload}->'prpEvent'->>'turnId'`, item: sql<string | null>`${e.payload}->'prpEvent'->>'itemId'` })
    .from(e).where(and(eq(e.runId, runId), until, sql`${e.eventType} = 'item.completed'`, sql`${e.sourceEventId} is not null`,
      sql`${e.payload}#>>'{prpEvent,payload,kind}' = 'steering_acknowledgement'`)).orderBy(e.seq);
  const ids = new Set<string>();
  const seen = new Set<string>();
  for (const { turn, item } of acknowledged) {
    const id = item?.split(":steer:")[1];
    if (!turn || !id || seen.has(id)) continue;
    seen.add(id);
    const left = entered.get(turn) ?? 0;
    if (left > 0) { ids.add(id); entered.set(turn, left - 1); }
  }
  return [...ids];
}

// A wake that merely waited behind this run is not its input. Opening input
// belongs to the run; in-turn input needs a provider event before its finish.
export async function inputForRun(tx: Reader, { issueId, agentId, runId }: Finish) {
  const ids = new Set<string>();
  if (!runId || !agentId) return ids;
  const snapshot = heartbeatRuns.contextSnapshot;
  const [run] = await tx.select({ context: sql<Record<string, unknown>>`jsonb_build_object(
      'wakeCommentId', ${snapshot}->'wakeCommentId', 'wakeCommentIds', ${snapshot}->'wakeCommentIds',
      'commentId', ${snapshot}->'commentId', 'firstTurnQueuedInput', ${snapshot}->'firstTurnQueuedInput')`,
    accepted: sql<string | null>`(select min(created_at) from ${nativeRunResults}
      where run_id = ${runId} and schema_status = 'accepted')`,
    releases: sql<Record<string, unknown> | null>`${heartbeatRuns.resultJson}->'steeredWakeReleases'`,
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.agentId, agentId), sql`${boundRunIssueIdSql()} = ${issueId}`));
  if (!run) return ids;
  const context = run.context ?? {};
  const opening = context.firstTurnQueuedInput as { runId?: string; commentIds?: unknown } | undefined;
  const first = opening?.runId === runId && Array.isArray(opening.commentIds) ? opening.commentIds : [];
  for (const id of [context.wakeCommentId, context.commentId, ...queuedCommentIdsFromRunContext(context), ...first]) {
    if (typeof id === "string") ids.add(id);
  }
  const e = heartbeatRunEvents;
  const beforeFinish = run.accepted ? sql`${e.createdAt} <= ${run.accepted}::timestamptz` : undefined;
  const events = await tx.select({ seq: e.seq, type: e.eventType, item: sql<string | null>`${e.payload}->'prpEvent'->>'itemId'`,
    turn: sql<string | null>`${e.payload}->'prpEvent'->>'turnId'` })
    .from(e).where(and(eq(e.runId, runId), beforeFinish,
      sql`(${e.eventType} = 'run.result.accepted' or
      (${e.sourceEventId} is not null and ${e.eventType} = 'item.started'
        and ${e.payload}#>>'{prpEvent,payload,kind}' = 'userMessage'))`)).orderBy(e.seq);
  const finish = events.find(event => event.type === "run.result.accepted");
  const items = events.filter(event => event.type === "item.started" && (!finish || event.seq < finish.seq));
  const named = items.flatMap(event => event.item?.split(":input:")[1] ?? []);
  for (const id of named.length ? named
    : await enteredUnnamed(tx, runId, finish ? sql`${e.seq} < ${finish.seq}` : beforeFinish, items)) ids.add(id);
  for (const id of Object.keys(run.releases ?? {})) ids.delete(id);
  return ids;
}

async function pending(tx: Reader, finish: Finish) {
  const rows = await tx.select({ id: messages.commentId, receiver: messages.receiverAgentId,
    sender: messages.senderAgentId, runId: messages.runId,
    late: finish.runId ? sql<boolean>`exists(select 1 from ${nativeRunResults} accepted
      where accepted.run_id = ${finish.runId} and accepted.schema_status = 'accepted'
      and accepted.created_at < agent_messages.created_at)` : sql<boolean>`false`,
  }).from(messages).where(waiting(finish.issueId));
  const ids = rows.length ? await inputForRun(tx, finish) : new Set<string>();
  return rows.map(row => ({ ...row, supplied: !row.late && row.receiver === finish.agentId && ids.has(row.id) }));
}

export async function hasUnreadAgentMessage(tx: Reader, finish: Finish) {
  return (await pending(tx, finish)).some(row => !row.supplied && row.sender !== finish.agentId);
}

// Caller holds the task lock. This never visits a sender's task or runs a wake.
export async function markMessageBoundary(tx: Writer, finish: Finish & { status: string; person?: boolean }) {
  if (finish.status === "cancelled" || (finish.status === "done" && finish.person)) {
    await tx.update(messages).set({ state: "returned", dueAt: new Date(),
      reason: finish.status === "cancelled" ? "cancelled" : "person_done" }).where(waiting(finish.issueId));
    return;
  }
  if (finish.status !== "done") return;
  const rows = await pending(tx, finish);
  const unread = rows.filter(row => !row.supplied && row.sender !== finish.agentId);
  if (unread.length) throw conflict("Unread requests must reach the assignee before this task can finish.", {
    code: "unread_agent_requests", commentIds: unread.map(row => row.id),
  });
  if (!rows.length) return;
  // The successful run end, not a status PATCH in the middle of a run, is the read receipt.
  const supplied = rows.filter(row => row.supplied).map(row => row.id);
  if (supplied.length) await tx.update(messages).set({ runId: finish.runId })
    .where(and(waiting(finish.issueId), inArray(messages.commentId, supplied)));
  if (finish.agentId) await tx.update(messages).set({ state: "withdrawn", dueAt: null, reason: "sender_done" })
    .where(and(waiting(finish.issueId), eq(messages.senderAgentId, finish.agentId)));
}

export async function moveWaitingMessages(tx: Writer, issueId: string, receiverAgentId: string | null) {
  await tx.update(messages).set({ receiverAgentId, runId: null, reason: null, dueAt: new Date() }).where(waiting(issueId));
}

export async function settleAgentMessageRun(tx: Writer, finish: Finish & { runId: string; status: string }) {
  const success = finish.status === "succeeded";
  if (!success && !["failed", "timed_out", "cancelled", "interrupted"].includes(finish.status)) return;
  const rows = await pending(tx, finish);
  const read = rows.filter(row => row.supplied && success).map(row => row.id);
  if (read.length) await tx.update(messages).set({ state: "read", runId: finish.runId, reason: null, dueAt: null })
    .where(and(waiting(finish.issueId), inArray(messages.commentId, read)));
  for (const row of rows) {
    if (row.runId === finish.runId && !(success && row.supplied)) await failAgentMessageStart(tx, row.id, finish.runId);
  }
}
