import { and, eq, inArray, sql } from "drizzle-orm";
import { agentMessages as messages, heartbeatRunEvents, heartbeatRuns, nativeRunResults, type Db } from "@paperclipai/db";
import { conflict } from "../errors.js";
import { queuedCommentIdsFromRunContext } from "../lib/queued-comment-context.js";
import { failAgentMessageStart } from "./agent-message-state.js";
import { boundRunIssueIdSql } from "./run-task-binding.js";

type Reader = Pick<Db, "select">;
type Writer = Reader & Pick<Db, "update">;
type Finish = { issueId: string; agentId?: string | null; runId?: string | null };
const waiting = (issueId: string) => and(eq(messages.issueId, issueId), eq(messages.state, "waiting"));

// A wake, a steering acknowledgement and even entry into the conversation
// can all precede a finish that never gave this input to the model.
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
    steers: sql<Record<string, unknown> | null>`${heartbeatRuns.resultJson}->'queuedSteeringAcknowledgements'`,
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.agentId, agentId), sql`${boundRunIssueIdSql()} = ${issueId}`));
  if (!run) return ids;
  const context = run.context ?? {};
  const opening = context.firstTurnQueuedInput as { runId?: string; commentIds?: unknown } | undefined;
  const first = opening?.runId === runId && Array.isArray(opening.commentIds) ? opening.commentIds : [];
  const e = heartbeatRunEvents;
  const kind = sql<string | null>`${e.payload}#>>'{prpEvent,payload,kind}'`;
  const events = await tx.select({ type: e.eventType, kind,
    before: run.accepted ? sql<boolean>`${e.createdAt} < ${run.accepted}::timestamptz` : sql<boolean>`true`,
    turn: sql<string | null>`${e.payload}#>>'{prpEvent,turnId}'`,
    item: sql<string | null>`${e.payload}#>>'{prpEvent,itemId}'`,
  }).from(e).where(and(eq(e.runId, runId), eq(e.agentId, agentId),
    run.accepted ? sql`${e.createdAt} <= ${run.accepted}::timestamptz` : undefined,
    sql`(${e.eventType} = 'run.result.accepted' or (${e.sourceEventId} is not null and (
      (${e.eventType} = 'item.started' and ${kind} in ('userMessage', 'agentMessage', 'reasoning')) or
      (${e.eventType} = 'item.completed' and ${kind} = 'steering_acknowledgement'))))`)).orderBy(e.seq);
  const end = events.findIndex(event => event.type === "run.result.accepted");
  if (!run.accepted && end < 0) return ids;

  // Walk backwards: only a *new* provider output item in the same turn
  // proves a step after an input. Never match an unnamed item by position.
  const stepped = new Set<string>();
  const steered = new Set(Object.keys(run.steers ?? {}));
  for (let i = (end < 0 ? events.length : end) - 1; i >= 0; i--) {
    const { turn, item, kind, before } = events[i]!;
    // Without an acceptance sequence, equal timestamps do not establish order.
    if (!turn || !item || (end < 0 && !before)) continue;
    if (kind === "agentMessage" || kind === "reasoning") {
      if (!item.endsWith(":stopped")) stepped.add(turn);
    } else if (kind === "steering_acknowledgement" && item.startsWith(`${turn}:steer:`)) {
      steered.add(item.slice(`${turn}:steer:`.length));
    } else if (kind === "userMessage" && item.startsWith(`${turn}:input:`)) {
      const id = item.slice(`${turn}:input:`.length);
      if (!id || id === "opening") continue;
      steered.add(id);
      if (stepped.has(turn)) ids.add(id);
    }
  }
  // Opening input is already bound to this run. It still requires a model
  // step. A late steer cannot use a copied queue binding as opening proof.
  if (stepped.size) for (const id of [context.wakeCommentId, context.commentId, ...queuedCommentIdsFromRunContext(context), ...first]) {
    if (typeof id === "string" && !steered.has(id)) ids.add(id);
  }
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
  await tx.update(messages).set({ receiverAgentId, runId: null, reason: null, dueAt: new Date() })
    .where(and(waiting(issueId), sql`${messages.receiverAgentId} is distinct from ${receiverAgentId}::uuid`));
}

export async function settleAgentMessageRun(tx: Writer, finish: Finish & { runId: string; status: string }) {
  const success = finish.status === "succeeded";
  if (!success && !["failed", "timed_out", "cancelled", "interrupted"].includes(finish.status)) return;
  const rows = await pending(tx, finish);
  const read = rows.filter(row => row.supplied && success).map(row => row.id);
  if (read.length) await tx.update(messages).set({ state: "read", runId: finish.runId, reason: null, dueAt: null })
    .where(and(waiting(finish.issueId), inArray(messages.commentId, read)));
  for (const row of rows) {
    if (row.runId !== finish.runId) continue;
    if (!success) await failAgentMessageStart(tx, row.id, finish.runId);
    else if (!row.supplied) {
      // A successful turn cut short after handoff is not a failed start.
      await tx.update(messages).set({ runId: null, dueAt: new Date(), reason: null })
        .where(and(waiting(finish.issueId), eq(messages.commentId, row.id), eq(messages.runId, finish.runId)));
    }
  }
}
