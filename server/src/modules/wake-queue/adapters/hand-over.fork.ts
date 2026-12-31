import { agentWakeupRequests as wakes, issueComments, type Db } from "@paperclipai/db";
import { and, asc, eq, inArray, isNotNull, isNull, sql } from "drizzle-orm";
import { DEFERRED_WAKE_CONTEXT_KEY, HANDED_ON_FOR, KEPT_FOR_NEXT_HOLDER, queuedCommentIdsFromWakePayload, withQueuedCommentIdsInWakePayload } from "../../../lib/queued-comment-context.js";
import { notifyDeferredExecutionWork } from "../../../services/deferred-execution-notifications.js";
import { deliveredQueuedCommentIds } from "../../../services/queued-comment-delivery.js";

const HANDED_OVER = "The task was handed on before this start began. What a person had written waits for the new holder.";

/** Under the task lock, pass on only the requests a turn gave back with uncopied files. Never revive
 * an ordinary cancellation or carry the former holder's authority into the new holder's turn. */
export async function handOverWaitingStarts(tx: Db, input: { companyId: string; issueId: string; toAgentId: string; onlyWakeIds: string[] }) {
  const { companyId, issueId, toAgentId } = input;
  const waiting = await tx.select().from(wakes).where(and(eq(wakes.companyId, companyId), inArray(wakes.id, input.onlyWakeIds),
    eq(wakes.status, "cancelled"), eq(wakes.error, KEPT_FOR_NEXT_HOLDER), sql`${wakes.payload}->>'issueId' = ${issueId}`,
    sql`${wakes.payload}->>'steeredWakeReleasedFromRun' is not null`, sql`coalesce(${wakes.idempotencyKey}, '') !~ '^(chat-inbound|interaction-pending):'`))
    .orderBy(asc(wakes.id)).for("update");
  if (!waiting.length) return;
  const ids = new Set<string>();
  for (const wake of waiting) {
    const commentIds = queuedCommentIdsFromWakePayload(wake.payload);
    const delivered = await deliveredQueuedCommentIds(tx, { companyId, issueId, agentId: wake.agentId, commentIds });
    for (const id of commentIds) if (!delivered.has(id)) ids.add(id);
  }
  const comments = await tx.select({ id: issueComments.id, author: issueComments.authorUserId }).from(issueComments).where(and(
    eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId), inArray(issueComments.id, [...ids]),
    eq(issueComments.authorType, "user"), isNotNull(issueComments.authorUserId), isNull(issueComments.createdByRunId), isNull(issueComments.deletedAt)))
    .orderBy(asc(issueComments.createdAt), asc(issueComments.id));
  await tx.update(wakes).set({ error: HANDED_OVER, updatedAt: new Date() }).where(inArray(wakes.id, waiting.map(wake => wake.id)));
  const people = new Map<string, string[]>();
  for (const { id, author } of comments) if (author) {
    const said = people.get(author) ?? [];
    said.push(id);
    people.set(author, said);
  }
  for (const [person, said] of people) {
    const [request] = await tx.insert(wakes).values({ companyId, agentId: toAgentId, source: "automation", triggerDetail: "system", reason: "issue_commented",
      status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: person, requestedAt: sql`clock_timestamp()`,
      payload: withQueuedCommentIdsInWakePayload({ mutation: "comment", issueId, [HANDED_ON_FOR]: person, [DEFERRED_WAKE_CONTEXT_KEY]: {
        issueId, taskId: issueId, wakeReason: "issue_commented", source: "issue.comment", responsibleUserId: person, [HANDED_ON_FOR]: person } }, said),
    }).returning({ id: wakes.id });
    await notifyDeferredExecutionWork(tx, { companyId, requestId: request!.id });
  }
}
