import { createHash } from "node:crypto";
import { agentWakeupRequests, heartbeatRuns, issueComments, issues, type Db } from "@paperclipai/db";
import { and, asc, desc, eq, inArray, isNull, sql } from "drizzle-orm";
import { currentConversationCommentCondition, isConversationReset } from "../../../services/agent-conversations.js";
import { undeliveredLegacyUserCommentIds } from "../../../services/queued-comment-delivery.js";
import { queuedCommentIdsFromWakePayload } from "../../../services/issue-queued-comment-queue.js";
import { firstTurnClaimedCommentIds } from "../../../services/native-runtime/first-turn-queued-input.js";
import { nativeSteeringReserved, pendingRoutedSteering } from "../../../services/native-runtime/native-steering-delivery.js";
import { QueuedCommentMutationError } from "../application/queued-comment-use-cases.js";
import { isAutomaticSteeringWake } from "../domain/policy.js";
import { parseObject } from "../domain/values.js";
import { WAKE_PLACE_CHANGED_AT, wakeDispatchOrder, wakeDispatchSlot } from "../dispatch-order.js";

export type ChatDispatchIssue = Pick<typeof issues.$inferSelect, "id" | "companyId" | "assigneeAgentId">
  & Partial<Pick<typeof issues.$inferSelect, "conversationAgentId" | "conversationUserId" | "conversationSessionGeneration" | "executionRunId">>;
type Executor = Db | Parameters<Parameters<Db["transaction"]>[0]>[0];
type Run = Pick<typeof heartbeatRuns.$inferSelect, "id" | "contextSnapshot"> & Partial<Pick<typeof heartbeatRuns.$inferSelect, "resultJson">>;

const groupPrefix = "chat-dispatch:";
export const isChatDispatchRevision = (revision?: string) => revision?.startsWith(groupPrefix) === true;

function groupWakeScope(issue: ChatDispatchIssue, agentId: string) {
  return and(eq(agentWakeupRequests.companyId, issue.companyId), eq(agentWakeupRequests.agentId, agentId),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issue.id}`,
    inArray(agentWakeupRequests.status, ["deferred_issue_execution", "queued"]));
}

async function readGroupRun(tx: Executor, issue: ChatDispatchIssue, agentId: string, lock: boolean) {
  const query = tx.select({ id: heartbeatRuns.id, status: heartbeatRuns.status,
    runtimeMode: heartbeatRuns.runtimeMode, runtimeModeResolvedAt: heartbeatRuns.runtimeModeResolvedAt,
    runnerProfileJson: heartbeatRuns.runnerProfileJson, contextSnapshot: heartbeatRuns.contextSnapshot,
    resultJson: sql<Run["resultJson"]>`jsonb_build_object(
      'nativeSteeringCommands', ${heartbeatRuns.resultJson}->'nativeSteeringCommands',
      'automaticSteeringSends', ${heartbeatRuns.resultJson}->'automaticSteeringSends',
      'queuedSteeringReservations', ${heartbeatRuns.resultJson}->'queuedSteeringReservations')`,
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, issue.companyId),
    eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.status, "running"),
    sql`coalesce(${heartbeatRuns.contextSnapshot}->>'issueId', ${heartbeatRuns.contextSnapshot}->>'taskId') = ${issue.id}`,
  )).orderBy(sql`(${heartbeatRuns.id} = ${issue.executionRunId ?? null}::uuid) desc nulls last`,
    desc(heartbeatRuns.createdAt), asc(heartbeatRuns.id)).limit(1);
  const [run] = await (lock ? query.for("no key update") : query);
  return run ?? null;
}

// Start at the dispatch head; a different kind of receipt is a barrier, not
// a hole we can sort through. A held/claimed head must not expose later slots.
export async function readChatDispatchGroup(tx: Executor, issue: ChatDispatchIssue, lockRun = false) {
  const agentId = issue.assigneeAgentId;
  if (!agentId || agentId !== issue.conversationAgentId || !issue.conversationUserId) return null;
  const rows = await tx.select({ wake: agentWakeupRequests, comment: issueComments, slot: wakeDispatchSlot })
    .from(agentWakeupRequests)
    .leftJoin(issueComments, and(eq(issueComments.companyId, issue.companyId), eq(issueComments.issueId, issue.id),
      sql`${agentWakeupRequests.idempotencyKey} = 'conversation-comment:' || ${issueComments.id}::text`,
      currentConversationCommentCondition(), isNull(issueComments.deletedAt)))
    .where(groupWakeScope(issue, agentId)).orderBy(...wakeDispatchOrder);
  if (rows.length < 2) return null;
  const run = await readGroupRun(tx, issue, agentId, lockRun);
  const members: Array<Omit<(typeof rows)[number], "comment"> & { comment: NonNullable<(typeof rows)[number]["comment"]> }> = [];
  const claimed = firstTurnClaimedCommentIds(run);
  for (const { wake, comment, slot } of rows) {
    const payload = wake.payload;
    // Normal admission records its own deferral reason; the original comment
    // reason lives in the wake context used by automatic steering.
    if (wake.status !== "deferred_issue_execution" || wake.runId ||
        !isAutomaticSteeringWake(wake.reason, parseObject(payload?._paperclipWakeContext), wake.source) ||
        wake.requestedByActorType !== "user" || !comment || comment.authorType !== "user" ||
        comment.authorUserId !== issue.conversationUserId || comment.authorUserId !== wake.requestedByActorId ||
        comment.createdByRunId || comment.conversationSessionGeneration != null || isConversationReset(comment.body) ||
        comment.chatDeliveryIntent?.mode === "interrupt" || claimed.has(comment.id) ||
        payload?.preDispatchInputOnly === true || payload?.executionWait || payload?.queuedCommentInterrupt || payload?.interactionId ||
        payload?.taskRetry || payload?.taskRetryRequestId || payload?.externalChatContinuation ||
        pendingRoutedSteering(run?.resultJson, wake.id, comment.id) || nativeSteeringReserved(run?.resultJson, wake.id, comment.id, payload) ||
        queuedCommentIdsFromWakePayload(payload).join() !== comment.id) break;
    members.push({ wake, comment, slot });
  }
  if (members.length < 2) return null;
  const undelivered = new Set(await undeliveredLegacyUserCommentIds(tx as Db, issue.companyId, issue.id,
    agentId, members.map(({ comment }) => comment.id)));
  const barrier = members.findIndex(({ comment }) => !undelivered.has(comment.id));
  if (barrier >= 0) members.splice(barrier);
  if (members.length < 2) return null;
  // Fork: what a person can change, and not the receipt's updatedAt: the server's own checks write that while the messages
  // wait, and a Send now would be refused though nobody changed anything.
  const revision = groupPrefix + createHash("sha256").update(JSON.stringify([
    issue.conversationSessionGeneration, run?.id,
    members.map(({ wake, comment, slot }) => [wake.id, wake.payload?.[WAKE_PLACE_CHANGED_AT], comment.id, comment.updatedAt, slot]),
  ])).digest("hex");
  return { members, revision, queueId: members[0].wake.id, activeRun: run };
}

/** Fork: the messages of a chat that still wait for its agent, in the order they go out, also those behind a head that goes
 * out alone or is held. Null when `listed`, what the queue names already, is all of them. */
export async function readChatWaitingCommentIds(tx: Executor, issue: ChatDispatchIssue, listed: readonly string[], claimed: ReadonlySet<string>) {
  const agentId = issue.assigneeAgentId;
  if (!agentId || agentId !== issue.conversationAgentId) return null;
  const rows = await tx.select({ payload: sql<Record<string, unknown>>`jsonb_build_object('_paperclipWakeContext',
      jsonb_build_object('wakeCommentIds', ${agentWakeupRequests.payload}->'_paperclipWakeContext'->'wakeCommentIds'))` })
    .from(agentWakeupRequests).where(groupWakeScope(issue, agentId)).orderBy(...wakeDispatchOrder);
  const ids = [...new Set(rows.flatMap(({ payload }) => queuedCommentIdsFromWakePayload(payload)))].filter(id => !claimed.has(id));
  const others = ids.filter(id => !listed.includes(id));
  const undelivered = others.length ? await undeliveredLegacyUserCommentIds(tx as Db, issue.companyId, issue.id, agentId, others) : [];
  if (!undelivered.length) return null;
  const waiting = new Set([...listed, ...undelivered]);
  return ids.filter(id => waiting.has(id));
}

// Call with the issue lock already held. Lock wake rows in identity order,
// then the run, and re-read before interpreting the caller's aggregate token.
export async function lockChatDispatchGroup(tx: Executor, issue: ChatDispatchIssue, target: {
  queueId: string; revision: string; targetRunId?: string;
}) {
  const stale = () => new QueuedCommentMutationError("queued_comment_revision_conflict", "The queued messages changed in another session");
  if (!issue.assigneeAgentId || issue.assigneeAgentId !== issue.conversationAgentId) throw stale();
  await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests)
    .where(groupWakeScope(issue, issue.assigneeAgentId)).orderBy(asc(agentWakeupRequests.id)).for("update");
  const group = await readChatDispatchGroup(tx, issue, true);
  if (!group || target.revision !== group.revision || target.queueId !== group.queueId ||
      (target.targetRunId && target.targetRunId !== group.activeRun?.id)) throw stale();
  return group;
}
