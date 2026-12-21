import { and, eq } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, issueComments, issues, type Db } from "@paperclipai/db";

/**
 * Whether a run was started by the person's own message in the person's own chat with this agent, and by nothing else.
 *
 * It reads four records the server already keeps: the run, the wake requests that started or joined it, the comments
 * they name, and the chat. All six tests must hold:
 *
 * 1. The chat: the run's task belongs to the company and is the chat of this agent with this person.
 * 2. The run has a recorded start (`wakeup_request_id`).
 * 3. The initiating request is the person's chat message: on demand, `issue_commented`, requested by that user, for
 *    the chat, with the key `conversation-comment:<comment id>`.
 * 4. The message is the person's, written by them: a direct human comment on the chat, by the server's own definition
 *    (no author agent, no derived agent, no creating run, author type user or empty, no outside chat channel).
 * 5. Nothing else joined the run: every other wake request with this run's id passes tests 3 and 4 too.
 * 6. The run's context agrees: every comment id the run was woken for is one of the verified messages.
 *
 * A run whose person came from the company's default is never the person's own. Missing evidence refuses. The result
 * names the message that started the run; callers record its id, never its text.
 */

export type PersonMessageOriginCode = "origin_not_person" | "origin_mixed" | "origin_unproven";

export type PersonMessageOriginResult =
  | { ok: true; issueId: string; originCommentId: string; verifiedCommentIds: string[] }
  | { ok: false; code: PersonMessageOriginCode; message: string };

const ORIGIN_MESSAGES: Record<PersonMessageOriginCode, string> = {
  origin_not_person:
    "This run was not started by the person's own message in their chat with this agent (a routine, a monitor, a "
    + "continuation, an assignment, another agent's comment, or a task that is not their chat).",
  origin_mixed: "The person's message was joined in this run by input the person did not write.",
  origin_unproven: "The server cannot prove which message started this run.",
};

function refuse(code: PersonMessageOriginCode): PersonMessageOriginResult {
  return { ok: false, code, message: ORIGIN_MESSAGES[code] };
}

function readString(value: unknown): string | null {
  return typeof value === "string" && value.trim() ? value.trim() : null;
}

function readObject(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
}

type WakeRow = {
  id: string;
  source: string;
  reason: string | null;
  requestedByActorType: string | null;
  requestedByActorId: string | null;
  idempotencyKey: string | null;
  payload: Record<string, unknown> | null;
};

/** Test 3 on one wake request: its comment id when it is this person's chat message for this chat, else null. */
function chatMessageCommentId(row: WakeRow, personUserId: string, issueId: string): string | null {
  const payload = readObject(row.payload);
  const commentId = readString(payload.commentId);
  if (row.source !== "on_demand" || row.reason !== "issue_commented") return null;
  if (row.requestedByActorType !== "user" || row.requestedByActorId !== personUserId) return null;
  if (readString(payload.issueId) !== issueId || !commentId) return null;
  if (row.idempotencyKey !== `conversation-comment:${commentId}`) return null;
  return commentId;
}

export async function evaluatePersonMessageOrigin(
  db: Db,
  input: { companyId: string; agentId: string; runId: string; personUserId: string },
): Promise<PersonMessageOriginResult> {
  const [run] = await db
    .select({
      id: heartbeatRuns.id,
      issueId: heartbeatRuns.issueId,
      wakeupRequestId: heartbeatRuns.wakeupRequestId,
      contextSnapshot: heartbeatRuns.contextSnapshot,
    })
    .from(heartbeatRuns)
    .where(and(
      eq(heartbeatRuns.id, input.runId),
      eq(heartbeatRuns.companyId, input.companyId),
      eq(heartbeatRuns.agentId, input.agentId),
    ))
    .limit(1);
  if (!run) return refuse("origin_unproven");
  const context = readObject(run.contextSnapshot);
  if (readString(context.executionIdentityCause) === "company_default") return refuse("origin_not_person");

  const issueId = run.issueId ?? readString(context.issueId);
  if (!issueId) return refuse("origin_unproven");
  const contextIssueId = readString(context.issueId);
  if (contextIssueId && contextIssueId !== issueId) return refuse("origin_mixed");

  // Test 1: the chat.
  const [chat] = await db
    .select({ conversationAgentId: issues.conversationAgentId, conversationUserId: issues.conversationUserId })
    .from(issues)
    .where(and(eq(issues.id, issueId), eq(issues.companyId, input.companyId)))
    .limit(1);
  if (!chat) return refuse("origin_unproven");
  if (chat.conversationAgentId !== input.agentId || chat.conversationUserId !== input.personUserId) {
    return refuse("origin_not_person");
  }

  // Test 2: a recorded start.
  if (!run.wakeupRequestId) return refuse("origin_unproven");

  const wakeColumns = {
    id: agentWakeupRequests.id,
    source: agentWakeupRequests.source,
    reason: agentWakeupRequests.reason,
    requestedByActorType: agentWakeupRequests.requestedByActorType,
    requestedByActorId: agentWakeupRequests.requestedByActorId,
    idempotencyKey: agentWakeupRequests.idempotencyKey,
    payload: agentWakeupRequests.payload,
  };
  const [initiating] = await db
    .select(wakeColumns)
    .from(agentWakeupRequests)
    .where(and(
      eq(agentWakeupRequests.id, run.wakeupRequestId),
      eq(agentWakeupRequests.companyId, input.companyId),
      eq(agentWakeupRequests.agentId, input.agentId),
      eq(agentWakeupRequests.runId, run.id),
    ))
    .limit(1);
  if (!initiating) return refuse("origin_unproven");

  // Test 3: the initiating request is the person's chat message.
  const originCommentId = chatMessageCommentId(initiating, input.personUserId, issueId);
  if (!originCommentId) return refuse("origin_not_person");

  async function directHumanComment(commentId: string) {
    const [comment] = await db
      .select({
        authorUserId: issueComments.authorUserId,
        authorAgentId: issueComments.authorAgentId,
        derivedAuthorAgentId: issueComments.derivedAuthorAgentId,
        createdByRunId: issueComments.createdByRunId,
        authorType: issueComments.authorType,
        metadata: issueComments.metadata,
      })
      .from(issueComments)
      .where(and(
        eq(issueComments.id, commentId),
        eq(issueComments.companyId, input.companyId),
        eq(issueComments.issueId, issueId!),
      ))
      .limit(1);
    if (!comment) return "missing" as const;
    const sourceChannel = readString(readObject(comment.metadata).sourceChannel);
    return comment.authorUserId === input.personUserId
      && !comment.authorAgentId
      && !comment.derivedAuthorAgentId
      && !comment.createdByRunId
      && (comment.authorType === null || comment.authorType === "user")
      && !sourceChannel
      ? "person" as const
      : "other" as const;
  }

  // Test 4: the message is the person's, written by them.
  const first = await directHumanComment(originCommentId);
  if (first === "missing") return refuse("origin_unproven");
  if (first !== "person") return refuse("origin_not_person");

  // Test 5: nothing else joined the run.
  const verified = new Set([originCommentId]);
  const joined = await db
    .select(wakeColumns)
    .from(agentWakeupRequests)
    .where(and(eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.runId, run.id)));
  for (const row of joined) {
    if (row.id === initiating.id) continue;
    const commentId = chatMessageCommentId(row, input.personUserId, issueId);
    if (!commentId) return refuse("origin_mixed");
    const author = await directHumanComment(commentId);
    if (author !== "person") return refuse(author === "missing" ? "origin_unproven" : "origin_mixed");
    verified.add(commentId);
  }

  // Test 6: the run's context names no other comment.
  const contextCommentIds = [
    readString(context.wakeCommentId),
    ...(Array.isArray(context.wakeCommentIds) ? context.wakeCommentIds.map(readString) : []),
  ].filter((id): id is string => Boolean(id));
  if (contextCommentIds.some((id) => !verified.has(id))) return refuse("origin_mixed");

  return { ok: true, issueId, originCommentId, verifiedCommentIds: [...verified] };
}
