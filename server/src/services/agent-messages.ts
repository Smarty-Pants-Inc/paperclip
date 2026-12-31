import { and, eq, sql } from "drizzle-orm";
import { agents, agentMessages, heartbeatRuns, type Db, type issues } from "@paperclipai/db";
import { logger } from "../middleware/logger.js";
import { boundRunIssueIdSql } from "./run-task-binding.js";
import { nextMessageCheck, type AgentMessage } from "./agent-message-state.js";

export type MessageTarget = Pick<typeof issues.$inferSelect, "status" | "assigneeAgentId" | "assigneeUserId" |
  "executionState" | "completedAt" | "blockedOwnerNotifiedAt" | "executionRunId" | "checkoutRunId" | "statusVersion" | "parentId">;

export interface MessageIntent {
  note?: boolean;
  request?: boolean;
  closing?: boolean;
  handingOver?: boolean;
  commentOnly?: boolean;
  held?: boolean;
  // PATCH already changed the locked task. POST still needs to change it.
  before?: MessageTarget;
  reopen?: (tx: Db, status: string) => Promise<void>;
}

export function personReview(issue: Pick<MessageTarget, "status" | "assigneeUserId" | "executionState">) {
  if (issue.status !== "in_review") return null;
  const participant = issue.executionState?.currentParticipant as { userId?: unknown } | undefined;
  return issue.assigneeUserId ?? (typeof participant?.userId === "string" ? participant.userId : null);
}

// Called only for a newly inserted comment, on the same transaction and under
// the destination issue lock. A duplicate write cannot reopen or reset a row.
// Without an intent it's no agent's call: the server wrote it, such as a turn's last word. On that turn's own task it asks nobody.
export async function rememberAgentMessage(tx: Db, issue: MessageTarget, comment: {
  id: string; issueId: string; companyId: string; createdByRunId: string | null;
}, senderAgentId: string, given?: MessageIntent) {
  const intent = given ?? {};
  const { companyId, issueId, createdByRunId: senderRunId } = comment;
  const receiverAgentId = issue.assigneeAgentId;
  const self = senderAgentId === receiverAgentId;
  const ownTurn = self && senderRunId && [issue.executionRunId, issue.checkoutRunId].includes(senderRunId);
  const review = personReview(issue);
  const before = intent.before ?? issue;
  const cancelled = issue.status === "cancelled" || before.status === "cancelled";
  const [sender] = senderRunId ? await tx.select({ issueId: boundRunIssueIdSql(),
    depth: sql<number>`coalesce((select max(depth) from agent_messages where run_id = ${senderRunId}), 0)`,
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.id, senderRunId), eq(heartbeatRuns.companyId, companyId),
    eq(heartbeatRuns.agentId, senderAgentId))) : [];
  const note = cancelled || intent.note || intent.commentOnly || ownTurn || (!given && sender?.issueId === issueId) || (!intent.request &&
    (intent.closing || intent.handingOver || self || issue.status === "done"));
  const [receiver] = !note && !review && receiverAgentId ? await tx.select({ status: agents.status }).from(agents)
    .where(and(eq(agents.id, receiverAgentId), eq(agents.companyId, companyId))) : [];
  const unavailable = !review && (!receiver || ["terminated", "pending_approval"].includes(receiver.status));
  const reopen = !note && !unavailable && intent.reopen && (issue.status === "done" || issue.status === "blocked");
  if (reopen) await intent.reopen!(tx, issue.status);
  const reopened = (reopen || before.status !== issue.status) && ["done", "blocked"].includes(before.status);
  const state = note ? "withdrawn" : unavailable || intent.held || (issue.status === "done" && !reopen) ? "returned" : "waiting";
  const reason = cancelled ? "issue_cancelled" : intent.commentOnly ? "comment_only" : note
    ? issue.status === "done" ? "issue_done" : "note"
    : review ? "person_review" : !receiverAgentId ? "no_agent" : unavailable ? "agent_unavailable"
    : intent.held ? "task_held" : state === "returned" ? "issue_done" : receiver?.status === "paused" ? "paused" : null;
  await tx.insert(agentMessages).values({ commentId: comment.id, companyId, issueId, senderAgentId, senderRunId,
    senderIssueId: sender?.issueId && /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i.test(sender.issueId) ? sender.issueId : null,
    createdAt: sql`statement_timestamp()`, receiverAgentId, kind: note ? "note" : "request", state, reason, depth: (sender?.depth ?? 0) + (note ? 0 : 1),
    // The previous version identifies its chat completion without copying that audience's private information.
    previous: reopened ? { status: before.status, statusVersion: before.statusVersion, parentId: before.parentId,
      completedAt: before.completedAt, executionState: before.executionState,
      blockedOwnerNotifiedAt: before.blockedOwnerNotifiedAt } : null,
    // A refusal is read in the answer to this very call (refusalReadInCall), so the check gives that a moment.
    dueAt: note ? null : nextMessageCheck() });
}

export async function agentMessage(db: Pick<Db, "select">, commentId: string): Promise<AgentMessage | undefined> {
  // Receipt lookup is post-commit. Never report a failed write for a saved message.
  try {
    const [message] = await db.select().from(agentMessages).where(eq(agentMessages.commentId, commentId));
    return message;
  } catch {
    logger.warn({ commentId }, "could not read saved message receipt");
    return undefined;
  }
}

export function messageWake({ issueId, commentId, senderAgentId }: AgentMessage) {
  return { source: "automation", triggerDetail: "system", reason: "issue_commented",
    payload: { issueId, commentId, mutation: "comment" },
    requestedByActorType: "agent", requestedByActorId: senderAgentId,
    contextSnapshot: { issueId, taskId: issueId, commentId, wakeCommentId: commentId,
      source: "issue.comment", wakeReason: "issue_commented" } } as const;
}

export function canStartMessage(message: AgentMessage | undefined) {
  return !message || (message.state === "waiting" && message.reason !== "person_review");
}
