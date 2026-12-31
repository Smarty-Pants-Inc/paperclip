import { and, eq, isNotNull, isNull, lte, sql } from "drizzle-orm";
import { agentMessages, agents, companies, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { readAgentReportingChain } from "../lib/agent-reporting-chain.js";
import { isConversation } from "../lib/conversation-wake-policy.js";
import { logger } from "../middleware/logger.js";
import { logActivity, publishActivity, type ActivityPublication } from "./activity-log.js";
import { evaluateAgentInvokability } from "./agent-invokability.js";
import { insertIssueComment } from "./issue-comment-writes.js";
import { issueTreeControlService } from "./issue-tree-control.js";
import { issueService } from "./issues.js";
import { enqueueWake } from "./native-runtime/status-decision-committer.js";
import { systemNoticePresentation } from "./recovery/notice-format.js";

type NoticeEvent = "returned" | "delayed";
type Message = typeof agentMessages.$inferSelect;
type Task = typeof issues.$inferSelect;

const DELAYED_AFTER_MS = 60 * 60_000;
/** While something is paused, the row is looked at this often, so that it doesn't hold up the others. */
const PAUSED_RECHECK_MS = 5 * 60_000;

/** Why a request came back, and whom to ask. A reason that isn't here is shown as it is. */
const WHY: Record<string, string> = {
  cancelled: "The task was cancelled before the agent read it. Ask the task's owner if the work should go on.",
  person_done: "A person finished the task before the agent read it. Write there again if you still need an answer.",
  agent_unavailable: "The agent on that task is switched off. Ask that agent's lead who does the work now.",
  issue_done: "The task is finished and your request couldn't open it again. Ask the task's owner to open it.",
  no_agent: "No agent is on that task. Ask the task's owner who should take it.",
  starts_failed: "The agent couldn't be started, three times in a row. Ask that agent's lead, or write there again later.",
  task_held: "The task is stopped until somebody clears it. If that happens, the agent may still read it.",
  message_unavailable: "The message isn't there any more, or that chat has begun anew.",
  permission_changed: "You may no longer ask for work there. Ask the task's owner.",
  issue_rewake_throttled: "The agent's last turns there changed nothing, so there's no new start for now. Write there again later.",
};

/** The task's number and the message, never its text or the task's title: the task may be private. */
function noticeText(message: Message, event: NoticeEvent, target: Pick<Task, "identifier"> | undefined, commentIds: string[], sender: string | null) {
  const number = target?.identifier;
  const links = commentIds.map(id => number ? `[${number}](/${number.split("-")[0]}/issues/${number}#comment-${id})` : `comment ${id}`).join(", ");
  const many = commentIds.length > 1;
  const whose = sender ? `${many ? `${commentIds.length} requests` : "A request"} from ${sender}` : many ? `Your ${commentIds.length} requests` : "Your request";
  if (event === "delayed") return `${whose} (${links}) ${many ? "have" : "has"} waited for an hour and nobody has read ${many ? "them" : "it"} yet. ` +
    `${many ? "They stay" : "It stays"} in line, so there's no need to write again.`;
  return `${whose} (${links}) came back and ${many ? "were" : "was"} not delivered. ${WHY[message.reason ?? ""] ?? `Reason: ${message.reason ?? "unknown"}.`}`;
}

/** The sender, or the nearest lead above who can be started. A pause ends by itself, so it's waited for. */
async function findRecipient(db: Db, message: Message) {
  const [sender] = await db.select({ id: agents.id, companyId: agents.companyId, name: agents.name, reportsTo: agents.reportsTo, status: agents.status })
    .from(agents).where(and(eq(agents.id, message.senderAgentId), eq(agents.companyId, message.companyId)));
  if (!sender) return null;
  const line = [sender, ...await readAgentReportingChain(db, sender)];
  for (const [index, agent] of line.entries()) {
    const state = evaluateAgentInvokability(agent, line.slice(index + 1));
    if (state.invokable) return { agentId: agent.id, senderName: index === 0 ? null : sender.name };
    if (state.reason === "paused") return "later" as const;
  }
  return null;
}

/** The sender's own open task, where a comment does it. Never a chat: what comes back isn't for the person there. */
function canTellOn(task: Task | undefined, agentId: string, message: Message): task is Task {
  return task !== undefined && task.id !== message.issueId && task.assigneeAgentId === agentId && !task.assigneeUserId && !task.hiddenAt
    && !isConversation(task) && !["done", "cancelled"].includes(task.status);
}

async function isAtWork(db: Pick<Db, "select">, task: Pick<Task, "executionRunId">) {
  if (!task.executionRunId) return false;
  const [run] = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, task.executionRunId));
  return run !== undefined && ["queued", "running", "scheduled_retry"].includes(run.status);
}

const isOwed = (message: Message, event: NoticeEvent) => event === "returned"
  ? message.state === "returned" && message.dueAt !== null : message.state === "waiting" && message.delayedAt === null;

/**
 * Takes this request, and what the same sender is owed about the same task for the same reason: one word and one start for
 * all of them. Of two servers only one gets a row; the other one finds nothing. Goes by agent_messages_issue_state_idx.
 */
async function take(tx: Pick<Db, "update">, message: Message, event: NoticeEvent) {
  const rows = await tx.update(agentMessages).set(event === "returned" ? { dueAt: null } : { delayedAt: new Date() }).where(and(
    eq(agentMessages.issueId, message.issueId), eq(agentMessages.companyId, message.companyId),
    eq(agentMessages.senderAgentId, message.senderAgentId),
    sql`${agentMessages.senderIssueId} is not distinct from ${message.senderIssueId}::uuid`,
    ...(event === "returned"
      ? [eq(agentMessages.state, "returned"), isNotNull(agentMessages.dueAt), sql`${agentMessages.reason} is not distinct from ${message.reason}::text`]
      : [eq(agentMessages.state, "waiting"), isNull(agentMessages.delayedAt), lte(agentMessages.createdAt, new Date(Date.now() - DELAYED_AFTER_MS))]),
  )).returning({ id: agentMessages.commentId, createdAt: agentMessages.createdAt });
  return rows.sort((a, b) => a.createdAt.getTime() - b.createdAt.getTime()).map(row => row.id);
}

/**
 * Tells an agent that a request came back, or that it's still waiting after an hour. The regular check calls this for one
 * row at a time, with no lock on the task the request was sent to. The word, the start and the mark on the row are saved
 * together, so a restart in between neither loses it nor repeats it.
 *
 * While the agent is paused, or is at work and might finish the task before reading this, the row stays as it is and the
 * next check asks again.
 */
export async function deliverAgentMessageNotice(db: Db, commentId: string, event: NoticeEvent): Promise<void> {
  const [message] = await db.select().from(agentMessages).where(eq(agentMessages.commentId, commentId));
  if (!message || !isOwed(message, event)) return;
  const { companyId } = message;
  const [company] = await db.select({ status: companies.status, responsibleUserId: companies.defaultResponsibleUserId }).from(companies)
    .where(eq(companies.id, companyId));
  const lookAgainLater = async () => {
    if (event === "returned") await db.update(agentMessages).set({ dueAt: new Date(Date.now() + PAUSED_RECHECK_MS) })
      .where(and(eq(agentMessages.commentId, commentId), eq(agentMessages.state, "returned"), isNotNull(agentMessages.dueAt)));
  };
  if (company?.status === "paused") return lookAgainLater();
  const recipient = company?.status === "active" ? await findRecipient(db, message) : null;
  if (recipient === "later") return lookAgainLater();
  if (!recipient) {
    const nobodyTold = await take(db, message, event);
    if (nobodyTold.length) logger.warn({ commentIds: nobodyTold, companyId, event }, "no agent is left to tell about a request");
    return;
  }
  const { agentId, senderName } = recipient;
  const readTask = async (id: string) => (await db.select().from(issues).where(and(eq(issues.id, id), eq(issues.companyId, companyId))))[0];
  const target = await readTask(message.issueId);
  const senderTask = message.senderIssueId ? await readTask(message.senderIssueId) : undefined;
  const openTask = canTellOn(senderTask, agentId, message) ? senderTask : null;
  if (openTask && await isAtWork(db, openTask)) return;
  if (openTask && await issueTreeControlService(db).getActivePauseHoldGate(companyId, openTask.id)) return lookAgainLater();

  const title = event === "returned" ? "Request not delivered" : "Request still waiting";
  const key = `agent-message-${event}:${commentId}`;
  const activity = { companyId, actorType: "system" as const, actorId: "agent-messages", entityType: "issue" };
  const publications: ActivityPublication[] = [];
  await db.transaction(async transaction => {
    const tx = transaction as unknown as Db;
    if (openTask) {
      const [task] = await tx.select().from(issues).where(and(eq(issues.id, openTask.id), eq(issues.companyId, companyId))).for("update");
      // The task moved on since it was read. The next check looks again.
      if (!canTellOn(task, agentId, message) || await isAtWork(tx, task)) return;
    }
    const commentIds = await take(tx, message, event);
    if (!commentIds.length) return;
    const body = noticeText(message, event, target, commentIds, senderName);
    const details = { source: `agent_message_${event}`, requestCommentIds: commentIds, reason: message.reason };
    if (openTask) {
      const [notice] = await insertIssueComment(tx, { companyId, issueId: openTask.id, authorType: "system", body,
        presentation: systemNoticePresentation({ tone: "warning", title }) });
      await logActivity(tx, { ...activity, action: "issue.comment_added", entityId: openTask.id,
        details: { ...details, commentId: notice!.id, identifier: openTask.identifier } }, publications);
      await enqueueWake({ tx, companyId, issueId: openTask.id, agentId, reason: "issue_commented", idempotencyKey: key,
        payload: { commentId: notice!.id, mutation: "comment" }, contextSnapshot: { commentId: notice!.id, wakeCommentId: notice!.id } });
      return;
    }
    const responsibleUserId = senderTask?.responsibleUserId ?? target?.responsibleUserId ?? company?.responsibleUserId ?? null;
    const task = await issueService(tx).create(companyId, {
      title: `${title}: ${target?.identifier ?? "a task"}`,
      description: `${body}\n\n${event === "returned"
        ? "Decide if it still matters: ask again, ask somebody else, or let it go. Then finish this task."
        : "If the work can't wait, ask somebody else. Then finish this task."}`,
      status: "todo", scope: "agent", assigneeAgentId: agentId,
      ...(responsibleUserId ? { responsibleUserId, trustExplicitResponsibleUserId: true } : {}),
    });
    await logActivity(tx, { ...activity, action: "issue.created", entityId: task.id,
      details: { ...details, title: task.title, identifier: task.identifier } }, publications);
    await enqueueWake({ tx, companyId, issueId: task.id, agentId, reason: "issue_assigned", idempotencyKey: key, payload: { mutation: "create" } });
  });
  for (const publication of publications) publishActivity(publication);
}
