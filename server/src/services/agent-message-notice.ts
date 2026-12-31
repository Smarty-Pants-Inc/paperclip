import { and, desc, eq, inArray, isNotNull, isNull, lte, sql } from "drizzle-orm";
import { agentMessages, agents, agentWakeupRequests, companies, heartbeatRuns, issues, nativeRunResults, type Db } from "@paperclipai/db";
import { readAgentReportingChain } from "../lib/agent-reporting-chain.js";
import { isConversation } from "../lib/conversation-wake-policy.js";
import { logger } from "../middleware/logger.js";
import { logActivity, publishActivity, type ActivityPublication } from "./activity-log.js";
import { evaluateAgentInvokability } from "./agent-invokability.js";
import { isHeartbeatWakeOnDemandEnabled } from "./heartbeat-policy.js";
import { boundRunIssueIdSql } from "./run-task-binding.js";
import { inputForRun } from "./agent-message-finish.js";
import { nextMessageCheck, returnNews, withReturnNews, type ReturnNews } from "./agent-message-state.js";
import { insertIssueComment } from "./issue-comment-writes.js";
import { issueTreeControlService } from "./issue-tree-control.js";
import { issueService } from "./issues.js";
import { NativeSessionSteeringError } from "./native-runtime/native-session-executor.js";
import { enqueueWake } from "./native-runtime/status-decision-committer.js";
import { deliverSteeredMessage } from "./queued-comment-steering.js";
import { systemNoticePresentation } from "./recovery/notice-format.js";

type NoticeEvent = "returned" | "delayed";
type Message = typeof agentMessages.$inferSelect;
type Task = typeof issues.$inferSelect;

const DELAYED_AFTER_MS = 60 * 60_000;
/** While something is paused, the row is looked at this often, so that it doesn't hold up the others. */
const PAUSED_RECHECK_MS = 5 * 60_000;
/** A pause is waited for this long. Then somebody else hears it. */
const PAUSED_AT_MOST_MS = 24 * 60 * 60_000;
/** Some turns run for most of a day. After this long the word goes into the running turn as well. */
const LONG_TURN_MS = 60 * 60_000;
/** An agent who was started for it this often and never read it to a good end is passed over. */
const STARTS_AT_MOST = 3;
const ACTIVE = ["queued", "running", "scheduled_retry"];

/** Why a request came back, and whom to ask. A reason that isn't here is shown as it is. */
const WHY: Record<string, string> = {
  cancelled: "The task was cancelled before the agent read it. Ask the task's owner if the work should go on.",
  person_done: "A person finished the task before the agent read it. Write there again if you still need an answer.",
  agent_unavailable: "The agent on that task is switched off. Ask that agent's lead who does the work now.",
  issue_done: "The task is finished and your request couldn't open it again. Ask the task's owner to open it.",
  no_agent: "No agent is on that task. Ask the task's owner who should take it.",
  starts_failed: "The agent couldn't be started, three times in a row. Ask that agent's lead, or write there again later.",
  task_held: "The task is stopped until somebody clears it. Write there again after that if you still need an answer.",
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

/** The sender, or the nearest lead above who can be started. A pause ends by itself, so it's waited for, but not for ever. */
async function findRecipient(db: Db, message: Message, waitForPause: boolean, passedOver: string[]) {
  const [sender] = await db.select({ id: agents.id, companyId: agents.companyId, name: agents.name, reportsTo: agents.reportsTo, status: agents.status })
    .from(agents).where(and(eq(agents.id, message.senderAgentId), eq(agents.companyId, message.companyId)));
  if (!sender) return null;
  const line = [sender, ...await readAgentReportingChain(db, sender)];
  for (const [index, agent] of line.entries()) {
    if (passedOver.includes(agent.id)) continue;
    const state = evaluateAgentInvokability(agent, line.slice(index + 1));
    if (state.invokable) {
      // A ready agent can still have on-demand starts switched off.
      const [policy] = await db.select({ runtimeConfig: agents.runtimeConfig }).from(agents)
        .where(and(eq(agents.companyId, message.companyId), eq(agents.id, agent.id)));
      if (policy && isHeartbeatWakeOnDemandEnabled(policy)) return { agentId: agent.id, senderName: index === 0 ? null : sender.name };
      continue;
    }
    if (state.reason === "paused" && waitForPause) return "later" as const;
  }
  return null;
}

/** The sender's own open task, where a comment does it. Never a chat: what comes back isn't for the person there. */
function canTellOn(task: Task | undefined, agentId: string, message: Message): task is Task {
  return task !== undefined && task.id !== message.issueId && task.assigneeAgentId === agentId && !task.assigneeUserId && !task.hiddenAt
    && !isConversation(task) && !["done", "cancelled"].includes(task.status);
}

async function activeTurn(db: Pick<Db, "select">, runId: string | null) {
  if (!runId) return null;
  const [run] = await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, startedAt: heartbeatRuns.startedAt }).from(heartbeatRuns)
    .where(eq(heartbeatRuns.id, runId));
  return run && ACTIVE.includes(run.status) ? run : null;
}

/**
 * How far the word that a request came back has got. "Heard" takes a turn that was given it before its accepted finish and
 * that ended well. "With him": an open turn has it, or a turn that is in line opens with it. "Saved": its start isn't a turn yet.
 */
async function whereIsIt(db: Db, message: Message): Promise<"heard" | "with him" | "saved" | "nowhere"> {
  const { turn, commentId, issueId, agentId, starts } = returnNews(message);
  if (turn) {
    const [run] = await db.select({ status: heartbeatRuns.status, agentId: heartbeatRuns.agentId,
      finishedBefore: sql<boolean>`exists (select 1 from ${nativeRunResults} accepted where accepted.run_id = ${turn}::uuid
        and accepted.schema_status = 'accepted' and accepted.created_at < agent_messages.created_at)` })
      .from(agentMessages).innerJoin(heartbeatRuns, eq(heartbeatRuns.id, turn)).where(eq(agentMessages.commentId, message.commentId));
    if (run && ACTIVE.includes(run.status)) return "with him";
    // Without a word on his task he read it in the answer to his own call.
    if (run?.status === "succeeded" && (commentId && issueId
      ? (await inputForRun(db, { issueId, agentId: run.agentId, runId: turn })).has(commentId) : !run.finishedBefore)) return "heard";
  }
  if (!commentId || !issueId || !agentId || !starts) return "nowhere";
  const opening = heartbeatRuns.contextSnapshot;
  const runs = await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, message.companyId), sql`${boundRunIssueIdSql()} = ${issueId}`,
      eq(heartbeatRuns.agentId, agentId), sql`(${opening}->>'wakeCommentId' = ${commentId}
        or ${opening}->>'commentId' = ${commentId} or ${opening}->'wakeCommentIds' ? ${commentId}
        or ${opening}#>'{firstTurnQueuedInput,commentIds}' ? ${commentId})`))
    .orderBy(desc(heartbeatRuns.createdAt));
  for (const run of runs) {
    if (run.status === "succeeded" && (await inputForRun(db, { issueId, agentId, runId: run.id })).has(commentId)) return "heard";
  }
  if (runs.some(run => ACTIVE.includes(run.status))) return "with him";
  const [saved] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, message.companyId), eq(agentWakeupRequests.agentId, agentId),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
    sql`(${agentWakeupRequests.payload}->>'commentId' = ${commentId}
      or ${agentWakeupRequests.payload}#>'{_paperclipWakeContext,wakeCommentIds}' ? ${commentId})`,
    sql`${agentWakeupRequests.status} in ('queued', 'claimed', 'deferred_issue_execution')`)).limit(1);
  return saved ? "saved" : "nowhere";
}

const isOwed = (message: Message, event: NoticeEvent) => event === "returned"
  ? message.state === "returned" && message.dueAt !== null : message.state === "waiting" && message.delayedAt === null;

/**
 * Takes this request, and what the same sender is owed about the same task for the same reason: one word and one start for
 * all of them. Of two servers only one gets a row; the other one finds nothing, because the news on it isn't what it read.
 * `dueAt`: when to look again whether it was read; null when a small task carries it from here. Goes by agent_messages_issue_state_idx.
 */
async function take(tx: Pick<Db, "update">, message: Message, event: NoticeEvent, dueAt: Date | null = null) {
  const { turn = null, commentId = null, starts } = returnNews(message);
  const news = sql`${agentMessages.previous}->'news'`;
  const rows = await tx.update(agentMessages).set(event === "returned" ? { dueAt } : { delayedAt: new Date() }).where(and(
    eq(agentMessages.issueId, message.issueId), eq(agentMessages.companyId, message.companyId),
    eq(agentMessages.senderAgentId, message.senderAgentId),
    sql`${agentMessages.senderIssueId} is not distinct from ${message.senderIssueId}::uuid`,
    ...(event === "returned"
      ? [eq(agentMessages.state, "returned"), isNotNull(agentMessages.dueAt), sql`${agentMessages.reason} is not distinct from ${message.reason}::text`,
        sql`${news}->>'turn' is not distinct from ${turn}::text`, sql`${news}->>'commentId' is not distinct from ${commentId}::text`,
        sql`${news}->>'starts' is not distinct from ${starts === undefined ? null : String(starts)}::text`]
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
 * next check asks again. A returned request stays due after the word, too, until a turn that was given it has ended well.
 */
export async function deliverAgentMessageNotice(db: Db, commentId: string, event: NoticeEvent): Promise<void> {
  const [message] = await db.select().from(agentMessages).where(eq(agentMessages.commentId, commentId));
  if (!message || !isOwed(message, event)) return;
  const { companyId } = message;
  const place = event === "returned" ? await whereIsIt(db, message) : "nowhere";
  if (place === "with him") return;
  if (place === "heard") {
    await db.update(agentMessages).set({ dueAt: null }).where(and(eq(agentMessages.commentId, commentId), eq(agentMessages.state, "returned")));
    return;
  }
  let news: ReturnNews = event === "returned" ? returnNews(message) : {};
  if (place === "nowhere" && news.agentId && (news.starts ?? 0) >= STARTS_AT_MOST) {
    news = { pausedSince: news.pausedSince, passedOver: [...news.passedOver ?? [], news.agentId] };
  }
  const [company] = await db.select({ status: companies.status, responsibleUserId: companies.defaultResponsibleUserId }).from(companies)
    .where(eq(companies.id, companyId));
  const pausedTooLong = news.pausedSince !== undefined && Date.now() - Date.parse(news.pausedSince) >= PAUSED_AT_MOST_MS;
  const lookAgainLater = async (paused = false) => {
    if (event === "returned") await db.update(agentMessages).set({ dueAt: new Date(Date.now() + PAUSED_RECHECK_MS),
      ...(paused && !news.pausedSince ? { previous: withReturnNews({ ...returnNews(message), pausedSince: new Date().toISOString() }) } : {}) })
      .where(and(eq(agentMessages.commentId, commentId), eq(agentMessages.state, "returned"), isNotNull(agentMessages.dueAt)));
  };
  if (company?.status === "paused") return lookAgainLater();
  const recipient = company?.status === "active" ? await findRecipient(db, message, !pausedTooLong, news.passedOver ?? []) : null;
  if (recipient === "later") return lookAgainLater(true);
  if (!recipient) {
    const nobodyTold = await take(db, message, event);
    if (nobodyTold.length) logger.warn({ commentIds: nobodyTold, companyId, event }, "no agent is left to tell about a request");
    return;
  }
  const { agentId, senderName } = recipient;
  if (place === "saved" && agentId === news.agentId) return;
  const readTask = async (id: string) => (await db.select().from(issues).where(and(eq(issues.id, id), eq(issues.companyId, companyId))))[0];
  const target = await readTask(message.issueId);
  const senderTask = message.senderIssueId ? await readTask(message.senderIssueId) : undefined;
  let openTask = canTellOn(senderTask, agentId, message) ? senderTask : null;
  const turn = (openTask && await activeTurn(db, openTask.executionRunId))
    // He can still be at work after his task was finished or handed on.
    ?? (senderName === null ? await activeTurn(db, message.senderRunId) : null);
  // Only into a turn on that very task. A shorter one is waited for: it could finish the task before he reads this.
  const intoTurn = event === "returned" && turn && openTask?.executionRunId === turn.id && turn.status === "running"
    && turn.startedAt && Date.now() - turn.startedAt.getTime() > LONG_TURN_MS ? turn.id : null;
  if (turn && !intoTurn) return;
  if (openTask && await issueTreeControlService(db).getActivePauseHoldGate(companyId, openTask.id)) {
    if (!pausedTooLong) return lookAgainLater(true);
    openTask = null;
  }

  const title = event === "returned" ? "Request not delivered" : "Request still waiting";
  const activity = { companyId, actorType: "system" as const, actorId: "agent-messages", entityType: "issue" };
  const publications: ActivityPublication[] = [];
  const handIn = await db.transaction(async transaction => {
    const tx = transaction as unknown as Db;
    if (openTask) {
      const [task] = await tx.select().from(issues).where(and(eq(issues.id, openTask.id), eq(issues.companyId, companyId))).for("update");
      // The task moved on since it was read. The next check looks again.
      if (!canTellOn(task, agentId, message) || ((await activeTurn(tx, task.executionRunId))?.id ?? null) !== intoTurn) return null;
    }
    const commentIds = await take(tx, message, event, openTask && nextMessageCheck());
    if (!commentIds.length) return null;
    const body = noticeText(message, event, target, commentIds, senderName);
    const details = { source: `agent_message_${event}`, requestCommentIds: commentIds, reason: message.reason };
    if (openTask) {
      // Given to him before, and that turn died or never had it: the same word again, not a second one.
      let noticeId = news.issueId === openTask.id && news.agentId === agentId ? news.commentId : undefined;
      if (!noticeId) {
        const [notice] = await insertIssueComment(tx, { companyId, issueId: openTask.id, authorType: "system", body,
          presentation: systemNoticePresentation({ tone: "warning", title }) });
        noticeId = notice!.id;
        await logActivity(tx, { ...activity, action: "issue.comment_added", entityId: openTask.id,
          details: { ...details, commentId: noticeId, identifier: openTask.identifier } }, publications);
      }
      const starts = (news.agentId === agentId ? news.starts ?? 0 : 0) + (intoTurn ? 0 : 1);
      if (event === "returned") await tx.update(agentMessages).set({ previous: withReturnNews({ commentId: noticeId, issueId: openTask.id, agentId, starts,
        ...(intoTurn ? { turn: intoTurn } : {}), passedOver: news.passedOver, pausedSince: news.pausedSince }) }).where(inArray(agentMessages.commentId, commentIds));
      if (intoTurn) return { noticeId, body, commentIds };
      await enqueueWake({ tx, companyId, issueId: openTask.id, agentId, reason: "issue_commented", idempotencyKey: `agent-message-${event}:${noticeId}:${starts}`,
        payload: { commentId: noticeId, mutation: "comment" }, contextSnapshot: { commentId: noticeId, wakeCommentId: noticeId } });
      return null;
    }
    // From here on the small task carries it: it's open work, and a start of it that dies is repeated like any other.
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
    await enqueueWake({ tx, companyId, issueId: task.id, agentId, reason: "issue_assigned", idempotencyKey: `agent-message-${event}:${commentId}`, payload: { mutation: "create" } });
    return null;
  });
  for (const publication of publications) publishActivity(publication);
  if (handIn && intoTurn) await handIntoTurn(db, companyId, intoTurn, handIn);
}

/**
 * Hands the word into a turn that has run for long. That the provider took it proves nothing: whether the model was given it
 * is read from the turn's record when it has ended (whereIsIt), and otherwise he's started with it then.
 */
async function handIntoTurn(db: Db, companyId: string, runId: string, word: { noticeId: string; body: string; commentIds: string[] }) {
  try {
    await deliverSteeredMessage(db, { companyId, runId, messageId: word.noticeId, identity: null,
      message: `[Paperclip note, not from a person] ${word.body}` });
  } catch (error) {
    const code = error instanceof NativeSessionSteeringError ? error.code : null;
    logger.info({ companyId, runId, commentId: word.noticeId, code }, "a returned request was not handed into the running turn");
    // Between two steps of the turn nothing can be handed in. The next check tries again, with the same word.
    if (code === "steering_temporarily_unavailable" || code === "steering_stale_turn") await db.update(agentMessages)
      .set({ previous: sql`${agentMessages.previous} #- '{news,turn}'` })
      .where(and(inArray(agentMessages.commentId, word.commentIds), eq(agentMessages.state, "returned"),
        sql`${agentMessages.previous}#>>'{news,turn}' = ${runId}`));
  }
}
