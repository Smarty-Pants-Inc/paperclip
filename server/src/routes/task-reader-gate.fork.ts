import { Router, type Request } from "express";
import { and, eq, inArray, notInArray, or, sql, type SQL } from "drizzle-orm";
import { channels, chatConversations, chatPublications, decisions, feedbackExports, heartbeatRuns, issues, issueThreadInteractions, projects, routines, toolActionRequests, type Db } from "@paperclipai/db";
import { isUuidLike, normalizeIssueIdentifier } from "@paperclipai/shared";
import { retryIdempotentDatabaseOperation } from "../database-retry.js";
import { forbidden } from "../errors.js";
import { issueReadSqlCondition } from "../services/authorization.js";
import { assertNotSupportSession, isSkillTestTaskHiddenFrom } from "../services/cloud-support-session.js";
import { isPersonalDashboardConversation } from "../services/responsibility-privacy.js";
import { boundRunIssueIdSql } from "../services/run-task-binding.js";
import { hasCompanyAccess, issueNotFoundBody } from "./authz.js";
import { gatedConversationColumns } from "./primary-agent-gates.js";

/** Who asks, for a question about tasks or projects. An assistant connection is never an instance admin, as in access.decide. */
export const taskReader = ({ actor }: Request) => actor.source === "mcp_oauth" ? { ...actor, isInstanceAdmin: false, ignoreInstanceAdmin: true } : actor;

/** The tasks this request's actor may read, by the rule the task lists use. */
export const readableTasks = (db: Db, req: Request) => issueReadSqlCondition(db, taskReader(req));

const gatedColumns = { ...gatedConversationColumns, originKind: issues.originKind, visibility: issues.visibility, privacyParentIssueId: issues.privacyParentIssueId,
  responsibleUserId: issues.responsibleUserId, createdByUserId: issues.createdByUserId, project: projects.visibility, channel: channels.visibility };
type GatedTask = Record<"originKind" | "privacyParentIssueId" | "responsibleUserId" | "createdByUserId" | "assigneeUserId" | "project" | "channel", string | null> & { visibility: string };

/** Open pages ask every few seconds, and the whole rule is slow to plan. Its two plain cases need no more than the row: nothing makes the task private, or it is the person's own. */
const plainlyReadable = (task: GatedTask, { actor }: Request) => task.channel !== "private" && !isPersonalDashboardConversation(task.originKind)
  && ((task.visibility === "open" && !task.privacyParentIssueId && task.project !== "private")
    || (actor.type === "board" && !!actor.userId && [task.responsibleUserId, task.createdByUserId, task.assigneeUserId].includes(actor.userId)));

/** The task of a tool call that waits for a yes, but not for the person whom its card names: he decides without the task, as with any card. */
const taskOfToolCall = (id: string, { actor }: Request) => sql`(select ${toolActionRequests.issueId} from ${toolActionRequests} where ${toolActionRequests.id} = ${id}
    and not exists (select 1 from ${issueThreadInteractions} where ${issueThreadInteractions.id} = ${toolActionRequests.interactionId} and ${issueThreadInteractions.addresseeUserId} = ${actor.userId ?? null}))`;

const OF_A_TASK: Array<[path: string, taskOf: (id: string, req: Request) => SQL, error: string]> = [
  ["/feedback-traces/:id", (id) => sql`(select ${feedbackExports.issueId} from ${feedbackExports} where ${feedbackExports.id} = ${id})`, "Feedback trace not found"],
  // The agent that asked for a decision keeps it.
  ["/decisions/:id", (id, { actor }) => sql`(select ${decisions.originIssueId} from ${decisions} where ${decisions.id} = ${id}
    and ${decisions.originAgentId} is distinct from ${actor.type === "agent" ? actor.agentId ?? null : null}::uuid)`, "Decision not found"],
  ["/tool-gateway/action-requests/:id", taskOfToolCall, "Tool action request not found"],
  ["/companies/:companyId/tools/action-requests/:id", taskOfToolCall, "Tool action request not found"],
  // An agent is asked by the mail's own routes.
  ["/companies/:companyId/email/tasks/:id", (id, { actor }) => actor.type === "agent" ? sql`null::uuid` : sql`${id}`, "Email task not found"],
  ["/companies/:companyId/email/deliveries/:id", (id, { actor }) => actor.type === "agent" ? sql`null::uuid`
    : sql`(select ${chatPublications.issueId} from ${chatPublications} where ${chatPublications.id} = ${id})`, "Email delivery not found"],
  ["/chat-endpoints/:endpointId/conversations/:id", (id) => sql`(select ${chatConversations.issueId} from ${chatConversations} where ${chatConversations.id} = ${id})`, "Conversation not found"],
];

/** Actors who read every task, known without a lookup; and nobody signed in, whom each route answers itself. */
const asksNothing = ({ actor }: Request) => actor.type === "none" || actor.source === "local_implicit"
  || (actor.type === "board" && actor.isInstanceAdmin === true && !actor.ignoreInstanceAdmin && actor.source !== "mcp_oauth");

/**
 * Fork: one question in front of every router, now or later: may this reader open the task the address names? If not, the answer is
 * the 404 of a task that isn't there, whatever stands behind /issues/:id. Each route's own rules still follow. Two addresses differ:
 * - GET /issues/:id asks by itself. Only it knows the audited emergency read (`breakGlass`), which opens nothing here.
 * - A card may be addressed to somebody who can't open its task. The addressee still answers it; anybody else gets the card's own 403.
 */
export function taskReaderGate(db: Db) {
  const router = Router();
  router.use("/issues/:id", async (req, res, next) => {
    if (asksNothing(req) || ((req.method === "GET" || req.method === "HEAD") && /^\/?$/.test(req.path))) return next();
    const ref = req.params.id.trim();
    const identifier = normalizeIssueIdentifier(ref);
    const [task] = identifier || isUuidLike(ref) ? await retryIdempotentDatabaseOperation(() => db.select(gatedColumns).from(issues)
      .leftJoin(projects, eq(projects.id, issues.projectId)).leftJoin(channels, eq(channels.id, issues.channelId))
      .where(identifier ? eq(issues.identifier, identifier) : eq(issues.id, ref))) : [];
    if (task && hasCompanyAccess(req, task.companyId)) {
      // Say why, as getAccessibleResource does.
      if (isSkillTestTaskHiddenFrom(req.actor, task)) assertNotSupportSession(req.actor);
      if (plainlyReadable(task, req) || (await readableTaskIds(db, req, [task.id])).size > 0) {
        res.locals.gatedIssue = task; // Read once: primaryConversationWriteGate comes next.
        return next();
      }
      const cardId = /^\/interactions\/([^/]+)\/[^/]+\/?$/.exec(req.path)?.[1];
      const [card] = cardId && isUuidLike(cardId) ? await db
        .select({ person: issueThreadInteractions.addresseeUserId, agent: issueThreadInteractions.addresseeAgentId }).from(issueThreadInteractions)
        .where(and(eq(issueThreadInteractions.id, cardId), eq(issueThreadInteractions.issueId, task.id))) : [];
      const addressee = card?.person ?? card?.agent;
      if (addressee && addressee === (req.actor.type === "agent" ? req.actor.agentId : req.actor.userId)) return next();
      if (addressee) throw forbidden("Only the addressee may resolve this issue-thread interaction");
    }
    res.status(404).json(issueNotFoundBody(req));
  });
  // What belongs to a task is for that task's readers. What isn't there keeps the route's own answer.
  for (const [path, taskOf, error] of OF_A_TASK) router.use(path, async (req, res, next) => {
    const id = String(req.params.id);
    if (asksNothing(req) || !isUuidLike(id)) return next();
    const [closed] = await db.select({ id: issues.id }).from(issues).where(and(eq(issues.id, taskOf(id, req)), sql`not ${await readableTasks(db, req)}`));
    if (!closed) return next();
    res.status(404).json({ error });
  });
  // These act on a task that the body names. A task that isn't there keeps the route's own answer, and a routine the parent it has.
  router.use(["/companies/:id/approvals", "/companies/:id/email/send", "/companies/:id/routines", "/routines/:id", "/agents/:id/wakeup", "/agents/:id/heartbeat/invoke", "/tool-gateway/sessions"], async (req, res, next) => {
    if (asksNothing(req) || req.method === "GET" || req.method === "HEAD" || !/^\/?$/.test(req.path)) return next();
    const { issueIds, parentIssueId, conversationId, payload, runId, issueId } = (req.body ?? {}) as { runId?: unknown; issueId?: unknown; issueIds?: unknown; parentIssueId?: unknown; conversationId?: unknown; payload?: { issueId?: unknown; taskId?: unknown } | null };
    const [talk] = typeof conversationId === "string" && isUuidLike(conversationId) ? await db.select({ task: chatConversations.issueId }).from(chatConversations).where(eq(chatConversations.id, conversationId)) : [];
    // A person who opens a tool session in a run acts on that run's task. An agent opens one in its own run.
    const ofPerson = req.actor.type === "board";
    const [run] = ofPerson && typeof runId === "string" && isUuidLike(runId) ? await db.select({ task: boundRunIssueIdSql() }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)) : [];
    const named = [...(Array.isArray(issueIds) ? issueIds : []), parentIssueId, talk?.task, payload?.issueId, payload?.taskId, run?.task, ofPerson ? issueId : null]
      .filter((id): id is string => typeof id === "string" && isUuidLike(id)).map((id) => id.trim().toLowerCase());
    if (named.length === 0) return next();
    const readable = await readableTaskIds(db, req, named);
    const closed = named.filter((id) => !readable.has(id));
    const routineId = req.method === "PATCH" && isUuidLike(String(req.params.id)) ? String(req.params.id) : null;
    const itsParent = db.select({ id: sql`coalesce(${routines.parentIssueId}, ${routines.id})` }).from(routines).where(eq(routines.id, routineId!));
    const [task] = closed.length > 0 ? await db.select({ id: issues.id }).from(issues)
      .where(and(inArray(issues.id, closed), routineId ? notInArray(issues.id, itsParent) : undefined)).limit(1) : [];
    if (!task) return next();
    res.status(404).json(issueNotFoundBody(req));
  });
  return router;
}

/** Fork: which of these tasks this request's actor may read, in one read. */
export async function readableTaskIds(db: Db, req: Request, ids: Array<string | null | undefined>): Promise<ReadonlySet<string>> {
  const asked = [...new Set(ids.filter((id): id is string => !!id && isUuidLike(id)))];
  if (asked.length === 0) return new Set();
  const rows = await db.select({ id: issues.id }).from(issues).where(and(inArray(issues.id, asked), await readableTasks(db, req)));
  return new Set(rows.map((row) => row.id));
}

/** Fork: which of these ids name a task that this request's actor may not read. A key that is no task's id isn't one. */
export async function unreadableTaskIds(db: Db, req: Request, ids: Array<string | null | undefined>): Promise<ReadonlySet<string>> {
  const readable = await readableTaskIds(db, req, ids);
  return new Set(ids.filter((id): id is string => !!id && isUuidLike(id) && !readable.has(id)));
}

/** Fork: the tool calls that wait for a yes: of a task this reader may open, of no task, or with a card that names him. */
export async function withoutUnreadableToolCalls<T extends { request: { issueId: string | null; interactionId: string | null } }>(db: Db, req: Request, rows: T[]) {
  const closed = await unreadableTaskIds(db, req, rows.map(({ request }) => request.issueId));
  const cards = rows.flatMap(({ request }) => request.interactionId && closed.has(request.issueId ?? "") ? [request.interactionId] : []);
  const his = new Set((cards.length > 0 && req.actor.userId ? await db.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions)
    .where(and(inArray(issueThreadInteractions.id, cards), eq(issueThreadInteractions.addresseeUserId, req.actor.userId))) : []).map((card) => card.id));
  return rows.filter(({ request }) => !closed.has(request.issueId ?? "") || his.has(request.interactionId ?? ""));
}

/** Fork: an agent's sessions, with a task's goal and last error for that task's readers only. */
export async function withoutUnreadableGoals<T extends { taskKey: string }>(db: Db, req: Request, sessions: T[]) {
  const readable = await readableTaskIds(db, req, sessions.map((session) => session.taskKey));
  return sessions.map((session) => !isUuidLike(session.taskKey) || readable.has(session.taskKey) ? session
    : { ...session, lastError: null, goalJson: null, goalCapabilityJson: null });
}

const NAMED_TASKS = ["parentIssue", "activeIssue", "linkedIssue", "originIssue"];

/** Fork: an answer about something else, such as a routine, its runs or a responsibility, without the tasks this reader may not open. Their ids stay. */
export async function withoutUnreadableTasks<T>(db: Db, req: Request, value: T): Promise<T> {
  const ids: string[] = [];
  const walk = (node: unknown, readable?: ReadonlySet<string>): unknown => {
    if (Array.isArray(node)) return node.map((entry) => walk(entry, readable));
    if (!node || typeof node !== "object" || Object.getPrototypeOf(node) !== Object.prototype) return node;
    return Object.fromEntries(Object.entries(node).map(([key, entry]) => {
      if (key === "recentTasks" && Array.isArray(entry)) {
        if (!readable) ids.push(...entry.map((task) => task.id));
        return [key, entry.filter((task) => !readable || readable.has(task.id))];
      }
      if (!NAMED_TASKS.includes(key) || !entry?.id) return [key, walk(entry, readable)];
      if (!readable) ids.push(entry.id);
      return [key, !readable || readable.has(entry.id) ? entry : null];
    }));
  };
  walk(value);
  return ids.length === 0 ? value : walk(value, await readableTaskIds(db, req, ids)) as T;
}
