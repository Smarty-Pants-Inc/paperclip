import { isMuseWireProvider, isUuidLike, OWN_COMPUTER_PROVIDER, type InstanceSettings } from "@paperclipai/shared";
import { and, asc, desc, eq, gt, gte, inArray, isNotNull, isNull, lt, lte, ne, or, sql, type SQL } from "drizzle-orm";
import {
  activityLog, agentApiKeys, agents, agentWakeupRequests, chatCompletionDeliveries, chatTaskHandoffs, companies, companyMemberships, heartbeatRuns,
  dotAgentBindings, issueComments, issueRelations, issueRequirementLinks, issues, issueThreadInteractions, museAgentBindings, museMailboxItems, museRunnerAssignments, recordRequirements, runIdentityContexts, userCompanyPreferences, type Db,
} from "@paperclipai/db";
import { forbidden } from "../../errors.js";
import { nativeQuestionInteractionKey } from "../../services/native-runtime/native-question-key.js";
import { isExecutionForcedToKubernetes } from "../../services/execution-allowlist.js";

/**
 * An agent whose work is done by one person's own computer. It speaks the Muse
 * worker protocol, but it has its own provider name, switch and key, and one
 * rule the others do not have: only work that its owner started may reach it.
 */
export { isMuseWireProvider, OWN_COMPUTER_PROVIDER };
export type OwnComputerRefusal = "not_connected" | "not_owner" | "asked_by_other" | "starter_unknown";
type Reader = Pick<Db, "select">;
type AgentRef = { id: string; companyId: string; adapterType: string; adapterConfig: unknown };

export function isOwnComputerAgent(agent: Pick<AgentRef, "adapterType" | "adapterConfig">): boolean {
  return agent.adapterType === "paperclip_runner"
    && (agent.adapterConfig as Record<string, unknown> | null)?.provider === OWN_COMPUTER_PROVIDER;
}

export type OwnComputerPlacement = {
  companyId: string; agentId: string; bindingId: string; bindingGeneration: number;
};

export function configuredOwnComputer(agent: AgentRef): OwnComputerPlacement | null {
  if (!isOwnComputerAgent(agent)) return null;
  const { museBindingId, museBindingGeneration } = agent.adapterConfig as Record<string, unknown>;
  if (typeof museBindingId !== "string" || typeof museBindingGeneration !== "number") return null;
  return { companyId: agent.companyId, agentId: agent.id, bindingId: museBindingId, bindingGeneration: museBindingGeneration };
}

/** The exception is for a live controller connection, never just an adapter label or a saved run.
 * Compare the provider snapshot to the independent execution scope and current pairing at each fence. */
export async function isOwnComputerBinding(db: Reader, scope: { companyId: string; agentId: string },
  binding: OwnComputerPlacement, settings: Pick<InstanceSettings, "general" | "experimental"> | null): Promise<boolean> {
  if (!settings?.experimental.enableOwnComputer || !settings.experimental.enableNativeRunner ||
      isExecutionForcedToKubernetes(settings.general) || binding.companyId !== scope.companyId || binding.agentId !== scope.agentId ||
      !isUuidLike(binding.bindingId) || !Number.isSafeInteger(binding.bindingGeneration) || binding.bindingGeneration < 1) return false;
  const b = museAgentBindings;
  const now = new Date();
  const [live] = await db.select({ id: b.id }).from(b)
    .innerJoin(agents, and(eq(agents.companyId, b.companyId), eq(agents.id, b.agentId),
      eq(agents.adapterType, "paperclip_runner"), sql`${agents.adapterConfig}->>'provider' = 'own_computer'`,
      sql`${agents.adapterConfig}->>'museBindingId' = ${b.id}::text`,
      sql`${agents.adapterConfig}->>'museBindingGeneration' = ${b.generation}::text`))
    .innerJoin(companies, and(eq(companies.id, b.companyId), eq(companies.status, "active")))
    .innerJoin(companyMemberships, and(eq(companyMemberships.companyId, b.companyId), eq(companyMemberships.principalType, "user"),
      eq(companyMemberships.principalId, b.operatorId), eq(companyMemberships.status, "active")))
    .innerJoin(userCompanyPreferences, and(eq(userCompanyPreferences.companyId, b.companyId),
      eq(userCompanyPreferences.userId, b.operatorId), eq(userCompanyPreferences.primaryAgentId, b.agentId)))
    .innerJoin(agentApiKeys, and(eq(agentApiKeys.id, b.apiKeyId), eq(agentApiKeys.companyId, b.companyId),
      eq(agentApiKeys.agentId, b.agentId), eq(agentApiKeys.responsibleUserId, b.operatorId), isNull(agentApiKeys.revokedAt),
      or(isNull(agentApiKeys.expiresAt), gt(agentApiKeys.expiresAt, now))))
    .where(and(eq(b.companyId, scope.companyId), eq(b.agentId, scope.agentId), eq(b.id, binding.bindingId),
      eq(b.generation, binding.bindingGeneration), eq(b.kind, "own_computer"), eq(b.status, "ready"),
      isNotNull(b.receiverContactAt), isNotNull(b.verifiedReplyAt), isNull(b.revokedAt),
      or(isNull(b.qualificationExpiresAt), gt(b.qualificationExpiresAt, now))));
  return !!live;
}

/**
 * The owner's own yes to paid extra usage on their account, as this connection holds it. No agent setting speaks for it:
 * `allowUnmeteredProvider`, which other providers need, is neither set nor read for an own computer. The server only
 * saves the answer and passes it on. The program on the computer acts on it.
 */
export function paidUsageAllowed(connection: Pick<typeof museAgentBindings.$inferSelect,
  "operatorId" | "paidUsageAllowedByUserId" | "paidUsageAllowedAt">): boolean {
  return connection.paidUsageAllowedAt !== null && connection.paidUsageAllowedByUserId === connection.operatorId;
}

/**
 * The person an agent's questions belong to, because its work is done on that
 * person's own computer. Null for every other agent. It still answers while the
 * computer is disconnected: an open question stays that person's. A column, so
 * that a query which reads the company anyway can answer it too. Written with
 * aliases: a select from one table drops the table names of embedded columns.
 */
export const ownComputerPersonColumn = (companyId: string, agentId: string) => sql<string | null>`(
  select b.operator_id from muse_agent_bindings b
  join agents a on a.id = b.agent_id and a.company_id = b.company_id
  where b.company_id = ${companyId}::uuid and b.agent_id = ${agentId}::uuid and b.kind = ${OWN_COMPUTER_PROVIDER}
    and a.adapter_type = 'paperclip_runner' and a.adapter_config->>'provider' = ${OWN_COMPUTER_PROVIDER}
  order by b.generation desc limit 1)`;

export async function ownComputerPerson(db: Reader, companyId: string, agentId: string | null | undefined): Promise<string | null> {
  if (!agentId) return null;
  const [row] = await db.select({ ownerId: ownComputerPersonColumn(companyId, agentId) }).from(companies).where(eq(companies.id, companyId));
  return row?.ownerId ?? null;
}

/**
 * Answering such a question is limited to its addressee already. This covers
 * the ways to close one without an answer: the owner would lose the question.
 * The asking agent and the server's own upkeep may still close it.
 */
export async function assertMayCloseOwnComputerQuestion(db: Reader, question: { companyId: string; createdByAgentId: string | null },
  actor: { userId?: string | null; agentId?: string | null }): Promise<void> {
  if (!actor.userId && !actor.agentId || actor.agentId && actor.agentId === question.createdByAgentId) return;
  const ownerId = await ownComputerPerson(db, question.companyId, question.createdByAgentId);
  if (ownerId && (actor.agentId || actor.userId !== ownerId)) {
    throw forbidden("This comes from a person's own computer. Only that person can answer or close it.", { code: "own_computer_owner_only" });
  }
}

/** A protocol event identifies the request, not the person. Verify the durable
 * answer both when it is queued and when the computer asks for it. */
export async function assertOwnComputerAnswer(db: Reader, assignment: {
  companyId: string; agentId: string; runId: string;
}, ownerId: string, requestId: string) {
  const q = issueThreadInteractions;
  const [answer] = await db.select({ id: q.id }).from(q).where(and(
    eq(q.companyId, assignment.companyId), eq(q.createdByAgentId, assignment.agentId),
    eq(q.sourceRunId, assignment.runId), eq(q.kind, "ask_user_questions"),
    eq(q.idempotencyKey, nativeQuestionInteractionKey(assignment.runId, requestId)),
    eq(q.status, "answered"), eq(q.resolvedByUserId, ownerId), isNull(q.resolvedByAgentId), isNull(q.resolvedByRunId),
  ));
  if (!answer) throw forbidden("Only this computer's owner can answer its questions.", { code: "own_computer_owner_only" });
}

/** The person whose computer does this agent's work, or null while none is connected. */
export async function ownComputerOwner(db: Reader, agent: Pick<AgentRef, "id" | "companyId">): Promise<string | null> {
  const [binding] = await db.select({ ownerId: museAgentBindings.operatorId }).from(museAgentBindings).where(and(
    eq(museAgentBindings.companyId, agent.companyId), eq(museAgentBindings.agentId, agent.id),
    eq(museAgentBindings.kind, "own_computer"), isNull(museAgentBindings.revokedAt)));
  return binding?.ownerId ?? null;
}

/** A list of our own fixed words as an SQL array. */
const textArray = (words: string[]) => sql`${sql.param(words)}::text[]`;

type Request = {
  companyId: string; agentId: string; issueId: string | null; ownerId: string;
  actorType: string | null; actorId: string | null; askedAt: Date;
};

/** The mark of a refused start whose message nobody in the organization wrote: an email, a chat channel, another organization. */
export const FROM_OUTSIDE = "messageFromOutside";

/**
 * What somebody does on a task without asking for work on it: reading, their own Inbox, a message, a file beside it,
 * a label. Every other step counts as asking, also one that the server learns only later.
 */
const ASKS_FOR_NOTHING = "^issue\\.(read_|inbox_|file_resource_|attachment|work_product_|comment|queued_comment(_edited|_discarded|s_reordered)|"
  + "document_annotation_|thread_interaction_created|feedback_|kv_labels_|break_glass_read|tree_control_previewed|cross_issue_influence_|attribution_spoof_)";
const CHANGES_THAT_ASK_FOR_NOTHING = ["priority", "labels", "labelIds", "goalId", "statusVersion", "updatedAt"];
/** Of the owner and of the computer's own agent only a clear request counts, so that nobody else's step hides behind a small one of theirs. */
const REQUESTS_BY_ACTION = ["issue.monitor_scheduled", "issue.recovery_action_resolved", "issue.retry_requested"];
const CHANGES_THAT_REQUEST = ["status", "assigneeAgentId", "assigneeUserId", "blockedByIssueIds", "title", "description"];

/** So many steps of one instant are compared. Each list is read with one more, so that it shows when there are more. */
const SAME_INSTANT = 20;
/** Whether this list, newest first, may have lost a step of that instant. In milliseconds: the database sorts more finely, but that says nothing about who was last. */
const maybeCutOff = (rows: Array<{ askedAt: Date }>, at: number) => rows.length > SAME_INSTANT && rows.at(-1)!.askedAt.getTime() === at;

/**
 * A continuation inherits the last request, including a refused one. A plain
 * comment by somebody else does not move the task. A reopen or answer does,
 * and so does a message from outside the organization, because it reopens a
 * finished task without a trace of its own. Many steps wake nobody (a timer, a
 * recovery decision, changed blockers) and are only in the activity log.
 */
async function lastRequest(db: Reader, scope: Request, parts: string[], before?: Date) {
  const w = agentWakeupRequests;
  const wakes = await db.select({
    actorType: w.requestedByActorType, actorId: w.requestedByActorId, askedAt: w.requestedAt,
    outside: sql<boolean>`coalesce(${w.payload}->>'${sql.raw(FROM_OUTSIDE)}' = 'true', false) or ${writtenByAnEvent(sql`a.id = agent_wakeup_requests.id`, scope.companyId)}`,
  }).from(w).where(and(
    eq(w.companyId, scope.companyId), eq(w.agentId, scope.agentId),
    before ? lt(w.requestedAt, before) : undefined,
    sql`coalesce(${w.payload}->>'issueId', ${w.payload}->>'taskId',
      ${w.payload} #>> '{_paperclipWakeContext,issueId}', ${w.payload} #>> '{_paperclipWakeContext,taskId}') = ${scope.issueId}`,
    or(sql`${w.payload}->>'${sql.raw(FROM_OUTSIDE)}' = 'true'`, and(inArray(w.requestedByActorType, ["user", "agent"]),
      sql`(coalesce(${w.payload}->>'refusedReason', ${w.reason}, '') not in ('issue_commented', 'issue_comment_mentioned')
        or ${w.payload}->>'interactionId' is not null
        or (${w.requestedByActorType} = 'user' and ${w.requestedByActorId} = ${scope.ownerId}))`)),
  )).orderBy(desc(w.requestedAt)).limit(SAME_INSTANT + 1);
  const log = activityLog, changes = sql`${log.details}->'changes'`;
  const theirs = or(and(eq(log.actorType, "user"), eq(log.actorId, scope.ownerId)), and(eq(log.actorType, "agent"), eq(log.actorId, scope.agentId)));
  const moves = await db.select({
    actorType: log.actorType, actorId: log.actorId, askedAt: log.createdAt,
  }).from(log).where(and(
    eq(log.companyId, scope.companyId), eq(log.entityType, "issue"), eq(log.entityId, scope.issueId!),
    ne(log.actorType, "system"), before ? lt(log.createdAt, before) : undefined,
    sql`case when ${theirs}
      then (${log.action} = 'issue.updated' and coalesce(${changes} ?| ${textArray(CHANGES_THAT_REQUEST)}, false))
        or (${log.actorType} = 'user' and ${log.action} = any(${textArray(REQUESTS_BY_ACTION)}))
      when ${log.action} = 'issue.updated' then jsonb_typeof(${changes}) is distinct from 'object'
        or exists (select 1 from jsonb_object_keys(case when jsonb_typeof(${changes}) = 'object' then ${changes} else '{}'::jsonb end) key
          where key <> all(${textArray(CHANGES_THAT_ASK_FOR_NOTHING)}))
      else ${log.action} !~ ${ASKS_FOR_NOTHING} end`,
  )).orderBy(desc(log.createdAt)).limit(SAME_INSTANT + 1);
  const put = await whoPutParts(db, scope, parts, before);
  if (!put) return null;
  const steps: Array<{ actorType: string | null; actorId: string | null; askedAt: Date; outside?: boolean }> = [...wakes, ...moves, ...put.steps];
  const at = Math.max(...steps.map(step => step.askedAt.getTime())), last = steps.filter(step => step.askedAt.getTime() === at), [latest] = last;
  // Nobody knows which of several steps of one instant came last. Then all of them have to be the same person's.
  if (!latest || [wakes, moves, put.moves].some(rows => maybeCutOff(rows, at)) || last.some(step => step.outside || step.actorType !== latest.actorType || step.actorId !== latest.actorId)) return null;
  // The task waited for a record, and somebody's change let it go on after that request. Only the owner's own yes is known.
  const link = issueRequirementLinks, needed = recordRequirements;
  const [letGo] = await db.select({ id: needed.id }).from(link).innerJoin(needed, eq(needed.id, link.recordRequirementId)).where(and(
    eq(link.companyId, scope.companyId), eq(link.issueId, scope.issueId!), eq(link.role, "blocked_by"), gt(needed.resolvedAt, latest.askedAt),
    before ? lt(needed.resolvedAt, before) : undefined, ne(sql`coalesce(${needed.resolvedByUserId}, '')`, scope.ownerId))).limit(1);
  if (letGo) return null;
  return latest;
}

/**
 * Who put a part under the task, moved it there, opened it again, or made the task wait for it. The server saves each of
 * these on the part and goes on by itself when the part is done, so they count as steps on this task. Looked at are the
 * parts that a start names, and everything that the task waits for. Null if nobody knows who put one of the named parts.
 */
async function whoPutParts(db: Reader, scope: Request, parts: string[], before?: Date) {
  const steps: Array<{ actorType: string; actorId: string; askedAt: Date }> = [], link = issueRelations, log = activityLog;
  const by = (row: { agentId: string | null; userId: string | null; at: Date }) => {
    if (!row.agentId && !row.userId) return false;
    if (!before || row.at < before) steps.push({ actorType: row.agentId ? "agent" : "user", actorId: (row.agentId ?? row.userId)!, askedAt: row.at });
    return true;
  };
  // A link without a name was set by the server itself.
  (await db.select({ agentId: link.createdByAgentId, userId: link.createdByUserId, at: link.createdAt }).from(link)
    .where(and(eq(link.companyId, scope.companyId), eq(link.relatedIssueId, scope.issueId!), eq(link.type, "blocks")))).forEach(by);
  if (!parts.length) return { steps, moves: [] };
  const found = await db.select({ id: issues.id, agentId: issues.createdByAgentId, userId: issues.createdByUserId, at: issues.createdAt, originKind: issues.originKind })
    .from(issues).where(and(eq(issues.companyId, scope.companyId), inArray(issues.id, parts)));
  // The server's own look at whether the task still moves is no part that somebody put there.
  if (found.length < parts.length || !found.every(part => part.originKind === "task_watchdog" || by(part))) return null;
  const previous = sql`${log.details}->'_previous'`;
  const moves = await db.select({ actorType: log.actorType, actorId: log.actorId, askedAt: log.createdAt }).from(log).where(and(
    eq(log.companyId, scope.companyId), eq(log.entityType, "issue"), inArray(log.entityId, found.filter(part => part.originKind !== "task_watchdog").map(part => part.id)),
    ne(log.actorType, "system"), before ? lt(log.createdAt, before) : undefined,
    sql`(${log.details}->'changes' ? 'parentId' or ${previous} ? 'parentId' or ${log.details}->>'reopened' = 'true'
      or coalesce(${log.details}->'changes'->'status'->>'from', ${previous}->>'status', '') in ('done', 'cancelled'))`,
  )).orderBy(desc(log.createdAt)).limit(SAME_INSTANT + 1);
  return { steps: [...steps, ...moves], moves };
}

/**
 * A message that one of GitHub's events wrote by itself. It carries the name of whoever set that up, and nobody asked for
 * anything with it. Written with plain table names: a select from one table drops those of embedded columns.
 */
const writtenByAnEvent = (which: SQL, companyId: string) => sql<boolean>`exists (select 1 from chat_actions a join chat_deliveries d on d.id = a.delivery_id
  where a.company_id = ${companyId}::uuid and a.kind = 'inbound_wakeup' and ${which} and (d.normalized_event ? 'githubAutomatic' or d.normalized_event ? 'githubIssue'))`;

/** Who wrote these messages. `people` are the ones that somebody in the organization wrote, `events` whether one of GitHub's events wrote one. */
async function whoWrote(db: Reader, companyId: string, ids: string[]) {
  const c = issueComments;
  const rows = await db.select({ userId: c.authorUserId, agentId: c.authorAgentId,
    event: writtenByAnEvent(sql`a.payload->>'issueId' = issue_comments.issue_id::text and a.payload->>'commentId' = issue_comments.id::text`, companyId) }).from(c)
    .where(and(eq(c.companyId, companyId), inArray(c.id, ids)));
  return { people: rows.filter(row => (row.userId || row.agentId) && !row.event), events: rows.some(row => row.event) };
}

type Start = { payload?: unknown; contextSnapshot?: unknown; actorId?: string | null };
const record = (value: unknown) => value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
const list = (value: unknown): unknown[] => Array.isArray(value) ? value : [];
const uuids = (values: unknown[]) => [...new Set(values.filter((id): id is string => typeof id === "string" && isUuidLike(id)))];
const idsIn = (value: Record<string, unknown>) => [value.commentId, value.wakeCommentId, ...list(value.wakeCommentIds)];

/** The server's own notice that a part of the task was stopped. It counts for whoever stopped that part, not for its writer. */
const isStopNotice = (wake: Record<string, unknown>, actorId?: string | null) =>
  actorId === "issue_stop_relay" || !!wake.stoppedBy && !!actorId?.startsWith("native-status-wake-dispatch:");

/** Everything a start says about its task, in the saved request and in the run. */
const contextOf = ({ payload, contextSnapshot }: Start) => ({ ...record(record(payload)._paperclipWakeContext), ...record(contextSnapshot) });

/**
 * The parts of the task that this start reports about: done or cancelled, no longer in its way, stuck, or stopped by the server. One start can
 * carry several, and it names only the last one apart. Every one counts, so the order in which they ended decides nothing. A person's stop is a
 * step of its own.
 */
function partsOf(start: Start): string[] {
  const wake = record(start.payload), stoppedByServer = record(wake.stoppedBy).actorType === "system";
  return uuids([wake, contextOf(start)].flatMap(from => [from.completedChildIssueId, ...list(from.childIssueIds), ...list(from.childIssueSummaries).map(part => record(part).id),
    from.resolvedBlockerIssueId, ...list(from.blockerIssueIds), from.stalledIssueId, record(from.blockerStall).stalledIssueId, stoppedByServer ? from.childIssueId : null]));
}

/**
 * The tasks that a chat handed on and now hears about. The first report starts the turn, and the turn takes along every other one that waits by
 * then. So until it has taken them, all that wait count.
 */
async function tasksReportedToChat(db: Reader, input: Request, start: Start): Promise<string[]> {
  const wake = record(start.payload), context = contextOf(start), d = chatCompletionDeliveries, h = chatTaskHandoffs;
  const ids = uuids([...list(wake.chatCompletionDeliveryIds), ...list(context.chatCompletionDeliveryIds)]);
  if (!ids.length || !input.issueId) return [];
  const rows = await db.select({ taskId: d.taskId }).from(d).innerJoin(h, eq(h.taskId, d.taskId)).where(and(eq(d.companyId, input.companyId), eq(h.conversationId, input.issueId),
    or(inArray(d.id, ids), Array.isArray(context.chatCompletionUpdates) ? undefined : inArray(d.status, ["pending", "queued"]))));
  return uuids(rows.map(row => row.taskId));
}

/** The messages a start was made for. A retry of a run also carries what others wrote meanwhile, and that starts nothing. */
function messagesOf(start: Start): string[] {
  const wake = record(start.payload), context = contextOf(start);
  return isStopNotice(wake, start.actorId) ? [] : uuids([...idsIn(wake), ...(context.retryOfRunId ? [] : idsIn(context))]);
}

/** Whether a start came for a message that nobody in the organization wrote. */
export const isFromOutside = async (db: Reader, companyId: string, start: Start): Promise<boolean> => {
  const ids = messagesOf(start);
  if (!ids.length) return false;
  return (await whoWrote(db, companyId, ids)).people.length < ids.length;
};

/**
 * What the server starts by itself for a message, an answer or a plugin counts for whoever that came from, not for
 * the last person who asked. The server names the owner as responsible for all of these.
 */
async function refusalForCause(db: Reader, input: Request, start: Start, way: Way): Promise<OwnComputerRefusal | null> {
  const wake = record(start.payload), context = contextOf(start);
  // The server signs its own starts with a word or with nothing. An id is a plugin or somebody in a chat channel.
  if (wake.pluginId || context.pluginId || input.actorId && isUuidLike(input.actorId)) return "starter_unknown";
  if (isStopNotice(wake, input.actorId)) {
    const by = record(wake.stoppedBy);
    if (by.actorType === "system") return null;
    if (by.actorType !== "user" && by.actorType !== "agent" || typeof by.actorId !== "string") return "starter_unknown";
    return refusalForRequester(db, { ...input, actorType: by.actorType, actorId: by.actorId }, {}, way);
  }
  const ids = messagesOf(start);
  if (ids.length) {
    const { people: authors } = await whoWrote(db, input.companyId, ids);
    const hers = authors.some(author => author.userId === input.ownerId && !author.agentId)
      || authors.length === ids.length && authors.every(author => author.agentId === input.agentId);
    if (!hers) return authors.length === ids.length ? "asked_by_other" : "starter_unknown";
  }
  // Of several answers in one start, one has to be the owner's. Who answered last is a step on the task, and lastRequest finds it.
  const answers = uuids([wake.interactionId, ...list(wake.interactionIds), context.interactionId, ...list(context.interactionIds)]);
  if (answers.length) {
    const by = await db.select({ userId: issueThreadInteractions.resolvedByUserId }).from(issueThreadInteractions)
      .where(and(eq(issueThreadInteractions.companyId, input.companyId), inArray(issueThreadInteractions.id, answers)));
    if (by.some(answer => answer.userId && answer.userId !== input.ownerId) && !by.some(answer => answer.userId === input.ownerId)) return "asked_by_other";
  }
  return null;
}

/** The turns that one question about a start has looked at, on its way back to the person who began it. True once a turn is known to be the owner's. */
type Way = { back: boolean; turns: Map<string, boolean> };
const newWay = (): Way => ({ back: false, turns: new Map() });
/** Long work hands on many times. Whoever needs more turns than this to find the beginning gets a no. */
const MOST_TURNS_ON_THE_WAY = 100;

/**
 * Whether somebody else can act as this agent at that moment: with a saved key of it, or because their own program does its
 * work. Then a step of the agent proves nothing about its turn. A key belongs to the person who made it.
 */
async function othersActAsAgent(db: Reader, scope: { companyId: string; askingAgentId: string; at: Date; ownerId: string }): Promise<boolean> {
  const { companyId, askingAgentId, at, ownerId } = scope, k = agentApiKeys;
  const [key] = await db.select({ id: k.id }).from(k).where(and(eq(k.companyId, companyId), eq(k.agentId, askingAgentId), lte(k.createdAt, at),
    or(isNull(k.revokedAt), gte(k.revokedAt, at)), or(isNull(k.expiresAt), gte(k.expiresAt, at)), ne(sql`coalesce(${k.responsibleUserId}, '')`, ownerId))).limit(1);
  if (key) return true;
  for (const b of [museAgentBindings, dotAgentBindings]) {
    const [worker] = await db.select({ id: b.id }).from(b).where(and(eq(b.companyId, companyId), eq(b.agentId, askingAgentId), lte(b.createdAt, at),
      or(isNull(b.revokedAt), gte(b.revokedAt, at)), ne(b.operatorId, ownerId))).limit(1);
    if (worker) return true;
  }
  return false;
}

/**
 * The state of the rules in this file. An offer to a computer saves it, in the same transaction in which it asks these rules.
 * Raise it with every rule here that gets stricter. An offer with another number, or without one, proves nothing about who asked:
 * its turn is traced back like every other.
 */
export const OWNER_RULES = 1;

/** Whether a turn went out to this person's own computer under these very rules. Only a start of theirs gets that far, so the way back ends there. */
async function wentOutToOwnersComputer(db: Reader, turn: { id: string; companyId: string; agentId: string }, ownerId: string): Promise<boolean> {
  const a = museRunnerAssignments, b = museAgentBindings, offer = museMailboxItems;
  const [work] = await db.select({ id: a.id }).from(a).innerJoin(b, eq(b.id, a.bindingId))
    .innerJoin(offer, and(eq(offer.assignmentId, a.id), eq(offer.companyId, a.companyId), eq(offer.bindingId, a.bindingId),
      eq(offer.bindingGeneration, a.bindingGeneration), eq(offer.kind, "assignment"),
      sql`${offer.references}->>'ownerRules' = ${String(OWNER_RULES)}`))
    .where(and(eq(a.companyId, turn.companyId), eq(a.runId, turn.id), eq(a.agentId, turn.agentId), isNotNull(a.claimedAt), eq(b.kind, "own_computer"), eq(b.operatorId, ownerId))).limit(1);
  return work !== undefined;
}

/**
 * An agent's request counts as the owner's only when every turn that agent had
 * open at that moment was the owner's. The task's own origin says nothing here:
 * a teammate's agent can move a task that the owner's agent once created.
 */
async function askedInOwnersTurn(db: Reader, scope: { companyId: string; askingAgentId: string; at: Date; ownerId: string }, way: Way): Promise<OwnComputerRefusal | null> {
  const { companyId, askingAgentId, ownerId, at } = scope;
  if (!isUuidLike(askingAgentId)) return "starter_unknown";
  const owners = await db.select({ creator: agents.createdByUserId, primaryFor: userCompanyPreferences.userId })
    .from(agents).leftJoin(userCompanyPreferences, and(eq(userCompanyPreferences.companyId, agents.companyId),
      eq(userCompanyPreferences.primaryAgentId, agents.id)))
    .where(and(eq(agents.companyId, companyId), eq(agents.id, askingAgentId)));
  if (!owners.length || owners.some(row => (row.primaryFor ?? row.creator) !== ownerId)) return "asked_by_other";

  if (await othersActAsAgent(db, scope)) return "asked_by_other";

  // Responsibility is not a start. Follow the wake for every overlapping
  // turn back to its requester; a timer or a default identity is not proof.
  const r = heartbeatRuns;
  const turns = await db.select({
    id: r.id, companyId: r.companyId, agentId: r.agentId, responsibleUserId: r.responsibleUserId,
    wakeupRequestId: r.wakeupRequestId, nativeIssueId: r.nativeIssueId, issueId: r.issueId,
    contextSnapshot: r.contextSnapshot, source: r.invocationSource,
  }).from(r).where(and(eq(r.companyId, companyId), eq(r.agentId, askingAgentId),
    lte(r.startedAt, at), or(isNull(r.finishedAt), gte(r.finishedAt, at)))).limit(17);
  if (!turns.length || turns.length > 16) return "starter_unknown";
  // Somebody else's message can join a turn that runs already. From then on the agent works for both.
  const identity = runIdentityContexts;
  const [joined] = await db.select({ id: identity.id }).from(identity).where(and(eq(identity.companyId, companyId),
    inArray(identity.runId, turns.map(turn => turn.id)), eq(identity.status, "accepted"),
    or(lte(identity.acceptedAt, at), and(isNull(identity.acceptedAt), lte(identity.createdAt, at))), ne(sql`coalesce(${identity.responsibleUserId}, '')`, ownerId))).limit(1);
  if (joined) return "asked_by_other";
  for (const turn of turns) {
    if (!turn.responsibleUserId || turn.source === "timer" || turn.contextSnapshot?.executionIdentityCause === "company_default") return "starter_unknown";
    if (turn.responsibleUserId !== ownerId) return "asked_by_other";
    const known = way.turns.get(turn.id);
    if (known) continue;
    if (known === false || way.turns.size >= MOST_TURNS_ON_THE_WAY) return "starter_unknown";
    way.turns.set(turn.id, false);
    const refusal = await wentOutToOwnersComputer(db, turn, ownerId) ? null : await refusalForWake(db, turn, ownerId, { ...way, back: true });
    if (refusal) return refusal;
    way.turns.set(turn.id, true);
  }
  return null;
}

/** Who asked, judged alike when a wake-up is made and when its run reaches the computer. */
async function refusalForRequester(db: Reader, input: Request, start: Start, way = newWay()): Promise<OwnComputerRefusal | null> {
  if (input.actorType === "user") {
    if (input.actorId !== input.ownerId) return input.actorId ? "asked_by_other" : "starter_unknown";
    // GitHub's events carry her name if she stands behind that connection. Like a schedule, they start nothing on her computer.
    // Somebody else's message beside it changes nothing about that.
    const ids = messagesOf(start), { people, events } = ids.length ? await whoWrote(db, input.companyId, ids) : { people: [], events: false };
    return ids.length && (!people.length || events && !people.some(author => author.userId === input.ownerId && !author.agentId)) ? "starter_unknown" : null;
  }
  if (input.actorType === "agent") {
    return input.actorId ? askedInOwnersTurn(db, { companyId: input.companyId, askingAgentId: input.actorId, at: input.askedAt, ownerId: input.ownerId }, way) : "starter_unknown";
  }
  if (!input.issueId || (input.actorType !== "system" && input.actorType !== null)) return "starter_unknown";
  const refusal = await refusalForCause(db, input, { ...start, actorId: input.actorId }, way);
  if (refusal) return refusal;
  // Recheck the current task at every fence. For an agent's earlier turn,
  // only a request that already existed when that turn started can explain it.
  const parts = uuids([...partsOf(start), ...await tasksReportedToChat(db, input, start)]);
  const request = await lastRequest(db, input, parts, way.back ? input.askedAt : undefined);
  return request ? refusalForRequester(db, { ...input, ...request }, {}, { ...way, back: true }) : "starter_unknown";
}

/**
 * Whether a wake-up without a message is the owner's start, whoever the task
 * belongs to: the owner gives a teammate's task to their own agent, or the
 * server carries on what the owner last started there. Its run then belongs to
 * the owner. A wake-up that carries a message always belongs to its author.
 */
export async function ownerStartsTask(db: Reader, input: {
  agent: AgentRef; issueId: string | null; payload: unknown; contextSnapshot: Record<string, unknown>; actorType: string | null; actorId: string | null;
}): Promise<string | null> {
  if (!input.issueId || messagesOf({ payload: input.payload, contextSnapshot: { ...input.contextSnapshot, retryOfRunId: null } }).length) return null;
  const ownerId = await ownComputerOwner(db, input.agent);
  return ownerId && !await refusalForRequester(db, { ...input, askedAt: new Date(), companyId: input.agent.companyId, agentId: input.agent.id, ownerId }, input)
    ? ownerId : null;
}

/** First check, when a wake-up is made: refuses early and with a reason. The task or message itself stays saved. */
export async function refuseOwnComputerWake(db: Reader, input: {
  agent: AgentRef; issueId: string | null; responsibleUserId: string | null; identityCause: string | null;
  actorType: string | null; actorId: string | null; payload?: unknown; contextSnapshot?: unknown;
}): Promise<OwnComputerRefusal | null> {
  const ownerId = await ownComputerOwner(db, input.agent);
  if (!ownerId) return "not_connected";
  if (!input.responsibleUserId || input.identityCause === "company_default") return "starter_unknown";
  if (input.responsibleUserId !== ownerId) return "not_owner";
  return refusalForRequester(db, { ...input, askedAt: new Date(), companyId: input.agent.companyId, agentId: input.agent.id, ownerId }, input);
}

/**
 * The server repeats some requests until they are carried out: its own safety
 * nets, and the delivery of a saved answer. A repeat is counted on the refusal
 * that is already saved. It is not a new request, so a teammate's old answer
 * never outranks what the owner asked for since then.
 */
export async function countRepeatedRefusal(db: Pick<Db, "select" | "update">, input: {
  companyId: string; agentId: string; issueId: string | null; reason: string; refusedReason: string | null;
  actorType: string | null; actorId: string | null; interactionId: string | null;
}): Promise<boolean> {
  if (!input.issueId || (input.actorType === "user" || input.actorType === "agent") && !input.interactionId) return false;
  const [saved] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.agentId, input.agentId),
    eq(agentWakeupRequests.status, "skipped"), eq(agentWakeupRequests.reason, input.reason),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`,
    sql`${agentWakeupRequests.payload}->>'refusedReason' is not distinct from ${input.refusedReason}`,
    sql`${agentWakeupRequests.payload}->>'interactionId' is not distinct from ${input.interactionId}`,
    sql`${agentWakeupRequests.requestedByActorId} is not distinct from ${input.actorId}`,
  )).orderBy(desc(agentWakeupRequests.requestedAt)).limit(1);
  if (!saved) return false;
  await db.update(agentWakeupRequests).set({ coalescedCount: sql`${agentWakeupRequests.coalescedCount} + 1`, updatedAt: new Date() })
    .where(and(eq(agentWakeupRequests.id, saved.id), eq(agentWakeupRequests.companyId, input.companyId),
      eq(agentWakeupRequests.agentId, input.agentId)));
  return true;
}

type RunRef = Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId" | "responsibleUserId" | "wakeupRequestId" | "nativeIssueId" | "issueId" | "contextSnapshot">;

/** Who asked for a run, from the wake-up it was started for. A run without one cannot be traced to anybody. */
async function refusalForWake(db: Reader, run: RunRef, ownerId: string, way = newWay()): Promise<OwnComputerRefusal | null> {
  const [wake] = run.wakeupRequestId ? await db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.id, run.wakeupRequestId), eq(agentWakeupRequests.companyId, run.companyId),
    eq(agentWakeupRequests.agentId, run.agentId))) : [];
  if (!wake) return "starter_unknown";
  const context = (run.contextSnapshot ?? {}) as Record<string, unknown>;
  return refusalForRequester(db, { companyId: run.companyId, agentId: run.agentId, ownerId,
    issueId: run.nativeIssueId ?? run.issueId ?? (typeof context.issueId === "string" ? context.issueId : null),
    actorType: wake.requestedByActorType, actorId: wake.requestedByActorId, askedAt: wake.requestedAt },
    { payload: wake.payload, contextSnapshot: context }, way);
}

/**
 * Second check, when a queued run is about to start. Many paths queue a run
 * without the first check. Refusing here launches nothing and frees the agent
 * for its owner's work at once.
 */
export async function refuseOwnComputerStart(db: Reader, run: RunRef): Promise<OwnComputerRefusal | null> {
  const ownerId = await ownComputerOwner(db, { id: run.agentId, companyId: run.companyId });
  if (!ownerId) return "not_connected";
  if (!run.responsibleUserId || (run.contextSnapshot as Record<string, unknown> | null)?.executionIdentityCause === "company_default") return "starter_unknown";
  if (run.responsibleUserId !== ownerId) return "not_owner";
  return refusalForWake(db, run, ownerId);
}

/**
 * How many of the task's messages the offered text does not hold whole: left
 * out, or shortened in the middle. The computer declines such work instead of
 * missing a correction. Both sides come from what the run saved when its text
 * was built. Null when that is not known; the computer treats it like a gap.
 */
export function messagesLeftOut(run: Pick<typeof heartbeatRuns.$inferSelect, "contextSnapshot" | "runnerProfileJson">): number | null {
  const record = (value: unknown) => value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : null;
  const continuation = record(record(run.contextSnapshot)?.executionContinuation);
  if (!continuation) return 0;
  const delivered = record(record(run.runnerProfileJson)?.nativeDeliveredContinuationMessages);
  if (!delivered || !Array.isArray(continuation.messages)) return null;
  return continuation.messages.map(record)
    .filter(message => message?.deleted !== true && (typeof message?.id !== "string" || !Object.hasOwn(delivered, message.id))).length;
}

/**
 * The deciding check. Every offer to the computer and every later step of the
 * work passes here, whichever of the server's paths queued the run. It reads
 * only saved records and refuses whatever it cannot trace to the owner.
 */
export async function refuseOwnComputerRun(db: Reader, input: {
  run: RunRef & Pick<typeof heartbeatRuns.$inferSelect, "activeIdentityContextId">;
  ownerId: string;
}): Promise<OwnComputerRefusal | null> {
  const { run, ownerId } = input;
  if (!run.responsibleUserId) return "starter_unknown";
  if (run.responsibleUserId !== ownerId) return "not_owner";
  const contexts = await db.select().from(runIdentityContexts).where(and(
    eq(runIdentityContexts.companyId, run.companyId), eq(runIdentityContexts.runId, run.id), eq(runIdentityContexts.status, "accepted"),
  )).orderBy(asc(runIdentityContexts.revision));
  const active = contexts.find(context => context.id === run.activeIdentityContextId);
  if (!active || contexts.some(context => context.cause === "company_default")) return "starter_unknown";
  // Everybody whose message joined this turn. Who came last decides nothing: with somebody else among them it works for both.
  if (contexts.some(context => context.responsibleUserId !== ownerId)) return "not_owner";
  return refusalForWake(db, run, ownerId);
}
