import { createHash } from "node:crypto";
import { and, asc, eq, inArray, isNotNull, isNull, lte, or, sql } from "drizzle-orm";
import {
  agentApiKeys,
  agentWakeupRequests,
  agents,
  heartbeatRuns,
  issueComments,
  issues,
  nativeRunResults,
  primaryAgentLinkAuditEvents,
  primaryAgentLinkMessages,
  primaryAgentLinks,
  type Db,
} from "@paperclipai/db";
import {
  PRIMARY_AGENT_LINK_CLOCK_SKEW_SECONDS,
  PRIMARY_AGENT_LINK_DELIVERY_DEADLINE_MS,
  PRIMARY_AGENT_LINK_MESSAGE_MAX_CHARS,
  PRIMARY_AGENT_LINK_MESSAGE_REFUSAL_CODES as CODES,
  PRIMARY_AGENT_LINK_MESSAGE_WAKE_REASON,
  PRIMARY_AGENT_LINK_MESSAGES_IN_ALL,
  PRIMARY_AGENT_LINK_MESSAGES_PER_HOUR,
  PRIMARY_AGENT_LINK_ORIGIN_KIND,
  PRIMARY_AGENT_LINK_PEER_CODE_UNRECOGNIZED,
  PRIMARY_AGENT_LINK_REFUSAL_CODES,
  PRIMARY_AGENT_LINK_REPEATED_SEND_ATTEMPTS,
  PRIMARY_AGENT_LINK_REPLIES_WITHOUT_PERSON,
  PRIMARY_AGENT_LINK_RETRIABLE_EXCHANGE_CODES,
  PRIMARY_AGENT_LINK_RETRY_SCHEDULE_MS,
  PRIMARY_AGENT_LINK_STORED_BLOCKS,
  PRIMARY_AGENT_LINK_TERMINAL_EXCHANGE_CODES,
  PRIMARY_AGENT_LINK_WAKE_MAX_ATTEMPTS,
  PRIMARY_AGENT_LINK_WAKE_RETRY_DEADLINE_MS,
  agentApiKeyScopeSchema,
  isUuidLike,
  sendPrimaryAgentLinkMessageSchema,
  type AgentApiKeyScope,
  type PrimaryAgentLinkForAgent,
  type PrimaryAgentLinkMessageReceipt,
  type PrimaryAgentLinkMessageState,
  type PrimaryAgentLinkRunningWork,
} from "@paperclipai/shared";
import { HttpError } from "../errors.js";
import { contentFreeError, logger } from "../middleware/logger.js";
import { agentRunWritesRevoked } from "../agent-run-cancellation.js";
import { redactSensitiveText } from "../redaction.js";
import { canActorReadIssuePrivacy, currentPrimaryAgentLinkSender, primaryAgentOwners, type AuthorizationActor } from "./authorization.js";
import { notifyDeliveryWork, DELIVERY_QUEUES } from "./delivery-work-notifications.js";
import type { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { issueService } from "./issues.js";
import { readNativeReviewAssignmentContext } from "./native-runtime/native-review-participant.js";
import { nativeRunKeyScope } from "./native-runtime/native-skill-test-scope.js";
import {
  PrimaryAgentLinkTrustError,
  attachedHalf,
  registerPrimaryAgentLinkExchangeKind,
  sendPrimaryAgentLinkEnvelope,
  sha256Hex,
  type PrimaryAgentLinkExchangeAnswer,
  type PrimaryAgentLinkExchangeHandler,
  type PrimaryAgentLinkRow,
} from "./primary-agent-link-trust.js";
import {
  announcePrimaryAgentLinkState,
  evaluatePrimaryAgentLink,
  recordPrimaryAgentLinkAudit,
  recordPrimaryAgentLinkPeerAnswer,
  registerPrimaryAgentLinkRunningWorkReader,
  registerPrimaryAgentLinkStopHandler,
  registerPrimaryAgentLinkWaitsForPersonReader,
  type PrimaryAgentLinkEvaluation,
} from "./primary-agent-links.js";
import { linkCompanyIds } from "./primary-agent-link-storage.js";
import { isPersonalDashboardConversation } from "./responsibility-privacy.js";
import { resolveActorSourceTrustForIssue } from "./source-trust.js";
import { redactionForms, registeredSecretValuesForRuns } from "./run-secret-redaction.js";
import { postgresErrorCode, retryTransientLockContention } from "./transient-lock-contention.js";

/**
 * Messages between one person's primary agents in two companies, over their link: the send, the receipt on the
 * other server, the thread each server keeps for the person, the one wake each delivered message owes, and the
 * outbox that retries a message the other server has not answered.
 *
 * The text lives only in the thread's comments. Audit rows, activity and logs carry ids, results and reasons.
 */

const SYSTEM_ACTOR = { actorType: "system" as const, actorId: "primary-agent-link" };
function readNonEmptyString(value: unknown): string | null {
  return typeof value === "string" && value.trim().length > 0 ? value : null;
}
const SEND_ATTEMPTS = 3;
const OUTBOX_BATCH = 20;
const THREAD_TITLE = "Messages with your primary agent in another company";
/** The sending request makes the first attempt; the outbox takes a message over only after this long. */
const FIRST_ATTEMPT_GRACE_MS = 30_000;
/** An attempt still marked as with the transport after this long was left by a stopped process. */
const IN_FLIGHT_STALE_MS = 5 * 60_000;
/**
 * The reason on a waiting message that left this server at least once and got no answer: the other server may have it. It
 * is never called cancelled or refused until that server has said that it does not have it.
 */
const UNANSWERED = "may_have_arrived";
/** How soon such a message is looked at again while its link rests. Nothing is sent then. */
const UNANSWERED_REST_MS = 60_000;

/** A refusal of an agent's message route, answered as `{ error, code }`. */
export class PrimaryAgentLinkMessageRefusal extends HttpError {
  constructor(status: number, readonly code: string, message: string) {
    super(status, message, { code });
  }
}
const refuse = (status: number, code: string, message: string) => new PrimaryAgentLinkMessageRefusal(status, code, message);

/**
 * A failed statement quotes its values, the message among them. Whichever road called, only the fault's type, code and
 * stack frames leave this layer; a refusal of ours passes as it is.
 */
async function withoutContent<T>(work: () => Promise<T>): Promise<T> {
  try {
    return await work();
  } catch (error) {
    if (error instanceof HttpError || error instanceof PrimaryAgentLinkTrustError) throw error;
    const code = postgresErrorCode(error);
    throw Object.assign(contentFreeError(error), code ? { code } : {});
  }
}

/** A name-based UUID (version 5 layout) derived from text, so the same inputs always give the same id. */
function uuidFrom(text: string) {
  const hex = createHash("sha256").update(text).digest("hex");
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-5${hex.slice(13, 16)}-${((parseInt(hex[16]!, 16) & 3) | 8).toString(16)}${hex.slice(17, 20)}-${hex.slice(20, 32)}`;
}

export function primaryAgentLinkMessageId(linkId: string, sourceTaskId: string, idempotencyKey: string) {
  return uuidFrom(`${linkId}:${sourceTaskId}:${idempotencyKey}`);
}

function wakeKey(companyId: string, linkId: string, messageId: string) {
  return `primary-agent-link-wake:${companyId}:${linkId}:${messageId}`;
}

// ---- What each assembled server lends this layer: its heartbeat (for wakes) and its outbox worker ----

type Wakeup = (agentId: string, options: Record<string, unknown>) => Promise<unknown>;
const wakeups = new WeakMap<object, Wakeup>();

// ---- Actors ----

export type PrimaryAgentLinkMessageActor = {
  companyId: string;
  agentId: string;
  runId: string;
  agentApiKeyId?: string | null;
  keyScope?: AgentApiKeyScope | null;
  onBehalfOfUserId?: string | null;
  authorizingUserId?: string | null;
  source?: AuthorizationActor["source"];
};

function runTask(run: typeof heartbeatRuns.$inferSelect) {
  return run.nativeIssueId ?? run.issueId ?? run.contextSnapshot?.issueId ?? run.contextSnapshot?.taskId;
}

function standardScope(actor: PrimaryAgentLinkMessageActor) {
  const scope = agentApiKeyScopeSchema.safeParse(actor.keyScope ?? { kind: "standard" });
  if (!scope.success || scope.data.kind !== "standard") {
    throw refuse(403, CODES.scopedCredential, "Only a standard agent credential can use primary agent links.");
  }
  return scope.data;
}

type RunContext = {
  run: typeof heartbeatRuns.$inferSelect;
  agent: typeof agents.$inferSelect;
  source: typeof issues.$inferSelect;
  responsibleUserId: string;
};

/**
 * The live, task-bound run this call comes from, checked as a chat send checks it (a conversation source is allowed). `lockTasks`
 * names the tasks this call writes to: they are locked first, then the run, as everywhere else in the product. A run whose reply
 * is being published, or that starts, holds its task and then takes its run: the other way round either of the two could fail.
 */
async function liveRun(tx: Db, actor: PrimaryAgentLinkMessageActor, lockTasks?: Array<string | null>): Promise<RunContext> {
  if (![actor.companyId, actor.agentId, actor.runId].every(isUuidLike)) {
    throw refuse(403, CODES.runNotTaskBound, "An authenticated task run is required.");
  }
  const runWhere = and(eq(heartbeatRuns.id, actor.runId), eq(heartbeatRuns.companyId, actor.companyId), eq(heartbeatRuns.agentId, actor.agentId));
  const query = tx.select({ run: heartbeatRuns, agent: agents }).from(heartbeatRuns)
    .innerJoin(agents, and(eq(agents.id, heartbeatRuns.agentId), eq(agents.companyId, heartbeatRuns.companyId)))
    .where(runWhere);
  const taskIds = lockTasks?.filter((id): id is string => id !== null);
  if (taskIds) {
    await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, actor.companyId), inArray(issues.id, taskIds))).orderBy(issues.id).for("update");
  }
  // Of the run and its agent only the run's row: a starting run holds its task and then takes its agent's.
  const [context] = taskIds ? await query.for("no key update", { of: heartbeatRuns }) : await query;
  const sourceId = context && runTask(context.run);
  if (!context || typeof sourceId !== "string" || !isUuidLike(sourceId)) {
    throw refuse(403, CODES.runNotTaskBound, "Primary agent link messages require a task-bound run.");
  }
  const [source] = await tx.select().from(issues).where(and(eq(issues.id, sourceId), eq(issues.companyId, actor.companyId)));
  if (!source || (taskIds && !taskIds.includes(source.id)) || context.run.status !== "running" || agentRunWritesRevoked(context.run)
    || source.assigneeAgentId !== actor.agentId || source.executionRunId !== actor.runId
    || (source.checkoutRunId && source.checkoutRunId !== actor.runId)
    || ["paused", "terminated", "pending_approval", "error"].includes(context.agent.status)) {
    throw refuse(403, CODES.runNotTaskBound, "This run no longer owns its task.");
  }
  if (nativeRunKeyScope({ contextSnapshot: context.run.contextSnapshot, issueId: source.id, workMode: source.workMode }).kind === "skill_test"
    || source.workMode !== "standard" || ["done", "cancelled"].includes(source.status)
    || readNativeReviewAssignmentContext(context.run.contextSnapshot)) {
    throw refuse(403, CODES.runNotTaskBound, "Primary agent link messages require an ordinary task in standard execution mode.");
  }
  const responsibleUserId = context.run.responsibleUserId?.trim() || null;
  if (!responsibleUserId) throw refuse(403, CODES.notAPrimaryAgent, "This run works for no one; only a person's primary agent can use their links.");
  return { run: context.run, agent: context.agent, source, responsibleUserId };
}

/**
 * The run's one responsible person, for whom this agent is now the primary agent, with the credential matching:
 * standard scope, issued for that person, not narrowed to anyone else, and (for a key) still live.
 */
async function bindPerson(tx: Db, actor: PrimaryAgentLinkMessageActor, context: RunContext, scope: AgentApiKeyScope, lockKey: boolean) {
  const owners = await primaryAgentOwners(tx, actor.companyId, actor.agentId);
  if (owners.length === 0) throw refuse(403, CODES.notAPrimaryAgent, "Only a person's primary agent can use their links.");
  const person = context.responsibleUserId;
  if (!owners.some((owner) => owner.userId === person)
    || (actor.onBehalfOfUserId && actor.onBehalfOfUserId !== person)
    || (actor.authorizingUserId && actor.authorizingUserId !== person)) {
    throw refuse(403, CODES.responsiblePersonMismatch, "This run works for someone this agent is not the primary agent of.");
  }
  if (actor.agentApiKeyId) {
    const query = tx.select().from(agentApiKeys).where(and(eq(agentApiKeys.id, actor.agentApiKeyId),
      eq(agentApiKeys.companyId, actor.companyId), eq(agentApiKeys.agentId, actor.agentId), isNull(agentApiKeys.revokedAt)));
    const [key] = lockKey ? await query.for("share") : await query;
    const keyScope = key && agentApiKeyScopeSchema.safeParse(key.scopeConfig ?? { kind: "standard" });
    if (!key || !keyScope?.success || JSON.stringify(keyScope.data) !== JSON.stringify(scope)) {
      throw refuse(403, CODES.scopedCredential, "The agent key was revoked or its authority changed.");
    }
    if ((key.responsibleUserId?.trim() || null) !== person) {
      throw refuse(403, CODES.responsiblePersonMismatch, "The agent key works for another person than this run.");
    }
  }
  return person;
}

function authorizationActor(actor: PrimaryAgentLinkMessageActor, scope: AgentApiKeyScope): AuthorizationActor {
  return { type: "agent", companyId: actor.companyId, agentId: actor.agentId, runId: actor.runId, keyId: actor.agentApiKeyId,
    keyScope: scope, source: actor.source ?? "agent_jwt", onBehalfOfUserId: actor.onBehalfOfUserId ?? undefined,
    authorizingUserId: actor.authorizingUserId ?? undefined } as AuthorizationActor;
}

/**
 * Where a send may come from (row 10): (a) a public task, (b) the person's own chat with this primary agent,
 * (c) this link's own thread. Personal kinds, other chats and other link threads are classified first and refused.
 * Exported so a later change can widen it to private work only the person and this primary agent can read.
 */
export async function primaryAgentLinkSourceAllowed(tx: Db, input: {
  source: typeof issues.$inferSelect; link: PrimaryAgentLinkRow; agentId: string;
}): Promise<boolean> {
  const { source, link, agentId } = input;
  if (source.originKind === PRIMARY_AGENT_LINK_ORIGIN_KIND) return link.threadIssueId === source.id;
  if (source.conversationAgentId) return source.conversationAgentId === agentId && source.conversationUserId === link.userId;
  if (isPersonalDashboardConversation(source.originKind)) return false;
  return canActorReadIssuePrivacy(tx, { type: "none" }, source);
}

// ---- The thread ----

/**
 * The person's thread for this half, created once under the half's lock: private, theirs, assigned to their current
 * primary agent, in no project, with no parent and no privacy parent. A thread found done or cancelled reopens, and
 * one still assigned to a replaced primary agent moves to the current one.
 */
async function ensureThread(tx: Db, link: PrimaryAgentLinkRow, primaryAgentId: string, reopen: boolean): Promise<typeof issues.$inferSelect> {
  if (link.threadIssueId) {
    const [thread] = await tx.select().from(issues).where(and(eq(issues.id, link.threadIssueId), eq(issues.companyId, link.companyId))).for("update");
    if (thread) {
      const patch: Partial<typeof issues.$inferInsert> = {};
      if (thread.assigneeAgentId !== primaryAgentId) Object.assign(patch, { assigneeAgentId: primaryAgentId, assigneeUserId: null });
      if (thread.responsibleUserId !== link.userId) patch.responsibleUserId = link.userId;
      if (reopen && ["done", "cancelled"].includes(thread.status)) Object.assign(patch, { status: "todo", completedAt: null, cancelledAt: null });
      if (Object.keys(patch).length === 0) return thread;
      const [updated] = await tx.update(issues).set({ ...patch, updatedAt: new Date() }).where(issueIn(link.companyId, thread.id)).returning();
      return updated ?? thread;
    }
  }
  const thread = await issueService(tx).create(link.companyId, {
    title: THREAD_TITLE,
    status: "todo",
    visibility: "private",
    originKind: PRIMARY_AGENT_LINK_ORIGIN_KIND,
    originId: link.id,
    assigneeAgentId: primaryAgentId,
    responsibleUserId: link.userId,
    trustExplicitResponsibleUserId: true,
  } as Parameters<ReturnType<typeof issueService>["create"]>[1]);
  await tx.update(primaryAgentLinks).set({ threadIssueId: thread.id, updatedAt: new Date() }).where(linkIn(link.companyId, link.id));
  const [created] = await tx.select().from(issues).where(issueIn(link.companyId, thread.id));
  return created!;
}

async function addThreadComment(tx: Db, input: {
  thread: typeof issues.$inferSelect; body: string; authorAgentId: string | null;
  marker: {
    linkId: string; messageId: string; inReplyToMessageId: string | null; direction: "inbound" | "outbound";
    state?: PrimaryAgentLinkMessageState;
    senderCompanyId?: string; senderUserId?: string; senderAgentId?: string | null;
  };
}) {
  const now = new Date();
  const [comment] = await tx.insert(issueComments).values({
    companyId: input.thread.companyId,
    issueId: input.thread.id,
    body: input.body,
    authorType: "agent",
    authorAgentId: input.authorAgentId,
    authorUserId: null,
    createdByRunId: null,
    metadata: { version: 1, primaryAgentLink: input.marker, sections: [] },
    createdAt: now,
    updatedAt: now,
  }).returning();
  await tx.update(issues).set({ updatedAt: now }).where(issueIn(input.thread.companyId, input.thread.id));
  return comment!;
}

/**
 * How many messages this half's agent has answered from the thread since its person last had a word: wrote in the
 * thread, or had it send from another task or from their chat. A message from the other side is no word of theirs.
 */
async function repliesWithoutThePerson(tx: Db, link: Pick<PrimaryAgentLinkRow, "id" | "companyId" | "userId" | "threadIssueId">) {
  if (!link.threadIssueId) return 0;
  const [row] = await tx.select({ count: sql<number>`count(*)::int` }).from(primaryAgentLinkMessages).where(and(
    eq(primaryAgentLinkMessages.companyId, link.companyId), eq(primaryAgentLinkMessages.linkId, link.id),
    eq(primaryAgentLinkMessages.direction, "outbound"), eq(primaryAgentLinkMessages.sourceTaskId, link.threadIssueId),
    sql`${primaryAgentLinkMessages.createdAt} > coalesce(greatest(
      (select max(c.created_at) from ${issueComments} c where c.company_id = ${link.companyId}::uuid and c.issue_id = ${link.threadIssueId}::uuid and c.author_user_id = ${link.userId}),
      (select max(m.created_at) from ${primaryAgentLinkMessages} m where m.company_id = ${link.companyId}::uuid and m.link_id = ${link.id}::uuid and m.direction = 'outbound'
        and m.source_task_id is distinct from ${link.threadIssueId}::uuid)), '-infinity'::timestamptz)`,
  ));
  return row?.count ?? 0;
}

/** Which of a half's two limits is reached, if any: for good, or for this hour. Asked under the half's lock, before a new message. */
async function messageLimitReached(tx: Db, link: Pick<PrimaryAgentLinkRow, "id" | "companyId">): Promise<"all" | "hour" | null> {
  const [used] = await tx.select({
    all: sql<number>`count(*)::int`,
    hour: sql<number>`count(*) filter (where ${primaryAgentLinkMessages.createdAt} >= ${new Date(Date.now() - 3_600_000).toISOString()}::timestamptz)::int`,
  }).from(primaryAgentLinkMessages)
    .where(and(eq(primaryAgentLinkMessages.companyId, link.companyId), eq(primaryAgentLinkMessages.linkId, link.id)));
  if ((used?.all ?? 0) >= PRIMARY_AGENT_LINK_MESSAGES_IN_ALL) return "all";
  return (used?.hour ?? 0) >= PRIMARY_AGENT_LINK_MESSAGES_PER_HOUR ? "hour" : null;
}

class StoppedLinkSend extends PrimaryAgentLinkMessageRefusal {
  readonly threadId: string | null;

  constructor(link: PrimaryAgentLinkRow, source: typeof issues.$inferSelect) {
    super(409, CODES.linkStopped, "This link is stopped.");
    this.threadId = source.originKind === PRIMARY_AGENT_LINK_ORIGIN_KIND && source.id === link.threadIssueId ? source.id : null;
  }
}

// The refused send has rolled back. Lock and recheck the private destination; never
// create or reopen a thread. A stable comment id covers concurrent retries and new
// keys in the same run. No message row, person, run attribution or wake.
async function noteStoppedSend(db: Db, actor: PrimaryAgentLinkMessageActor, linkId: string, threadId: string) {
  const { companyId, runId } = actor;
  await db.transaction(async tx => {
    const [thread] = await tx.select({ id: issues.id }).from(issues)
      .innerJoin(primaryAgentLinks, and(linkIn(companyId, linkId), eq(primaryAgentLinks.threadIssueId, issues.id),
        eq(primaryAgentLinks.userId, issues.responsibleUserId)))
      .where(and(issueIn(companyId, threadId), eq(issues.originKind, PRIMARY_AGENT_LINK_ORIGIN_KIND),
        eq(issues.originId, linkId), eq(issues.visibility, "private"))).for("update", { of: issues });
    if (!thread) return;
    const [added] = await tx.insert(issueComments).values({
      id: uuidFrom(`primary-agent-link-stopped:${companyId}:${runId}`),
      companyId, issueId: thread.id, authorType: "system", noSync: true,
      body: "A message to the other company wasn't sent because the link is stopped.",
      presentation: { kind: "system_notice", tone: "neutral", title: "Not sent: link stopped", detailsDefaultOpen: false },
    }).onConflictDoNothing({ target: issueComments.id }).returning({ id: issueComments.id });
    if (added) await tx.update(issues).set({ updatedAt: new Date() }).where(issueIn(companyId, thread.id));
  });
}

function blockedRefusal(evaluation: PrimaryAgentLinkEvaluation, source: typeof issues.$inferSelect) {
  const blocks = evaluation.blocks;
  if (blocks.some((block) => PRIMARY_AGENT_LINK_STORED_BLOCKS.includes(block))) {
    return new StoppedLinkSend(evaluation.link, source);
  }
  if (blocks.length === 1 && blocks[0] === "needs_reissue") return refuse(409, CODES.needsReissue, "This link needs an instance admin to re-issue it.");
  return refuse(409, CODES.linkPaused, "This link is paused.");
}

// ---- Settlement on the sending side ----

type MessageRow = typeof primaryAgentLinkMessages.$inferSelect;

/** One row of a company, never by its id alone. */
function messageIn(row: Pick<MessageRow, "companyId" | "id">) {
  return and(eq(primaryAgentLinkMessages.companyId, row.companyId), eq(primaryAgentLinkMessages.id, row.id));
}
function linkIn(companyId: string, linkId: string) {
  return and(eq(primaryAgentLinks.companyId, companyId), eq(primaryAgentLinks.id, linkId));
}
function issueIn(companyId: string, issueId: string) {
  return and(eq(issues.companyId, companyId), eq(issues.id, issueId));
}

async function settleOutbound(tx: Db, row: MessageRow, link: PrimaryAgentLinkRow, state: Exclude<PrimaryAgentLinkMessageState, "not_confirmed">, rawReason: string | null, claimedMessageId?: string | null) {
  const reason = settlementReason(rawReason);
  const now = new Date();
  const [settled] = await tx.update(primaryAgentLinkMessages).set({
    state, reason, settledAt: now, nextAttemptAt: null, inFlightAt: null, updatedAt: now,
  }).where(and(messageIn(row), eq(primaryAgentLinkMessages.state, "not_confirmed"))).returning();
  if (!settled) return null;
  if (row.commentId) {
    // The local copy shows where the message stands.
    await tx.update(issueComments).set({
      metadata: sql`jsonb_set(jsonb_set(${issueComments.metadata}, '{primaryAgentLink,state}', to_jsonb(${state}::text)),
        '{primaryAgentLink,reason}', coalesce(to_jsonb(${reason}::text), 'null'::jsonb))`,
    }).where(and(eq(issueComments.companyId, row.companyId), eq(issueComments.id, row.commentId), sql`${issueComments.metadata} ? 'primaryAgentLink'`));
  }
  await recordPrimaryAgentLinkAudit(tx, {
    companyId: row.companyId, linkId: row.linkId, event: "message_sent", direction: "outbound",
    userId: link.userId, primaryAgentId: row.senderAgentId ?? link.primaryAgentId, messageId: row.messageId,
    inReplyToMessageId: row.inReplyToMessageId, claimedMessageId: claimedMessageId ?? null, result: state, reason,
    localGeneration: row.localGeneration, peerGeneration: row.peerGeneration, ...SYSTEM_ACTOR,
  });
  return settled;
}

/**
 * In the transaction of every generation change: a waiting message bound to the old generations is cancelled now. One
 * already handed to the transport keeps its answer: delivered stays delivered, and without an answer it stays not confirmed,
 * as does one that got no answer before: the other server may have it.
 */
registerPrimaryAgentLinkStopHandler(async (tx, { companyId, linkIds, reason }) => {
  if (linkIds.length === 0) return;
  if (reason === "primary_agent_replaced" || reason === "membership_ended" || reason === "account_unlinked") {
    // The agent that was replaced lets go of the thread at once: it reads it no more, and a run that still waits for it is
    // not started. The next message after the link is made again gives the thread to the person's current primary agent.
    await tx.update(issues).set({ assigneeAgentId: null, updatedAt: new Date() }).where(and(
      eq(issues.companyId, companyId), eq(issues.originKind, PRIMARY_AGENT_LINK_ORIGIN_KIND), inArray(issues.originId, linkIds),
    ));
  }
  const waiting = await tx.select().from(primaryAgentLinkMessages).where(and(
    eq(primaryAgentLinkMessages.companyId, companyId), inArray(primaryAgentLinkMessages.linkId, linkIds),
    eq(primaryAgentLinkMessages.direction, "outbound"), eq(primaryAgentLinkMessages.state, "not_confirmed"),
  )).for("update");
  if (waiting.length === 0) return;
  const links = await tx.select().from(primaryAgentLinks)
    .where(and(eq(primaryAgentLinks.companyId, companyId), inArray(primaryAgentLinks.id, [...new Set(waiting.map((row) => row.linkId))])));
  const byId = new Map(links.map((link) => [link.id, link]));
  for (const row of waiting) {
    if (row.inFlightAt) {
      await tx.update(primaryAgentLinkMessages).set({ reason: "cancel_requested", nextAttemptAt: null, updatedAt: new Date() })
        .where(messageIn(row));
      continue;
    }
    if (row.reason === UNANSWERED) continue;
    const link = byId.get(row.linkId);
    if (link) await settleOutbound(tx, row, link, "cancelled", reason);
  }
});

/** A message that may have arrived is not tried or looked at any more. It keeps saying so; its sender may still send it again. */
async function leaveUnanswered(tx: Db, row: MessageRow) {
  const [left] = await tx.update(primaryAgentLinkMessages).set({
    reason: UNANSWERED, inFlightAt: null, nextAttemptAt: null, deadlineAt: null, updatedAt: new Date(),
  }).where(messageIn(row)).returning();
  return left!;
}

function retryAt(attempts: number, from: Date) {
  const schedule = PRIMARY_AGENT_LINK_RETRY_SCHEDULE_MS;
  const delay = schedule[Math.min(Math.max(attempts - 1, 0), schedule.length - 1)]!;
  return new Date(from.getTime() + delay);
}

const TERMINAL = new Set<string>(PRIMARY_AGENT_LINK_TERMINAL_EXCHANGE_CODES);
/** The codes a settlement or an attempt may record: the shared exchange codes and this server's own transport codes. */
const KNOWN_CODES = new Set<string>([
  ...PRIMARY_AGENT_LINK_TERMINAL_EXCHANGE_CODES, ...PRIMARY_AGENT_LINK_RETRIABLE_EXCHANGE_CODES,
  ...Object.values(PRIMARY_AGENT_LINK_REFUSAL_CODES), "needs_reissue", "no_public_origin", "server_error", "unreachable",
]);

/** Only a known code from the other server's answer is kept; anything else (free text, long or multi-line) becomes one fixed code. */
function peerCode(value: unknown): string | null {
  if (value === undefined || value === null) return null;
  return typeof value === "string" && KNOWN_CODES.has(value) ? value : PRIMARY_AGENT_LINK_PEER_CODE_UNRECOGNIZED;
}

/** A settlement reason is a machine code: this server's own, or a known one from the other server. */
function settlementReason(value: string | null): string | null {
  if (value === null) return null;
  return /^[a-z0-9_]{1,64}$/.test(value) ? value : PRIMARY_AGENT_LINK_PEER_CODE_UNRECOGNIZED;
}

/** Whether a waiting message may still leave the task it was written in: the rule its sender passed, on the task as it is now. */
async function sourceStillAllowed(tx: Db, row: MessageRow, link: PrimaryAgentLinkRow) {
  if (!row.sourceTaskId || !row.senderAgentId) return false;
  const [source] = await tx.select().from(issues).where(issueIn(row.companyId, row.sourceTaskId));
  return !!source && primaryAgentLinkSourceAllowed(tx, { source, link, agentId: row.senderAgentId });
}

/**
 * One attempt to hand a waiting message to the other half. It is sent only while its half is usable and the two
 * generations it was accepted on are still the confirmed ones; moved generations end it, unconfirmed ones first say `hello`.
 * One that got no answer before is asked about once more on its old generations when the new ones are confirmed: the other
 * server answers `delivered` if it has it, and otherwise refuses it as stale, so it cannot arrive late.
 * One whose task may no longer be shared does not leave: it ends, or stays unknown if it left before.
 */
async function attemptDelivery(db: Db, target: Pick<MessageRow, "companyId" | "id">, options: { helloFirst?: boolean; due?: boolean } = {}): Promise<MessageRow | null> {
  const prepared = await db.transaction(async (rawTx) => {
    const tx = rawTx as unknown as Db;
    const [peek] = await tx.select().from(primaryAgentLinkMessages).where(messageIn(target));
    if (!peek || peek.direction !== "outbound" || peek.state !== "not_confirmed") return { row: peek ?? null };
    const evaluation = await evaluatePrimaryAgentLink(tx, peek.companyId, peek.linkId, { lock: true });
    const [row] = await tx.select().from(primaryAgentLinkMessages).where(messageIn(target)).for("update");
    if (!row || row.state !== "not_confirmed" || !evaluation) return { row: row ?? null };
    const link = evaluation.link;
    const now = new Date();
    // Another worker has left it for good since this one read its list. Only its sender's own call tries it again.
    if (options.due && !row.nextAttemptAt && !row.deadlineAt && !row.inFlightAt) return { row };
    // Another attempt holds it: its answer settles it (an attempt left behind by a stopped process is retried later).
    if (row.inFlightAt && now.getTime() - row.inFlightAt.getTime() < IN_FLIGHT_STALE_MS) return { row };
    // One that a stopped process left on its way is as unknown as one whose answer was lost.
    const unanswered = row.reason === UNANSWERED || row.inFlightAt !== null;
    if (row.deadlineAt && row.deadlineAt.getTime() <= now.getTime()) {
      return { row: unanswered ? await leaveUnanswered(tx, row) : await settleOutbound(tx, row, link, "undelivered", "deadline_passed") };
    }
    if (!evaluation.usable) {
      if (!unanswered && evaluation.blocks.length === 1 && evaluation.blocks[0] === "needs_reissue") {
        await tx.update(primaryAgentLinkMessages).set({ nextAttemptAt: null, updatedAt: now }).where(messageIn(row));
        return { row: { ...row, nextAttemptAt: null } };
      }
      if (unanswered) {
        const [resting] = await tx.update(primaryAgentLinkMessages).set({
          reason: UNANSWERED, inFlightAt: null, nextAttemptAt: row.deadlineAt ? new Date(now.getTime() + UNANSWERED_REST_MS) : null, updatedAt: now,
        }).where(messageIn(row)).returning();
        return { row: resting! };
      }
      return { row: await settleOutbound(tx, row, link, "cancelled", evaluation.blocks[0] ?? "link_paused") };
    }
    const moved = link.stopGeneration !== row.localGeneration || (link.peerGeneration !== null && link.peerGeneration !== row.peerGeneration);
    if (moved && !unanswered) return { row: await settleOutbound(tx, row, link, "cancelled", "stop_generation_changed") };
    // The task the message came from may have become private while it waited. Asked before anything leaves, also a hello.
    if (!await sourceStillAllowed(tx, row, link)) {
      return { row: unanswered ? await leaveUnanswered(tx, row) : await settleOutbound(tx, row, link, "cancelled", CODES.sourcePrivate) };
    }
    if (!evaluation.pairConfirmed) return { row, link, hello: true };
    const [comment] = row.commentId
      ? await tx.select({ body: issueComments.body }).from(issueComments).where(and(eq(issueComments.companyId, row.companyId), eq(issueComments.id, row.commentId)))
      : [];
    if (!comment || sha256Hex(comment.body) !== row.bodySha256) {
      return { row: unanswered ? await leaveUnanswered(tx, row) : await settleOutbound(tx, row, link, "cancelled", "local_copy_changed") };
    }
    const [inFlight] = await tx.update(primaryAgentLinkMessages).set({
      inFlightAt: now, lastAttemptAt: now, attempts: row.attempts + 1, nextAttemptAt: null, updatedAt: now,
    }).where(messageIn(row)).returning();
    return { row: inFlight!, link, body: comment.body, unanswered, moved };
  });
  if (!prepared.row || prepared.row.state !== "not_confirmed" || !("link" in prepared) || !prepared.link) return prepared.row;
  if ("hello" in prepared && prepared.hello) {
    if (options.helloFirst === false) return prepared.row;
    await announcePrimaryAgentLinkState(db, prepared.link.companyId, prepared.link.id);
    const [after] = await db.select().from(primaryAgentLinks).where(linkIn(prepared.link.companyId, prepared.link.id));
    const confirmed = after && after.peerGeneration !== null && after.confirmedGeneration === after.stopGeneration;
    if (confirmed) return attemptDelivery(db, target, { ...options, helloFirst: false });
    // Counted like a try, so that a server that does not confirm is greeted ever more rarely.
    const attempts = prepared.row.attempts + 1;
    await db.update(primaryAgentLinkMessages).set({ attempts, nextAttemptAt: prepared.row.deadlineAt ? retryAt(attempts, new Date()) : null, updatedAt: new Date() })
      .where(and(messageIn(target), eq(primaryAgentLinkMessages.state, "not_confirmed")));
    const [row] = await db.select().from(primaryAgentLinkMessages).where(messageIn(target));
    return row ?? null;
  }
  const { row, link } = prepared;
  const { body, unanswered, moved } = prepared as { body: string; unanswered: boolean; moved: boolean };
  let answer: PrimaryAgentLinkExchangeAnswer;
  try {
    answer = await sendPrimaryAgentLinkEnvelope(db, link, {
      kind: "message", generation: row.localGeneration!, peerGeneration: row.peerGeneration ?? undefined,
      messageId: row.messageId, inReplyToMessageId: row.inReplyToMessageId, senderAgentId: row.senderAgentId ?? undefined, body,
    });
  } catch (error) {
    const code = error instanceof PrimaryAgentLinkTrustError ? error.code : "server_error";
    if (!(error instanceof PrimaryAgentLinkTrustError)) {
      logger.warn({ linkId: link.id, messageId: row.messageId, err: error instanceof Error ? error.name : "Error" }, "primary agent link message attempt failed");
    }
    // Signing refuses before anything is sent. Any other fault may have come after the other half took it.
    answer = { status: 0, json: { code, ...(error instanceof PrimaryAgentLinkTrustError ? { sent: false } : {}) } };
  }
  const code = peerCode(answer.json.code);
  const delivered = answer.status === 200 && answer.json.result === "delivered";
  const claimed = typeof answer.json.messageId === "string" && isUuidLike(answer.json.messageId) ? answer.json.messageId : null;
  const settled = await db.transaction(async (rawTx) => {
    const tx = rawTx as unknown as Db;
    // The half first, then the message: the order every attempt and every stop takes.
    const [half] = await tx.select({ assertionRefusalCount: primaryAgentLinks.assertionRefusalCount })
      .from(primaryAgentLinks).where(linkIn(row.companyId, row.linkId)).for("update");
    const [current] = await tx.select().from(primaryAgentLinkMessages).where(messageIn(row)).for("update");
    if (!current || current.state !== "not_confirmed") return current ?? null;
    const now = new Date();
    if (delivered && claimed === row.messageId) {
      // A matching delivery verified the statement. End the streak under the same half lock as settlement.
      if (half?.assertionRefusalCount) {
        await tx.update(primaryAgentLinks).set({ assertionRefusalCount: 0, updatedAt: now }).where(linkIn(row.companyId, row.linkId));
      }
      return settleOutbound(tx, current, link, "delivered", null);
    }
    const refused = !delivered && code !== null && TERMINAL.has(code) && answer.status >= 400 && answer.status < 500;
    // The other server looks for the message before it refuses one, and then names it. A refusal that names none (its links
    // are off, a proxy answered) says nothing about an earlier try.
    const notThere = refused && claimed === row.messageId;
    // Nor does an answer without a code of ours: a proxy's own page can stand in place of the other server's yes.
    const ours = code !== null && code !== PRIMARY_AGENT_LINK_PEER_CODE_UNRECOGNIZED;
    const unknown = !notThere && (unanswered || delivered || answer.status >= 500 || (answer.status === 0 ? answer.json.sent !== false : !ours));
    if (!unknown && current.reason === "cancel_requested") return settleOutbound(tx, current, link, "cancelled", "stopped_while_sending", claimed);
    if (!unknown && refused) return settleOutbound(tx, current, link, moved ? "cancelled" : "refused", moved ? "stop_generation_changed" : code, claimed);
    // No answer, a server error, a rate limit, a refused statement, or a delivery naming another id: try again later.
    await recordPrimaryAgentLinkAudit(tx, {
      companyId: current.companyId, linkId: current.linkId, event: "message_attempt", direction: "outbound",
      userId: link.userId, primaryAgentId: current.senderAgentId, messageId: current.messageId, claimedMessageId: claimed,
      result: "retry", reason: code ?? (answer.status === 0 ? "unreachable" : `http_${answer.status}`),
      localGeneration: current.localGeneration, peerGeneration: current.peerGeneration, ...SYSTEM_ACTOR,
    });
    const [waiting] = await tx.update(primaryAgentLinkMessages).set({
      inFlightAt: null, nextAttemptAt: current.deadlineAt ? retryAt(current.attempts, now) : null, reason: unknown ? UNANSWERED : null, updatedAt: now,
    }).where(messageIn(current)).returning();
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.primaryAgentLinkMessages);
    return waiting ?? null;
  });
  if (!delivered && answer.status !== 0) await recordPrimaryAgentLinkPeerAnswer(db, link, row.localGeneration!, answer);
  return settled;
}

// ---- Send ----

function receiptOf(row: MessageRow, threadIssueId: string, replayed: boolean): PrimaryAgentLinkMessageReceipt {
  return {
    linkId: row.linkId, messageId: row.messageId, threadIssueId, commentId: row.commentId ?? "",
    state: row.state as PrimaryAgentLinkMessageState, reason: row.reason ?? null, replayed,
  };
}

function rolledBackContention(error: unknown) {
  const code = postgresErrorCode(error);
  return code === "40P01" || code === "40001";
}

/**
 * Sends one message from the calling primary agent to the same person's primary agent in the other company. The
 * outbox row and the local copy commit first; then one attempt is made and its outcome returned. The same
 * `idempotencyKey` from the same task returns the same message (and tries a waiting one again now).
 */
export function sendPrimaryAgentLinkMessage(...args: Parameters<typeof sendMessage>) {
  return withoutContent(() => sendMessage(...args));
}

/** What the masker of stored texts does not know: a PEM block with a private key, and keys that begin with pcp_. */
const MORE_KEY_SHAPES = /-----BEGIN (?:[A-Z0-9]+ )?PRIVATE KEY-----|\bpcp_(?:[a-z]+_)*[A-Za-z0-9_-]{24,}/;

async function sendMessage(
  db: Db,
  actor: PrimaryAgentLinkMessageActor,
  linkId: string,
  value: unknown,
  options: { authorizeNative?: (tx: Db) => Promise<unknown> } = {},
): Promise<{ receipt: PrimaryAgentLinkMessageReceipt; created: boolean }> {
  // Refused before anything is written or sent, and the answer never repeats the text.
  const rawBody = value && typeof value === "object" ? (value as { body?: unknown }).body : undefined;
  if (typeof rawBody === "string" && rawBody.trim().length > PRIMARY_AGENT_LINK_MESSAGE_MAX_CHARS) {
    throw refuse(413, CODES.messageTooLong, `A message holds at most ${PRIMARY_AGENT_LINK_MESSAGE_MAX_CHARS} characters.`);
  }
  const parsed = sendPrimaryAgentLinkMessageSchema.safeParse(value);
  if (!parsed.success) {
    throw refuse(400, CODES.messageInvalid, "A message needs body and idempotencyKey only (and optionally inReplyToMessageId).");
  }
  const input = parsed.data;
  const scope = standardScope(actor);
  if (!isUuidLike(linkId)) throw refuse(404, "not_found", "Link not found.");
  const bodySha256 = sha256Hex(input.body);
  const inReplyTo = input.inReplyToMessageId ?? null;

  const acceptOnce = (peerAnsweredStopped: boolean) => db.transaction(async (rawTx) => {
    const tx = rawTx as unknown as Db;
    await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`issue-privacy-tree:${actor.companyId}`}, 0))`);
    const initial = await liveRun(tx, actor);
    await bindPerson(tx, actor, initial, scope, false);
    const [linkRow] = await tx.select().from(primaryAgentLinks).where(and(eq(primaryAgentLinks.id, linkId), eq(primaryAgentLinks.companyId, actor.companyId)));
    if (!linkRow) throw refuse(404, "not_found", "Link not found.");
    if (linkRow.userId !== initial.responsibleUserId) {
      const owners = await primaryAgentOwners(tx, actor.companyId, actor.agentId);
      if (!owners.some((owner) => owner.userId === linkRow.userId)) throw refuse(403, CODES.notLinkPerson, "This link belongs to a person this agent is not the primary agent of.");
      throw refuse(403, CODES.responsiblePersonMismatch, "This run works for another person than the link's.");
    }
    const evaluation = await evaluatePrimaryAgentLink(tx, actor.companyId, linkId, { lock: true });
    if (!evaluation) throw refuse(404, "not_found", "Link not found.");
    const link = evaluation.link;
    // After the lock: the run, the person, the credential and the sender, again.
    const context = await liveRun(tx, actor, [initial.source.id, link.threadIssueId]);
    const person = await bindPerson(tx, actor, context, scope, true);
    if (person !== link.userId || !await currentPrimaryAgentLinkSender(tx, authorizationActor(actor, scope), actor.companyId, link)) {
      throw refuse(403, CODES.notLinkPerson, "This agent is not the current primary agent of the link's person.");
    }
    if (options.authorizeNative) await options.authorizeNative(tx);
    const [finished] = await tx.select({ id: nativeRunResults.id }).from(nativeRunResults).where(and(
      eq(nativeRunResults.companyId, actor.companyId), eq(nativeRunResults.runId, actor.runId), eq(nativeRunResults.schemaStatus, "accepted"),
    )).limit(1);
    if (finished) throw refuse(403, CODES.runNotTaskBound, "Send the message before finishing the run.");
    if (!await primaryAgentLinkSourceAllowed(tx, { source: context.source, link, agentId: actor.agentId })) {
      throw refuse(403, CODES.sourcePrivate, "Work private to this company cannot be sent to another company from this task.");
    }
    const sourceTrust = await resolveActorSourceTrustForIssue({ db: tx, issue: context.source,
      actor: { actorType: "agent", actorId: actor.agentId, agentId: actor.agentId, runId: actor.runId } });
    if (sourceTrust) throw refuse(403, CODES.sourcePrivate, "Output of a low-trust run cannot be sent to another company.");

    // Keys and passwords go to no other server and into no thread, whatever the agent was told: neither a whole value registered for
    // this run, however short it is (a text may well end with the word such a value begins with), nor what the masker of stored
    // texts takes for one. When the registry can't be read, nothing goes.
    const registered = (await registeredSecretValuesForRuns(tx, actor.companyId, [actor.runId!])).get(actor.runId!) ?? [];
    const held = redactionForms(registered).find((form) => form.trim() && input.body.includes(form));
    const shaped = held ? -1 : input.body.search(MORE_KEY_SHAPES);
    const masked = held || shaped >= 0 ? input.body : redactSensitiveText(input.body);
    if (held || shaped >= 0 || masked !== input.body) {
      let at = held ? input.body.indexOf(held) : Math.max(0, shaped);
      while (!held && shaped < 0 && at < input.body.length && input.body[at] === masked[at]) at += 1;
      throw refuse(422, CODES.messageHoldsSecret, `This message holds a key or a password, or something that reads like one, at character ${at + 1}. Write it without that.`);
    }

    const messageId = primaryAgentLinkMessageId(link.id, context.source.id, input.idempotencyKey);
    const [prior] = await tx.select().from(primaryAgentLinkMessages).where(and(
      eq(primaryAgentLinkMessages.companyId, link.companyId), eq(primaryAgentLinkMessages.linkId, link.id),
      eq(primaryAgentLinkMessages.direction, "outbound"), eq(primaryAgentLinkMessages.messageId, messageId),
    )).for("update");
    if (prior) {
      if (prior.bodySha256 !== bodySha256 || (prior.inReplyToMessageId ?? null) !== inReplyTo) {
        throw refuse(409, CODES.idempotencyConflict, "This idempotencyKey was already used for another message.");
      }
      return { row: prior, threadIssueId: link.threadIssueId!, created: false };
    }
    if (!evaluation.usable) throw blockedRefusal(evaluation, context.source);
    if (!evaluation.pairConfirmed) {
      // A cached Stop alone isn't an answer. A restart may have been missed,
      // or the peer may be unreachable. Check the fresh reply and locked state.
      if (peerAnsweredStopped && link.peerRefusal === "stopped") throw new StoppedLinkSend(link, context.source);
      return { needsHello: true as const };
    }
    const limit = await messageLimitReached(tx, link);
    if (limit === "all") throw refuse(409, CODES.linkLimit, "This link holds as many messages as this server keeps for one link.");
    if (limit === "hour") throw refuse(429, CODES.linkRateLimited, "Too many messages on this link in the last hour.");
    if (context.source.id === link.threadIssueId && await repliesWithoutThePerson(tx, link) >= PRIMARY_AGENT_LINK_REPLIES_WITHOUT_PERSON) {
      throw refuse(409, CODES.waitsForPerson, `You have answered ${PRIMARY_AGENT_LINK_REPLIES_WITHOUT_PERSON} times on this link without a word from your person. `
        + "Do not send again: tell them in this task where it stands and what you need. The link goes on when they write here.");
    }
    const thread = await ensureThread(tx, link, evaluation.primaryAgentId ?? actor.agentId, false);
    const marker = { linkId: link.id, messageId, inReplyToMessageId: inReplyTo, direction: "outbound" as const, state: "not_confirmed" as const };
    const comment = await addThreadComment(tx, { thread, body: input.body, authorAgentId: actor.agentId, marker });
    const now = new Date();
    const [row] = await tx.insert(primaryAgentLinkMessages).values({
      companyId: link.companyId, linkId: link.id, direction: "outbound", messageId, inReplyToMessageId: inReplyTo,
      bodySha256, commentId: comment.id, state: "not_confirmed", localGeneration: link.stopGeneration,
      peerGeneration: link.peerGeneration, sourceTaskId: context.source.id, sourceRunId: actor.runId, senderAgentId: actor.agentId,
      nextAttemptAt: new Date(now.getTime() + FIRST_ATTEMPT_GRACE_MS), deadlineAt: new Date(now.getTime() + PRIMARY_AGENT_LINK_DELIVERY_DEADLINE_MS),
    }).returning();
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.primaryAgentLinkMessages);
    return { row: row!, threadIssueId: thread.id, created: true };
  });

  const accept = async (peerAnsweredStopped = false) => {
    try {
      return await retryTransientLockContention(() => acceptOnce(peerAnsweredStopped), SEND_ATTEMPTS, { shouldRetry: rolledBackContention });
    } catch (error) {
      if (error instanceof StoppedLinkSend && error.threadId) {
        try {
          await noteStoppedSend(db, actor, linkId, error.threadId);
        } catch {
          logger.warn({ companyId: actor.companyId, runId: actor.runId }, "could not save stopped link notice");
        }
      }
      if (!rolledBackContention(error)) throw error;
      logger.warn({ companyId: actor.companyId, agentId: actor.agentId, runId: actor.runId, linkId }, "primary agent link send kept conflicting; nothing saved");
      throw refuse(503, "message_unconfirmed", "The message could not be saved: other writes kept conflicting. Send it again with the same idempotencyKey.");
    }
  };

  let accepted = await accept();
  if ("needsHello" in accepted) {
    // The two generations are not confirmed: say hello once, then accept against the confirmed ones or refuse.
    const hello = await announcePrimaryAgentLinkState(db, actor.companyId, linkId);
    accepted = await accept(hello?.status === 409 && hello.json.code === PRIMARY_AGENT_LINK_REFUSAL_CODES.stopped);
    if ("needsHello" in accepted) throw refuse(409, CODES.linkPaused, "The other company's server has not confirmed this link yet.");
  }
  let row = accepted.row;
  if (row.state === "not_confirmed" && row.attempts < PRIMARY_AGENT_LINK_REPEATED_SEND_ATTEMPTS) row = (await attemptDelivery(db, row)) ?? row;
  return { receipt: receiptOf(row, accepted.threadIssueId, !accepted.created), created: accepted.created };
}

/** The calling primary agent's own links, for the run's one responsible person. */
export async function listPrimaryAgentLinksForAgent(db: Db, actor: PrimaryAgentLinkMessageActor): Promise<PrimaryAgentLinkForAgent[]> {
  const scope = standardScope(actor);
  const context = await liveRun(db, actor);
  const person = await bindPerson(db, actor, context, scope, false);
  const rows = await db.select({ id: primaryAgentLinks.id }).from(primaryAgentLinks).where(and(
    attachedHalf, eq(primaryAgentLinks.companyId, actor.companyId), eq(primaryAgentLinks.userId, person),
  )).orderBy(asc(primaryAgentLinks.madeAt), asc(primaryAgentLinks.id));
  const links: PrimaryAgentLinkForAgent[] = [];
  for (const { id } of rows) {
    const evaluation = await evaluatePrimaryAgentLink(db, actor.companyId, id, { record: false });
    // Unlink can commit between the index lookup and the live evaluation.
    if (!evaluation || evaluation.link.endedReason === "account_unlinked" || evaluation.link.primaryAgentId !== actor.agentId) continue;
    const { link, blocks } = evaluation;
    const stopped = blocks.some((block) => PRIMARY_AGENT_LINK_STORED_BLOCKS.includes(block));
    const state: PrimaryAgentLinkForAgent["state"] = stopped ? "stopped"
      : blocks.some((block) => block !== "needs_reissue") ? "paused"
        : blocks.includes("needs_reissue") ? "needs_reissue"
          : link.peerRefusal ? (link.peerRefusal === "stopped" ? "stopped" : "paused")
            : evaluation.pairConfirmed ? "open" : "waiting_for_peer";
    links.push({ linkId: link.id, peerCompanyLabel: link.peerCompanyLabel, state, threadIssueId: link.threadIssueId });
  }
  return links;
}

// ---- Receive ----

/** Asks the one wake a delivered message owes, with its durable receipt, and records what became of it. */
async function requestWake(db: Db, row: MessageRow): Promise<boolean> {
  const wakeup = wakeups.get(db);
  if (row.direction !== "inbound" || row.wakeState !== "pending" || !row.wakeRequestId) return true;
  if (Date.now() - row.createdAt.getTime() >= PRIMARY_AGENT_LINK_WAKE_RETRY_DEADLINE_MS || row.attempts >= PRIMARY_AGENT_LINK_WAKE_MAX_ATTEMPTS) {
    // The wake could not be asked for its whole lifetime: it settles once, and is never asked again.
    await db.transaction(async (rawTx) => {
      const tx = rawTx as unknown as Db;
      const [expired] = await tx.update(primaryAgentLinkMessages).set({ wakeState: "skipped", reason: "wake_expired", updatedAt: new Date() })
        .where(and(messageIn(row), eq(primaryAgentLinkMessages.wakeState, "pending"))).returning();
      if (!expired) return;
      const [link] = await tx.select().from(primaryAgentLinks).where(linkIn(row.companyId, row.linkId));
      await recordPrimaryAgentLinkAudit(tx, {
        companyId: row.companyId, linkId: row.linkId, event: "message_attempt", direction: "inbound",
        userId: link?.userId ?? null, primaryAgentId: link?.primaryAgentId ?? null, messageId: row.messageId,
        inReplyToMessageId: row.inReplyToMessageId, wakeRequestId: row.wakeRequestId, result: "wake_expired", reason: "wake_expired",
        localGeneration: row.localGeneration, peerGeneration: row.peerGeneration, ...SYSTEM_ACTOR,
      });
    });
    return true;
  }
  if (!wakeup) return false;
  const [link] = await db.select().from(primaryAgentLinks).where(linkIn(row.companyId, row.linkId));
  const [comment] = row.commentId ? await db.select({ issueId: issueComments.issueId }).from(issueComments).where(and(eq(issueComments.companyId, row.companyId), eq(issueComments.id, row.commentId))) : [];
  const [thread] = comment ? await db.select({ id: issues.id, assigneeAgentId: issues.assigneeAgentId }).from(issues).where(issueIn(row.companyId, comment.issueId)) : [];
  const markWakeRefused = async (reason: string) => {
    await db.transaction(async (rawTx) => {
      const tx = rawTx as unknown as Db;
      const [skipped] = await tx.update(primaryAgentLinkMessages).set({ wakeState: "skipped", reason, updatedAt: new Date() })
        .where(and(messageIn(row), eq(primaryAgentLinkMessages.wakeState, "pending"))).returning();
      if (!skipped) return;
      await recordPrimaryAgentLinkAudit(tx, {
        companyId: row.companyId, linkId: row.linkId, event: "message_attempt", direction: "inbound",
        userId: link?.userId ?? null, primaryAgentId: link?.primaryAgentId ?? null, messageId: row.messageId,
        inReplyToMessageId: row.inReplyToMessageId, wakeRequestId: row.wakeRequestId, result: "refused", reason,
        localGeneration: row.localGeneration, peerGeneration: row.peerGeneration, ...SYSTEM_ACTOR,
      });
    });
    return true;
  };
  const responsibleUserId = readNonEmptyString(link?.userId);
  if (!responsibleUserId) return markWakeRefused(CODES.responsiblePersonMissing);
  if (!thread?.assigneeAgentId || !link?.primaryAgentId || link.primaryAgentId !== thread.assigneeAgentId) {
    return markWakeRefused(CODES.linkAgentMismatch);
  }
  const key = wakeKey(row.companyId, row.linkId, row.messageId);
  try {
    await wakeup(thread.assigneeAgentId, {
      source: "automation", triggerDetail: "system", reason: PRIMARY_AGENT_LINK_MESSAGE_WAKE_REASON,
      payload: { issueId: thread.id, commentId: row.commentId, linkId: row.linkId, messageId: row.messageId },
      contextSnapshot: { issueId: thread.id, wakeReason: PRIMARY_AGENT_LINK_MESSAGE_WAKE_REASON, responsibleUserId },
      idempotencyKey: key, requestedByActorType: "system", requestedByActorId: SYSTEM_ACTOR.actorId,
      allowRunCoalescing: true,
      durablePrimaryAgentLinkRequest: {
        id: row.wakeRequestId, companyId: row.companyId, agentId: link.primaryAgentId, issueId: thread.id,
        linkId: row.linkId, messageId: row.messageId, responsibleUserId, idempotencyKey: key, requestedAt: row.createdAt,
      },
    });
  } catch (error) {
    const code = error instanceof HttpError ? (error.details as { code?: string } | undefined)?.code : undefined;
    if (code === CODES.responsiblePersonMissing || code === CODES.responsiblePersonMismatch || code === CODES.linkAgentMismatch) {
      return markWakeRefused(code);
    }
    logger.warn({ linkId: row.linkId, messageId: row.messageId, err: error instanceof Error ? error.name : "Error" }, "primary agent link wake not yet asked");
  }
  const [receipt] = await db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests)
    .where(and(eq(agentWakeupRequests.companyId, row.companyId), eq(agentWakeupRequests.id, row.wakeRequestId)));
  if (!receipt) {
    await db.update(primaryAgentLinkMessages).set({ attempts: sql`${primaryAgentLinkMessages.attempts} + 1`, updatedAt: new Date() })
      .where(and(messageIn(row), eq(primaryAgentLinkMessages.wakeState, "pending")));
    return false;
  }
  await db.update(primaryAgentLinkMessages).set({ wakeState: receipt.status === "skipped" ? "skipped" : "requested", updatedAt: new Date() })
    .where(and(messageIn(row), eq(primaryAgentLinkMessages.wakeState, "pending")));
  return true;
}

async function inboundRefusal(tx: Db, link: PrimaryAgentLinkRow, messageId: string, inReplyTo: string | null, reason: string, peerGeneration: number | null) {
  const [settled] = await tx.select({ id: primaryAgentLinkAuditEvents.id }).from(primaryAgentLinkAuditEvents).where(and(
    eq(primaryAgentLinkAuditEvents.companyId, link.companyId), eq(primaryAgentLinkAuditEvents.linkId, link.id), eq(primaryAgentLinkAuditEvents.direction, "inbound"),
    eq(primaryAgentLinkAuditEvents.messageId, messageId), eq(primaryAgentLinkAuditEvents.event, "message_received"),
  )).limit(1);
  if (settled) return;
  await recordPrimaryAgentLinkAudit(tx, {
    companyId: link.companyId, linkId: link.id, event: "message_received", direction: "inbound", userId: link.userId,
    primaryAgentId: link.primaryAgentId, messageId, inReplyToMessageId: inReplyTo, result: "refused", reason,
    localGeneration: link.stopGeneration, peerGeneration, ...SYSTEM_ACTOR,
  });
}

registerPrimaryAgentLinkExchangeKind("message", (input) => withoutContent(() => receiveMessage(input)));

async function receiveMessage({ db, link: verified, claims, envelope }: Parameters<PrimaryAgentLinkExchangeHandler>[0]): Promise<PrimaryAgentLinkExchangeAnswer> {
  const messageId = envelope.messageId;
  const body = envelope.body;
  if (!messageId || typeof body !== "string" || !body.trim() || body.length > PRIMARY_AGENT_LINK_MESSAGE_MAX_CHARS
    || typeof envelope.peerGeneration !== "number") {
    return { status: 422, json: { error: "A message needs an id, text and the generations it was sent on.", code: "envelope_invalid" } };
  }
  const inReplyTo = envelope.inReplyToMessageId ?? null;
  const bodySha256 = sha256Hex(body);
  const outcome = await db.transaction(async (rawTx) => {
    const tx = rawTx as unknown as Db;
    const evaluation = await evaluatePrimaryAgentLink(tx, verified.companyId, verified.id, { lock: true });
    if (!evaluation) return { answer: { status: 404, json: { error: "No link matches.", code: "no_link" } } };
    // The statement was verified before the wait for this lock: it must still be current now.
    if (Math.floor(Date.now() / 1000) > claims.exp + PRIMARY_AGENT_LINK_CLOCK_SKEW_SECONDS) {
      return { answer: { status: 401, json: { error: "The signed statement was refused.", code: "assertion_invalid" } } };
    }
    const link = evaluation.link;
    const [prior] = await tx.select().from(primaryAgentLinkMessages).where(and(
      eq(primaryAgentLinkMessages.companyId, link.companyId), eq(primaryAgentLinkMessages.linkId, link.id),
      eq(primaryAgentLinkMessages.direction, "inbound"), eq(primaryAgentLinkMessages.messageId, messageId),
    )).for("update");
    if (prior) {
      if (prior.bodySha256 !== bodySha256 || (prior.inReplyToMessageId ?? null) !== inReplyTo) {
        return { answer: { status: 409, json: { error: "This message id was already used for another message.", code: "message_id_conflict" } } };
      }
      return { answer: { status: 200, json: { result: "delivered", messageId, replayed: true } }, row: prior };
    }
    if (!evaluation.usable || !evaluation.primaryAgentId) {
      const refusal = evaluation.blocks.some((block) => PRIMARY_AGENT_LINK_STORED_BLOCKS.includes(block)) ? "stopped" : "paused";
      await inboundRefusal(tx, link, messageId, inReplyTo, evaluation.blocks[0] ?? "no_primary_agent", envelope.generation);
      return { answer: { status: 409, json: { error: refusal === "stopped" ? "This link is stopped." : "This link is paused.", code: refusal, messageId } } };
    }
    if (!evaluation.pairConfirmed || link.peerGeneration !== envelope.generation || link.stopGeneration !== envelope.peerGeneration) {
      await inboundRefusal(tx, link, messageId, inReplyTo, "stale_generation", envelope.generation);
      return { answer: { status: 409, json: { error: "This message was sent on generations that are no longer the confirmed ones.", code: "stale_generation", generation: link.stopGeneration, messageId } } };
    }
    const limit = await messageLimitReached(tx, link);
    // For good, and the message is named: its sender ends it as refused instead of trying again.
    if (limit === "all") return { answer: { status: 409, json: { error: "This link holds as many messages as this server keeps for one link.", code: CODES.linkLimit, messageId } } };
    if (limit === "hour") return { answer: { status: 429, json: { error: "Too many messages on this link in the last hour.", code: "link_rate_limited" } } };
    const thread = await ensureThread(tx, link, evaluation.primaryAgentId, true);
    const comment = await addThreadComment(tx, {
      thread, body, authorAgentId: null, marker: { linkId: link.id, messageId, inReplyToMessageId: inReplyTo, direction: "inbound",
        senderCompanyId: link.peerCompanyId, senderUserId: link.peerUserId,
        senderAgentId: typeof envelope.senderAgentId === "string" ? envelope.senderAgentId : null },
    });
    const wakeRequestId = uuidFrom(wakeKey(link.companyId, link.id, messageId));
    const now = new Date();
    const [row] = await tx.insert(primaryAgentLinkMessages).values({
      companyId: link.companyId, linkId: link.id, direction: "inbound", messageId, inReplyToMessageId: inReplyTo, bodySha256,
      commentId: comment.id, state: "delivered", localGeneration: link.stopGeneration, peerGeneration: envelope.generation,
      wakeState: "pending", wakeRequestId, settledAt: now,
    }).returning();
    await recordPrimaryAgentLinkAudit(tx, {
      companyId: link.companyId, linkId: link.id, event: "message_received", direction: "inbound", userId: link.userId,
      primaryAgentId: evaluation.primaryAgentId, messageId, inReplyToMessageId: inReplyTo, result: "delivered",
      wakeRequestId, localGeneration: link.stopGeneration, peerGeneration: envelope.generation, ...SYSTEM_ACTOR,
    });
    return { answer: { status: 200, json: { result: "delivered", messageId, replayed: false } }, row: row! };
  });
  if (outcome.row?.wakeState === "pending" && !await requestWake(db, outcome.row)) {
    // Not asked now (no heartbeat in this process, or it failed): the outbox worker asks it with the same receipt.
    await db.transaction(async (tx) => notifyDeliveryWork(tx, DELIVERY_QUEUES.primaryAgentLinkMessages));
  }
  return outcome.answer;
}

// ---- The person's readout: what the link's messages started here ----

registerPrimaryAgentLinkWaitsForPersonReader(async (db, link) =>
  await repliesWithoutThePerson(db, link) >= PRIMARY_AGENT_LINK_REPLIES_WITHOUT_PERSON);

registerPrimaryAgentLinkRunningWorkReader(async (db, companyId, linkIds) => {
  const result = new Map<string, PrimaryAgentLinkRunningWork[]>();
  for (const linkId of linkIds) result.set(linkId, []);
  if (linkIds.length === 0) return result;
  // Several messages can share one run. Return each live (link, run) once, without binding historical ids.
  const rows = await db.selectDistinct({
    linkId: primaryAgentLinkMessages.linkId, runId: heartbeatRuns.id, status: heartbeatRuns.status,
    issueId: heartbeatRuns.issueId, startedAt: heartbeatRuns.startedAt,
  }).from(primaryAgentLinkMessages)
    .innerJoin(agentWakeupRequests, and(
      eq(agentWakeupRequests.companyId, primaryAgentLinkMessages.companyId),
      eq(agentWakeupRequests.id, primaryAgentLinkMessages.wakeRequestId),
    ))
    .innerJoin(heartbeatRuns, and(
      eq(heartbeatRuns.companyId, agentWakeupRequests.companyId), eq(heartbeatRuns.id, agentWakeupRequests.runId),
    ))
    .where(and(
      eq(primaryAgentLinkMessages.companyId, companyId), inArray(primaryAgentLinkMessages.linkId, linkIds),
      eq(primaryAgentLinkMessages.direction, "inbound"), inArray(heartbeatRuns.status, ["queued", "running"]),
    ));
  for (const row of rows) {
    result.get(row.linkId)?.push({
      runId: row.runId, issueId: row.issueId ?? null, status: row.status, startedAt: row.startedAt?.toISOString() ?? null,
    });
  }
  return result;
});

// ---- The outbox and the owed wakes, on the shared delivery lifecycle ----

/**
 * Registers this server's outbox and wake reconciliation on the delivery coordinator: a new message notifies it in
 * its own transaction; after a failure the next deadline is the earliest `next_attempt_at`; at start-up it rebuilds
 * itself from the waiting rows. Nothing is polled while nothing waits.
 */
export function startPrimaryAgentLinkMessageWork(
  db: Db,
  coordinator: Pick<ReturnType<typeof createDeliveryWorkCoordinator>, "register">,
  input: { wakeup: Wakeup },
) {
  wakeups.set(db, input.wakeup);
  let requested = true;
  let nextDeadline: number | null = null;
  const worker = coordinator.register(DELIVERY_QUEUES.primaryAgentLinkMessages, {
    retryMs: 30_000,
    onSettled: () => { requested = true; },
    async run(signal) {
      requested = false;
      const now = new Date();
      let soonest: number | null = null;
      // One worker serves the whole server, company by company: every read and write names its own.
      for (const companyId of await linkCompanyIds(db)) {
        const own = eq(primaryAgentLinkMessages.companyId, companyId);
        const waiting = and(own, eq(primaryAgentLinkMessages.direction, "outbound"), eq(primaryAgentLinkMessages.state, "not_confirmed"));
        const pending = and(own, eq(primaryAgentLinkMessages.wakeState, "pending"));
        const pendingWakes = await db.select().from(primaryAgentLinkMessages).where(pending).orderBy(asc(primaryAgentLinkMessages.createdAt)).limit(OUTBOX_BATCH);
        for (const row of pendingWakes) {
          signal.throwIfAborted();
          await requestWake(db, row);
        }
        const due = await db.select({ companyId: primaryAgentLinkMessages.companyId, id: primaryAgentLinkMessages.id }).from(primaryAgentLinkMessages).where(and(
          waiting, isNull(primaryAgentLinkMessages.inFlightAt),
          or(lte(primaryAgentLinkMessages.nextAttemptAt, now), lte(primaryAgentLinkMessages.deadlineAt, now)),
        )).orderBy(asc(primaryAgentLinkMessages.nextAttemptAt)).limit(OUTBOX_BATCH);
        for (const row of due) {
          signal.throwIfAborted();
          await attemptDelivery(db, row, { due: true });
        }
        // An attempt left in flight by a stopped process is unknown, not lost: try it again with the same id.
        await db.update(primaryAgentLinkMessages).set({ inFlightAt: null, nextAttemptAt: now, reason: UNANSWERED, updatedAt: now }).where(and(
          waiting, isNotNull(primaryAgentLinkMessages.inFlightAt),
          lte(primaryAgentLinkMessages.inFlightAt, new Date(now.getTime() - IN_FLIGHT_STALE_MS)),
        ));
        // Also when an attempt still with the transport will have been left behind: nothing else wakes this worker for it.
        const [next] = await db.select({ at: sql<Date | null>`least(min(${primaryAgentLinkMessages.nextAttemptAt}), min(${primaryAgentLinkMessages.deadlineAt}),
            min(${primaryAgentLinkMessages.inFlightAt}) + ${`${IN_FLIGHT_STALE_MS} milliseconds`}::interval)` })
          .from(primaryAgentLinkMessages).where(waiting);
        const [stillPending] = await db.select({ id: primaryAgentLinkMessages.id }).from(primaryAgentLinkMessages).where(pending).limit(1);
        const at = Math.min(next?.at ? new Date(next.at).getTime() : Number.POSITIVE_INFINITY, stillPending ? Date.now() + 30_000 : Number.POSITIVE_INFINITY);
        if (Number.isFinite(at)) soonest = Math.min(soonest ?? at, at);
      }
      nextDeadline = soonest;
    },
    hasPending: async () => false,
    nextRunAt: () => requested ? Date.now() : nextDeadline,
  });
  return worker;
}
