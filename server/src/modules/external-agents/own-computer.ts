import { isMuseWireProvider, isUuidLike, OWN_COMPUTER_PROVIDER, type InstanceSettings } from "@paperclipai/shared";
import { and, asc, desc, eq, gt, gte, inArray, isNotNull, isNull, lt, lte, or, sql } from "drizzle-orm";
import {
  activityLog, agentApiKeys, agents, agentWakeupRequests, companies, companyMemberships, heartbeatRuns,
  issueThreadInteractions, museAgentBindings, runIdentityContexts, userCompanyPreferences, type Db,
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

type Request = {
  companyId: string; agentId: string; issueId: string | null; ownerId: string;
  actorType: string | null; actorId: string | null; askedAt: Date;
};

/**
 * A continuation inherits the last request, including a refused one. A plain
 * comment by somebody else does not move the task. A reopen or answer does.
 * Some edits (for example changing blockers without changing status) record
 * a move in the activity log without sending the assignee a wake.
 */
async function lastRequest(db: Reader, scope: Request, before?: Date) {
  const w = agentWakeupRequests;
  const [wake, concurrent] = await db.select({
    actorType: w.requestedByActorType, actorId: w.requestedByActorId, askedAt: w.requestedAt,
  }).from(w).where(and(
    eq(w.companyId, scope.companyId), eq(w.agentId, scope.agentId),
    inArray(w.requestedByActorType, ["user", "agent"]),
    before ? lt(w.requestedAt, before) : undefined,
    sql`coalesce(${w.payload}->>'issueId', ${w.payload}->>'taskId',
      ${w.payload} #>> '{_paperclipWakeContext,issueId}', ${w.payload} #>> '{_paperclipWakeContext,taskId}') = ${scope.issueId}`,
    sql`(coalesce(${w.payload}->>'refusedReason', ${w.reason}, '') not in ('issue_commented', 'issue_comment_mentioned')
      or ${w.payload}->>'interactionId' is not null
      or (${w.requestedByActorType} = 'user' and ${w.requestedByActorId} = ${scope.ownerId}))`,
  )).orderBy(desc(w.requestedAt)).limit(2);
  const log = activityLog;
  const [move, otherMove] = await db.select({
    actorType: log.actorType, actorId: log.actorId, askedAt: log.createdAt,
  }).from(log).where(and(
    eq(log.companyId, scope.companyId), eq(log.entityType, "issue"), eq(log.entityId, scope.issueId!),
    eq(log.action, "issue.updated"), inArray(log.actorType, ["user", "agent"]),
    before ? lt(log.createdAt, before) : undefined,
    sql`${log.details}->'changes' ?| array['status','assigneeAgentId','assigneeUserId','blockedByIssueIds','title','description']`,
  )).orderBy(desc(log.createdAt)).limit(2);
  const latest = !wake || (move && move.askedAt > wake.askedAt) ? move : wake;
  if (!latest || [wake, concurrent, move, otherMove].some(row => row?.askedAt.getTime() === latest.askedAt.getTime()
    && (row.actorType !== latest.actorType || row.actorId !== latest.actorId))) return null;
  return latest;
}

/**
 * An agent's request counts as the owner's only when every turn that agent had
 * open at that moment was the owner's. The task's own origin says nothing here:
 * a teammate's agent can move a task that the owner's agent once created.
 */
async function askedInOwnersTurn(db: Reader, scope: { companyId: string; askingAgentId: string; at: Date; ownerId: string }, depth: number): Promise<OwnComputerRefusal | null> {
  const { companyId, askingAgentId, ownerId, at } = scope;
  if (!isUuidLike(askingAgentId)) return "starter_unknown";
  const owners = await db.select({ creator: agents.createdByUserId, primaryFor: userCompanyPreferences.userId })
    .from(agents).leftJoin(userCompanyPreferences, and(eq(userCompanyPreferences.companyId, agents.companyId),
      eq(userCompanyPreferences.primaryAgentId, agents.id)))
    .where(and(eq(agents.companyId, companyId), eq(agents.id, askingAgentId)));
  if (!owners.length || owners.some(row => (row.primaryFor ?? row.creator) !== ownerId)) return "asked_by_other";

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
  for (const turn of turns) {
    if (!turn.responsibleUserId || turn.source === "timer" || turn.contextSnapshot?.executionIdentityCause === "company_default") return "starter_unknown";
    if (turn.responsibleUserId !== ownerId) return "asked_by_other";
    const refusal = await refusalForWake(db, turn, ownerId, depth + 1);
    if (refusal) return refusal;
  }
  return null;
}

/** Who asked, judged alike when a wake-up is made and when its run reaches the computer. */
async function refusalForRequester(db: Reader, input: Request, depth = 0): Promise<OwnComputerRefusal | null> {
  if (depth > 12) return "starter_unknown";
  if (input.actorType === "user") return input.actorId === input.ownerId ? null : input.actorId ? "asked_by_other" : "starter_unknown";
  if (input.actorType === "agent") {
    return input.actorId ? askedInOwnersTurn(db, { companyId: input.companyId, askingAgentId: input.actorId, at: input.askedAt, ownerId: input.ownerId }, depth) : "starter_unknown";
  }
  if (!input.issueId || (input.actorType !== "system" && input.actorType !== null)) return "starter_unknown";
  // Recheck the current task at every fence. For an agent's earlier turn,
  // only a request that already existed when that turn started can explain it.
  const request = await lastRequest(db, input, depth ? input.askedAt : undefined);
  return request ? refusalForRequester(db, { ...input, ...request }, depth + 1) : "starter_unknown";
}

/**
 * Whether a wake-up without a message is the owner's start, whoever the task
 * belongs to: the owner gives a teammate's task to their own agent, or the
 * server carries on what the owner last started there. Its run then belongs to
 * the owner. A wake-up that carries a message always belongs to its author.
 */
export async function ownerStartsTask(db: Reader, input: {
  agent: AgentRef; issueId: string | null; contextSnapshot: Record<string, unknown>; actorType: string | null; actorId: string | null;
}): Promise<string | null> {
  const { wakeCommentIds, wakeCommentId, commentId } = input.contextSnapshot;
  if (!input.issueId || wakeCommentId || commentId || (Array.isArray(wakeCommentIds) && wakeCommentIds.length)) return null;
  const ownerId = await ownComputerOwner(db, input.agent);
  return ownerId && !await refusalForRequester(db, { ...input, askedAt: new Date(), companyId: input.agent.companyId, agentId: input.agent.id, ownerId })
    ? ownerId : null;
}

/** First check, when a wake-up is made: refuses early and with a reason. The task or message itself stays saved. */
export async function refuseOwnComputerWake(db: Reader, input: {
  agent: AgentRef; issueId: string | null; responsibleUserId: string | null; identityCause: string | null;
  actorType: string | null; actorId: string | null;
}): Promise<OwnComputerRefusal | null> {
  const ownerId = await ownComputerOwner(db, input.agent);
  if (!ownerId) return "not_connected";
  if (!input.responsibleUserId || input.identityCause === "company_default") return "starter_unknown";
  if (input.responsibleUserId !== ownerId) return "not_owner";
  return refusalForRequester(db, { ...input, askedAt: new Date(), companyId: input.agent.companyId, agentId: input.agent.id, ownerId });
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
async function refusalForWake(db: Reader, run: RunRef, ownerId: string, depth = 0): Promise<OwnComputerRefusal | null> {
  const [wake] = run.wakeupRequestId ? await db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.id, run.wakeupRequestId), eq(agentWakeupRequests.companyId, run.companyId),
    eq(agentWakeupRequests.agentId, run.agentId))) : [];
  if (!wake) return "starter_unknown";
  const context = (run.contextSnapshot ?? {}) as Record<string, unknown>;
  return refusalForRequester(db, { companyId: run.companyId, agentId: run.agentId, ownerId,
    issueId: run.nativeIssueId ?? run.issueId ?? (typeof context.issueId === "string" ? context.issueId : null),
    actorType: wake.requestedByActorType, actorId: wake.requestedByActorId, askedAt: wake.requestedAt }, depth);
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
  if (active.responsibleUserId !== ownerId) return "not_owner";
  return refusalForWake(db, run, ownerId);
}
