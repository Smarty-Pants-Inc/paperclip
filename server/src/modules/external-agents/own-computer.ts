import { isMuseWireProvider, isUuidLike, OWN_COMPUTER_PROVIDER, type InstanceSettings } from "@paperclipai/shared";
import { and, asc, desc, eq, gt, gte, isNotNull, isNull, lte, or, sql } from "drizzle-orm";
import {
  agentApiKeys, agents, agentWakeupRequests, companies, companyMemberships, heartbeatRuns,
  museAgentBindings, runIdentityContexts, userCompanyPreferences, type Db,
} from "@paperclipai/db";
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

/** The person whose computer does this agent's work, or null while none is connected. */
export async function ownComputerOwner(db: Reader, agent: Pick<AgentRef, "id" | "companyId">): Promise<string | null> {
  const [binding] = await db.select({ ownerId: museAgentBindings.operatorId }).from(museAgentBindings).where(and(
    eq(museAgentBindings.companyId, agent.companyId), eq(museAgentBindings.agentId, agent.id),
    eq(museAgentBindings.kind, "own_computer"), isNull(museAgentBindings.revokedAt)));
  return binding?.ownerId ?? null;
}

/**
 * The last person who asked for this task to be worked on by this agent. A
 * refused request counts too: when a teammate moves the owner's waiting task,
 * the server's own safety net must not start it in the owner's name. A refused
 * comment does not count, because a comment does not move the task. An answer to
 * the agent's question arrives as a comment too, but it does move the task.
 */
async function lastPersonToAsk(db: Reader, scope: { companyId: string; agentId: string; issueId: string }): Promise<string | null> {
  const [row] = await db.select({ person: agentWakeupRequests.requestedByActorId }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, scope.companyId), eq(agentWakeupRequests.agentId, scope.agentId),
    eq(agentWakeupRequests.requestedByActorType, "user"),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${scope.issueId}`,
    sql`not (coalesce(${agentWakeupRequests.payload}->>'refusedReason', ${agentWakeupRequests.reason}, '') = 'issue_commented'
      and ${agentWakeupRequests.payload}->>'interactionId' is null)`,
  )).orderBy(desc(agentWakeupRequests.requestedAt), desc(agentWakeupRequests.id)).limit(1);
  return row?.person ?? null;
}

/**
 * An agent's request counts as the owner's only when every turn that agent had
 * open at that moment was the owner's. The task's own origin says nothing here:
 * a teammate's agent can move a task that the owner's agent once created.
 */
async function askedInOwnersTurn(db: Reader, scope: { companyId: string; askingAgentId: string; at: Date; ownerId: string }): Promise<OwnComputerRefusal | null> {
  const turns = await db.select({ personId: heartbeatRuns.responsibleUserId }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, scope.companyId), eq(heartbeatRuns.agentId, scope.askingAgentId),
    lte(heartbeatRuns.startedAt, scope.at), or(isNull(heartbeatRuns.finishedAt), gte(heartbeatRuns.finishedAt, scope.at))));
  if (!turns.length || turns.some(turn => !turn.personId)) return "starter_unknown";
  return turns.every(turn => turn.personId === scope.ownerId) ? null : "asked_by_other";
}

/** Who asked, judged alike when a wake-up is made and when its run reaches the computer. */
async function refusalForRequester(db: Reader, input: {
  companyId: string; agentId: string; issueId: string | null; ownerId: string;
  actorType: string | null; actorId: string | null;
  askedAt: Date;
}): Promise<OwnComputerRefusal | null> {
  if (input.actorType === "user") return input.actorId === input.ownerId ? null : input.actorId ? "asked_by_other" : "starter_unknown";
  if (input.actorType === "agent") {
    return input.actorId ? askedInOwnersTurn(db, { companyId: input.companyId, askingAgentId: input.actorId, at: input.askedAt, ownerId: input.ownerId }) : "starter_unknown";
  }
  // The server itself asks for nobody. It may only carry on what the owner last started.
  if (!input.issueId) return "starter_unknown";
  const person = await lastPersonToAsk(db, { companyId: input.companyId, agentId: input.agentId, issueId: input.issueId });
  return person === input.ownerId ? null : person ? "asked_by_other" : "starter_unknown";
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
async function refusalForWake(db: Reader, run: RunRef, ownerId: string): Promise<OwnComputerRefusal | null> {
  const [wake] = run.wakeupRequestId ? await db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.id, run.wakeupRequestId), eq(agentWakeupRequests.companyId, run.companyId),
    eq(agentWakeupRequests.agentId, run.agentId))) : [];
  if (!wake) return "starter_unknown";
  const context = (run.contextSnapshot ?? {}) as Record<string, unknown>;
  return refusalForRequester(db, { companyId: run.companyId, agentId: run.agentId, ownerId,
    issueId: run.nativeIssueId ?? run.issueId ?? (typeof context.issueId === "string" ? context.issueId : null),
    actorType: wake.requestedByActorType, actorId: wake.requestedByActorId, askedAt: wake.requestedAt });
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
