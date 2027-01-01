import { and, eq, gt, inArray, isNull, ne, or, sql } from "drizzle-orm";
import { activityLog, agentMemberships, agents, companyMemberships, instanceUserRoles, invites, userCompanyPreferences, type Db } from "@paperclipai/db";
import { conflict, unprocessable } from "../errors.js";
import { agentHasActivePrimaryOwner } from "../lib/primary-owner.js";
import { persistActivity, publishActivity, type ActivityPublication } from "./activity-log.js";
import { readInstanceAdmin } from "./authorization.js";
import { lockTasksWithOtherSettings, settingsForNewMainAgent } from "./main-agent-task-settings.fork.js";
import { LOCAL_BOARD_USER_ID, retireOtherBindings } from "./primary-agent.js";

/**
 * An invite may name the agent that becomes the invited person's primary agent when they accept it.
 *
 * The invite is the record of whom the agent is for: an invite is used by one person, and an agent is named by at most
 * one open invite. The name is kept in the invite's own columns `primary_agent_id` and `primary_agent_named_by_user_id`.
 * Only the invite create route writes them, for an instance admin and after the checks below; no other writer of
 * invites (a plugin, a chat identity link, the bootstrap script) sets them, and nothing reads a name from an invite's
 * defaults.
 */

/** Why an invite may not name an agent, or why accepting it bound nothing. Each is returned as `details.code`. */
export type InvitePrimaryAgentCode =
  /** The agent is not an agent of the invite's company (another company's, or none). */
  | "primary_agent_not_in_company"
  /** The agent is terminated, waits for approval, or is still held in setup. */
  | "primary_agent_unavailable"
  /** Another open invite names the agent: it is for another person. */
  | "primary_agent_for_another_person"
  /** A person who is not an instance admin made the agent (their own hire), or an agent did. */
  | "primary_agent_not_an_admin_hire"
  /** A member of the company already has the agent as their primary agent. */
  | "primary_agent_taken"
  /** At acceptance: the person who named the agent is no longer an instance admin. */
  | "primary_agent_namer_not_admin"
  /** At acceptance: the person's membership was archived or suspended before the binding took its locks. */
  | "person_not_active_member"
  /** The person accepting already has a primary agent in the company: it is never replaced. */
  | "person_has_primary_agent"
  /** A previous acceptance bound this agent; the preference has since changed. */
  | "primary_agent_binding_ended";

export type InvitePrimaryAgentOutcome =
  | { bound: true; agentId: string; code: null }
  | { bound: false; agentId: null; code: InvitePrimaryAgentCode };

const MESSAGES: Record<InvitePrimaryAgentCode, string> = {
  primary_agent_not_in_company: "The named agent is not an agent of this company.",
  primary_agent_unavailable: "The named agent is terminated, waiting for approval or still being set up.",
  primary_agent_for_another_person: "Another open invite already names this agent: it is for another person.",
  primary_agent_not_an_admin_hire: "Only an agent that an instance admin hired can be named in an invite.",
  primary_agent_taken: "That agent is already another person's primary agent.",
  primary_agent_namer_not_admin: "The person who named this agent is no longer an instance admin, so it was not set.",
  person_not_active_member: "You are no longer an active member of this company, so the agent was not set.",
  person_has_primary_agent: "You already have a primary agent in this company. It was not changed.",
  primary_agent_binding_ended: "This invite set your main agent before. That assignment ended and this invite cannot restore it.",
};

/** The agent an invite names for its person, and who named it, or null. Only a human invite names one. */
export function invitePrimaryAgent(invite: {
  allowedJoinTypes: string; primaryAgentId: string | null; primaryAgentNamedByUserId: string | null;
}): { agentId: string | null; namedByUserId: string | null } | null {
  // Deleting the agent clears its foreign key but not the fact that this invite named one.
  if (invite.allowedJoinTypes !== "human" || (!invite.primaryAgentId && !invite.primaryAgentNamedByUserId)) return null;
  return { agentId: invite.primaryAgentId, namedByUserId: invite.primaryAgentNamedByUserId };
}

/**
 * An invite as the company's invite list and the revoke answer give it: without the agent it names for its person or who
 * named it. Only the instance admin who names the agent is given it back (the create answer), and the invited person
 * through the invite's own read.
 */
export function withoutPrimaryAgentNaming<T extends { primaryAgentId?: string | null; primaryAgentNamedByUserId?: string | null }>(
  invite: T,
): Omit<T, "primaryAgentId" | "primaryAgentNamedByUserId"> {
  const { primaryAgentId: _primaryAgentId, primaryAgentNamedByUserId: _primaryAgentNamedByUserId, ...rest } = invite;
  return rest;
}

/**
 * What the invited person is told before they accept: the agent that accepting makes their primary agent, by id and
 * name. Only the invite's token holder reads it (the invite summary and the accept refusal). Null when the invite names none.
 */
export async function invitePrimaryAgentDisclosure(db: Db, invite: {
  companyId: string | null; allowedJoinTypes: string; primaryAgentId: string | null; primaryAgentNamedByUserId: string | null;
}): Promise<{ id: string; name: string } | null> {
  const named = invitePrimaryAgent(invite);
  if (!named?.agentId || !invite.companyId) return null;
  const [agent] = await db.select({ id: agents.id, name: agents.name }).from(agents)
    .where(and(eq(agents.companyId, invite.companyId), eq(agents.id, named.agentId))).limit(1);
  return agent ?? null;
}

/** An instance admin now, read from this server's own records (the local board counts as one). */
async function isInstanceAdminNow(db: Db, userId: string | null): Promise<boolean> {
  if (!userId) return false;
  return userId === LOCAL_BOARD_USER_ID || readInstanceAdmin(db, userId);
}

type AgentRow = typeof agents.$inferSelect;

function unavailable(agent: AgentRow) {
  return agent.status === "terminated" || agent.status === "pending_approval" || agent.lifecycleHolds.includes("setup");
}

/** The company's agent, under its row lock (the order every primary agent write takes: the agent, then the preference). */
async function lockAgent(tx: Db, companyId: string, agentId: string): Promise<AgentRow | null> {
  const [agent] = await tx.select().from(agents)
    .where(and(eq(agents.companyId, companyId), eq(agents.id, agentId))).for("update");
  return agent ?? null;
}

/** Instance admins can have a primary without a membership. Invites must not retire it. */
async function takenForInvite(db: Db, companyId: string, agentId: string, exceptUserId?: string) {
  if (await agentHasActivePrimaryOwner(db, companyId, agentId, exceptUserId, { includeInactive: true })) return true;
  const pref = userCompanyPreferences;
  const [admin] = await db.select({ userId: pref.userId }).from(pref)
    .leftJoin(instanceUserRoles, eq(instanceUserRoles.userId, pref.userId))
    .where(and(eq(pref.companyId, companyId), eq(pref.primaryAgentId, agentId),
      exceptUserId ? ne(pref.userId, exceptUserId) : undefined,
      or(eq(pref.userId, LOCAL_BOARD_USER_ID), eq(instanceUserRoles.role, "instance_admin")))).limit(1);
  return Boolean(admin);
}

/**
 * The checks for naming an agent in a new invite, in the transaction that inserts the invite, under the agent's row lock:
 * so two open invites cannot name one agent, and an agent cannot become someone's primary agent between the check and the insert.
 * Throws the refusal; returns nothing when the agent may be named.
 */
export async function assertInviteMayNamePrimaryAgent(tx: Db, companyId: string, agentId: string) {
  const refuse = (code: InvitePrimaryAgentCode, status: 409 | 422) => {
    throw status === 409 ? conflict(MESSAGES[code], { code }) : unprocessable(MESSAGES[code], { code });
  };
  const agent = await lockAgent(tx, companyId, agentId);
  if (!agent) return refuse("primary_agent_not_in_company", 422);
  if (unavailable(agent)) return refuse("primary_agent_unavailable", 422);
  // A suspended or pending member is restored with their preference, so they count as an owner too.
  if (await takenForInvite(tx, companyId, agentId)) {
    return refuse("primary_agent_taken", 409);
  }
  if (!(await isInstanceAdminNow(tx, agent.createdByUserId))) return refuse("primary_agent_not_an_admin_hire", 409);
  const [named] = await tx.select({ id: invites.id }).from(invites).where(and(
    eq(invites.companyId, companyId), eq(invites.primaryAgentId, agentId),
    isNull(invites.acceptedAt), isNull(invites.revokedAt), gt(invites.expiresAt, new Date()),
  )).limit(1);
  if (named) return refuse("primary_agent_for_another_person", 409);
}

const PAST_REASONS: Partial<Record<InvitePrimaryAgentCode, string>> = {
  primary_agent_taken: "That agent was already another person's primary agent.",
  primary_agent_not_in_company: "The named agent was no longer in this company.",
  primary_agent_unavailable: "The named agent was unavailable.",
  primary_agent_namer_not_admin: "The person who named the agent was no longer an instance admin.",
  person_not_active_member: "You were not an active member at the time.",
  person_has_primary_agent: "You already had a primary agent. It was not changed.",
};

type Decision = InvitePrimaryAgentOutcome & { message: string | null; replayed?: boolean };

/** A decision identifies the accepting account even on a rejoin that reused an older request.
 * Return the earliest one. The reason describes that moment, not today's circumstances. */
export async function recordedInviteDecision(db: Db, companyId: string, userId: string, inviteId: string, agentId: string | null): Promise<Decision | null> {
  const [entry] = await db.select({ action: activityLog.action, details: activityLog.details,
    current: userCompanyPreferences.primaryAgentId }).from(activityLog)
    .leftJoin(userCompanyPreferences, and(eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.userId, userId)))
    .where(and(
      eq(activityLog.companyId, companyId), eq(activityLog.entityType, "user_preference"), eq(activityLog.entityId, userId),
      eq(activityLog.actorType, "user"), eq(activityLog.actorId, userId),
      inArray(activityLog.action, ["primary_agent.bound_from_invite", "primary_agent.invite_binding_refused"]),
      sql`${activityLog.details} ->> 'inviteId' = ${inviteId}`,
    )).orderBy(activityLog.createdAt, activityLog.id).limit(1);
  if (!entry) return null;
  if (entry.action === "primary_agent.bound_from_invite") {
    if (agentId && entry.current === agentId) return { bound: true, agentId, code: null, message: null };
    return { bound: false, agentId: null, code: "primary_agent_binding_ended", message: MESSAGES.primary_agent_binding_ended, replayed: true };
  }
  const code = entry.details?.code as InvitePrimaryAgentCode;
  return { bound: false, agentId: null, code, message: PAST_REASONS[code] ?? "The agent could not be assigned at the time.", replayed: true };
}

/**
 * The invited person accepted: make the named agent their primary agent, in the same step, when they have none.
 * Never replaces a primary agent the person already has. The person's own acceptance is the consent, so the record
 * names them as the actor, with the invite and who named the agent. Like every primary agent record, it names no agent.
 * A refusal changes nothing but its own record: the person's membership stands either way.
 * A returning person may already have the named agent as their primary: it stays theirs, they follow it again, and this
 * invite is recorded like any other. Accepting the same used invite again changes and records nothing more.
 */
export async function bindInvitedPrimaryAgent(db: Db, input: {
  companyId: string; userId: string; inviteId: string; agentId: string | null; namedByUserId: string | null;
}): Promise<Decision> {
  const { companyId, userId, inviteId, agentId } = input;
  const result = await db.transaction(async tx => {
    const txDb = tx as unknown as Db;
    const publications: ActivityPublication[] = [];
    if (agentId) await lockTasksWithOtherSettings(txDb, companyId, agentId);
    const agent = agentId ? await lockAgent(txDb, companyId, agentId) : null;
    await tx.insert(userCompanyPreferences).values({ companyId, userId }).onConflictDoNothing();
    const [preference] = await tx.select().from(userCompanyPreferences).where(and(
      eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.userId, userId))).for("update");
    const current = preference?.primaryAgentId ?? null;

    // The preference lock serializes completions even when the agent has been deleted.
    const prior = await recordedInviteDecision(txDb, companyId, userId, inviteId, agentId);
    if (prior) return { outcome: prior, publications };
    // Read under the locks, as when an instance admin sets it: a membership archived while this waited is seen.
    const [member] = await tx.select({ id: companyMemberships.id }).from(companyMemberships).where(and(
      eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalType, "user"),
      eq(companyMemberships.principalId, userId), eq(companyMemberships.status, "active"))).limit(1);

    async function recordRefusal(code: InvitePrimaryAgentCode) {
      const { publication } = await persistActivity(txDb, {
        companyId, actorType: "user", actorId: userId, action: "primary_agent.invite_binding_refused",
        entityType: "user_preference", entityId: userId, details: { inviteId, code },
      });
      publications.push(publication);
      return { outcome: { bound: false, agentId: null, code, message: MESSAGES[code] } as const, publications };
    }
    if (!member) return recordRefusal("person_not_active_member");
    if (!agent || !agentId) return recordRefusal("primary_agent_not_in_company");
    if (current && current !== agentId) return recordRefusal("person_has_primary_agent");
    // Keeping the person's own agent is not a new assignment.
    if (!current && !(await isInstanceAdminNow(txDb, input.namedByUserId))) return recordRefusal("primary_agent_namer_not_admin");
    if (unavailable(agent)) return recordRefusal("primary_agent_unavailable");
    if (await takenForInvite(txDb, companyId, agentId, userId)) {
      return recordRefusal("primary_agent_taken");
    }
    // Only archived members' bindings can be left here (the owner check refused the rest): they end with this one.
    publications.push(...await retireOtherBindings(txDb, companyId, agentId, userId, "user", userId));
    // The person follows their primary agent, as when they choose it themselves.
    await tx.insert(agentMemberships).values({ companyId, agentId, userId, state: "joined", updatedAt: new Date() })
      .onConflictDoUpdate({
        target: [agentMemberships.companyId, agentMemberships.userId, agentMemberships.agentId],
        set: { state: "joined", updatedAt: new Date() },
      });
    await tx.update(userCompanyPreferences)
      .set({ primaryAgentId: agentId, primaryAgentInitialized: true, updatedAt: new Date() })
      .where(and(eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.userId, userId),
        // Written only while the person has none, or this one already (the lock above holds it).
        or(isNull(userCompanyPreferences.primaryAgentId), eq(userCompanyPreferences.primaryAgentId, agentId))));
    if (current !== agentId) await settingsForNewMainAgent(txDb, companyId, agentId);
    const { publication } = await persistActivity(txDb, {
      companyId, actorType: "user", actorId: userId, action: "primary_agent.bound_from_invite",
      entityType: "user_preference", entityId: userId, details: { inviteId, namedByUserId: input.namedByUserId },
    });
    publications.push(publication);
    return { outcome: { bound: true, agentId, code: null, message: null } as const, publications };
  });
  for (const publication of result.publications) publishActivity(publication);
  return result.outcome;
}
