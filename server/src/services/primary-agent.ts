import { and, eq, isNotNull, ne, type SQL } from "drizzle-orm";
import { agentMemberships, agents, authUsers, companyMemberships, principalPermissionGrants, userCompanyPreferences, type Db } from "@paperclipai/db";
import { INBOX_READ_PERMISSION } from "./inbox-read-grant-scope.js";
import type { PrimaryAgentPreference } from "@paperclipai/shared";
import { conflict, forbidden, notFound, unprocessable } from "../errors.js";
import { persistActivity, publishActivity } from "./activity-log.js";
import { agentHasActivePrimaryOwner } from "../lib/primary-owner.js";
import { resourceMembershipService } from "./resource-memberships.js";

const preferenceWhere = (companyId: string, userId: string) => and(
  eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.userId, userId),
);

/** Call inside the transaction that creates the human's agent. The unique key
 * arbitrates concurrent first creations; an explicit or cleared choice wins. */
export async function initializePrimaryAgent(db: Db, companyId: string, userId: string, agentId: string) {
  const [row] = await db.insert(userCompanyPreferences).values({
    companyId, userId, primaryAgentId: agentId, primaryAgentInitialized: true,
  }).onConflictDoUpdate({
    target: [userCompanyPreferences.companyId, userCompanyPreferences.userId],
    set: { primaryAgentId: agentId, primaryAgentInitialized: true, updatedAt: new Date() },
    setWhere: eq(userCompanyPreferences.primaryAgentInitialized, false),
  }).returning();
  if (row) await persistActivity(db, {
    companyId, actorType: "user", actorId: userId, action: "primary_agent.initialized",
    entityType: "user_preference", entityId: userId,
  });
}

/** The implicit account of a local-trusted deployment (server/src/index.ts, board-claim.ts): never a person. */
export const LOCAL_BOARD_USER_ID = "local-board";

/**
 * Each person's primary agent in a company. People only: the person must be an ACTIVE 'user' member with a user
 * record (a former member's preference outlives their membership), and not the implicit local board account. A
 * terminated agent is nobody's primary agent here.
 */
function primaryAgentRows(db: Db, companyId: string, ...conditions: Array<SQL | undefined>) {
  return db.select({
    userId: userCompanyPreferences.userId, userName: authUsers.name, userEmail: authUsers.email, agentId: agents.id,
  }).from(userCompanyPreferences)
    .innerJoin(agents, and(eq(agents.id, userCompanyPreferences.primaryAgentId), eq(agents.companyId, userCompanyPreferences.companyId)))
    .innerJoin(companyMemberships, and(eq(companyMemberships.companyId, userCompanyPreferences.companyId),
      eq(companyMemberships.principalType, "user"), eq(companyMemberships.principalId, userCompanyPreferences.userId),
      eq(companyMemberships.status, "active")))
    .innerJoin(authUsers, eq(authUsers.id, userCompanyPreferences.userId))
    .where(and(eq(userCompanyPreferences.companyId, companyId), isNotNull(userCompanyPreferences.primaryAgentId),
      ne(agents.status, "terminated"), ne(userCompanyPreferences.userId, LOCAL_BOARD_USER_ID), ...conditions));
}

/**
 * The list of who is whose primary agent, for people and for primary agents alike. It is the one place a person's
 * own choice to leave their primary agent off the list applies. Delivery to a person's primary agent never reads
 * this list (primaryAgentOf).
 */
export function listPrimaryAgents(db: Db, companyId: string, exclude: { userId?: string | null; agentId?: string | null } = {}) {
  return primaryAgentRows(db, companyId,
    exclude.userId ? ne(userCompanyPreferences.userId, exclude.userId) : undefined,
    exclude.agentId ? ne(agents.id, exclude.agentId) : undefined)
    .orderBy(agents.name, userCompanyPreferences.userId);
}

/** The person's current primary agent in the company, for delivery: the same people as the list, with no list filter. */
export async function primaryAgentOf(db: Db, companyId: string, userId: string): Promise<string | null> {
  const [row] = await primaryAgentRows(db, companyId, eq(userCompanyPreferences.userId, userId)).limit(1);
  return row?.agentId ?? null;
}

/** True when an active member of the company has this agent as their primary. Used to keep its name fixed. */
export const isSomeonesPrimaryAgent = agentHasActivePrimaryOwner;

/** Keep initialization sticky when the primary leaves or is terminated. */
export async function clearPrimaryAgent(db: Db, companyId: string, agentId: string, userId?: string) {
  const rows = await db.update(userCompanyPreferences).set({
    primaryAgentId: null, updatedAt: new Date(),
  }).where(and(
    eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.primaryAgentId, agentId),
    userId ? eq(userCompanyPreferences.userId, userId) : undefined,
  )).returning();
  for (const row of rows) await persistActivity(db, {
    companyId, actorType: "system", actorId: "primary-agent-lifecycle", action: "primary_agent.cleared",
    entityType: "user_preference", entityId: row.userId,
  });
}

/**
 * Under the agent's row lock, when the agent goes to a new person: retire the binding of every other person (only archived members
 * are left once the ownership check has passed). A person restored later has no binding, so no second owner appears. One activity
 * record per retirement names the actor and the person whose binding ended, and the new person as a detail; it carries no agent.
 */
async function retireOtherBindings(tx: Db, companyId: string, agentId: string, newUserId: string, actorType: "user" | "system", actorId: string) {
  const retired = await tx.update(userCompanyPreferences).set({ primaryAgentId: null, updatedAt: new Date() }).where(and(
    eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.primaryAgentId, agentId),
    ne(userCompanyPreferences.userId, newUserId))).returning();
  const publications = [];
  for (const row of retired) {
    const { publication } = await persistActivity(tx, {
      companyId, actorType, actorId, action: "primary_agent.binding_retired",
      entityType: "user_preference", entityId: row.userId, details: { newUserId },
    });
    publications.push(publication);
  }
  return publications;
}

export function primaryAgentService(db: Db) {
  async function get(companyId: string, userId: string): Promise<PrimaryAgentPreference> {
    const row = await db.query.userCompanyPreferences.findFirst({ where: preferenceWhere(companyId, userId) });
    return {
      companyId, userId, primaryAgentId: row?.primaryAgentId ?? null, initialized: row?.primaryAgentInitialized ?? false,
      listed: row?.primaryAgentListed ?? true,
      // Present when the person's own switch is on; the switch route always states it.
      ...(row?.primaryAgentAnswersEnabled ? { answersEnabled: true } : {}),
    };
  }
  return {
    get,
    /**
     * The person's own choice to keep their primary agent on or off other people's SMARTIES list. The route lets only
     * the signed-in person reach this, for their own row. It changes nothing else: the agent keeps its owner, its
     * conversation and its messages. The choice stays with the person when their primary agent changes.
     */
    async setListed(companyId: string, userId: string, listed: boolean) {
      const result = await db.transaction(async tx => {
        const txDb = tx as unknown as Db;
        await tx.insert(userCompanyPreferences).values({ companyId, userId }).onConflictDoNothing();
        const [locked] = await tx.select().from(userCompanyPreferences).where(preferenceWhere(companyId, userId)).for("update");
        if ((locked?.primaryAgentListed ?? true) === listed) {
          return { preference: await primaryAgentService(txDb).get(companyId, userId), publication: null };
        }
        await tx.update(userCompanyPreferences).set({ primaryAgentListed: listed, updatedAt: new Date() })
          .where(preferenceWhere(companyId, userId));
        const { publication } = await persistActivity(txDb, {
          companyId, actorType: "user", actorId: userId, action: "primary_agent.listing_updated",
          // Company-visible, like the other preference records: whose row and the new choice, never the agent.
          entityType: "user_preference", entityId: userId, details: { listed },
        });
        return { preference: await primaryAgentService(txDb).get(companyId, userId), publication };
      });
      if (result.publication) publishActivity(result.publication);
      return result.preference;
    },
    /**
     * The person's own switch: their current primary agent may answer the cards and approvals that are theirs (off by
     * default). The route lets only the signed-in person reach this, for their own row. Turning it on also gives their
     * current primary agent the inbox:read grant scoped to them, as their own act, so the agent can see the cards it may
     * answer; turning it off takes away only the grant that the switch gave. An agent that already holds an inbox:read
     * grant keeps it as it is, and the switch neither widens nor removes it. One activity record names the person, the
     * new choice and the grant; never the cards.
     */
    async setAnswersEnabled(companyId: string, userId: string, enabled: boolean) {
      const result = await db.transaction(async tx => {
        const txDb = tx as unknown as Db;
        await tx.insert(userCompanyPreferences).values({ companyId, userId }).onConflictDoNothing();
        const [locked] = await tx.select().from(userCompanyPreferences).where(preferenceWhere(companyId, userId)).for("update");
        if ((locked?.primaryAgentAnswersEnabled ?? false) === enabled) {
          return { preference: { ...await primaryAgentService(txDb).get(companyId, userId), answersEnabled: enabled }, publication: null };
        }
        let grantId: string | null = null;
        let grantAgentId: string | null = null;
        let grantOutcome: "given" | "already_held" | "removed" | "none" = "none";
        if (enabled) {
          grantAgentId = locked?.primaryAgentId ?? null;
          if (grantAgentId) {
            const [held] = await tx.select({ id: principalPermissionGrants.id }).from(principalPermissionGrants).where(and(
              eq(principalPermissionGrants.companyId, companyId), eq(principalPermissionGrants.principalType, "agent"),
              eq(principalPermissionGrants.principalId, grantAgentId),
              eq(principalPermissionGrants.permissionKey, INBOX_READ_PERMISSION))).for("update");
            if (held) {
              grantOutcome = "already_held";
            } else {
              const [created] = await tx.insert(principalPermissionGrants).values({
                companyId, principalType: "agent", principalId: grantAgentId, permissionKey: INBOX_READ_PERMISSION,
                scope: { userId }, grantedByUserId: userId,
              }).returning({ id: principalPermissionGrants.id });
              grantId = created?.id ?? null;
              grantOutcome = "given";
            }
          }
        } else if (locked?.primaryAgentAnswersGrantId) {
          const [removed] = await tx.delete(principalPermissionGrants).where(and(
            eq(principalPermissionGrants.id, locked.primaryAgentAnswersGrantId),
            eq(principalPermissionGrants.companyId, companyId),
            eq(principalPermissionGrants.permissionKey, INBOX_READ_PERMISSION),
            eq(principalPermissionGrants.grantedByUserId, userId))).returning({
            id: principalPermissionGrants.id, principalId: principalPermissionGrants.principalId });
          if (removed) {
            grantId = removed.id;
            grantAgentId = removed.principalId;
            grantOutcome = "removed";
          }
        }
        await tx.update(userCompanyPreferences).set({
          primaryAgentAnswersEnabled: enabled,
          primaryAgentAnswersGrantId: enabled ? grantId : null,
          updatedAt: new Date(),
        }).where(preferenceWhere(companyId, userId));
        const { publication } = await persistActivity(txDb, {
          companyId, actorType: "user", actorId: userId, action: "primary_agent.answers_updated",
          entityType: "user_preference", entityId: userId,
          details: { enabled, inboxReadGrant: grantOutcome, ...(grantAgentId ? { grantAgentId } : {}),
            ...(grantId ? { grantId } : {}) },
        });
        return { preference: { ...await primaryAgentService(txDb).get(companyId, userId), answersEnabled: enabled }, publication };
      });
      if (result.publication) publishActivity(result.publication);
      return result.preference;
    },
    /**
     * An instance admin sets ANOTHER named person's primary agent. Under the agent's row lock and then the person's
     * preference row lock (the order `set` takes): the person must be an active member, the agent live and not held
     * in setup, no other active member may hold it as their primary, and a change made meanwhile is refused
     * (`whileCurrent`). The activity names the admin and the person and carries no agent.
     */
    async setForPerson(companyId: string, userId: string, agentId: string, adminUserId: string, options: { whileCurrent?: string | null } = {}) {
      const result = await db.transaction(async tx => {
        const txDb = tx as unknown as Db;
        const [agent] = await tx.select().from(agents)
          .where(and(eq(agents.companyId, companyId), eq(agents.id, agentId))).for("update");
        if (!agent) throw notFound("Agent not found");
        if (agent.status === "terminated" || agent.status === "pending_approval" || agent.lifecycleHolds.includes("setup")) {
          throw unprocessable("Choose an active, approved agent that is not still being set up.");
        }
        // A suspended or pending member is restored with their preference, so they count as an owner too.
        if (await agentHasActivePrimaryOwner(txDb, companyId, agentId, userId, { includeInactive: true })) {
          throw conflict("That agent is already another person's primary agent. One agent belongs to one person.");
        }
        await tx.insert(userCompanyPreferences).values({ companyId, userId }).onConflictDoNothing();
        const [locked] = await tx.select().from(userCompanyPreferences).where(preferenceWhere(companyId, userId)).for("update");
        if (options.whileCurrent !== undefined && (locked?.primaryAgentId ?? null) !== options.whileCurrent) {
          throw conflict("This person's primary agent changed meanwhile. Reload and choose again.");
        }
        // Checked under the locks, so a membership archived while this waited is seen.
        const [member] = await tx.select({ id: companyMemberships.id }).from(companyMemberships).where(and(
          eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalType, "user"),
          eq(companyMemberships.principalId, userId), eq(companyMemberships.status, "active"))).limit(1);
        if (!member) throw unprocessable("That person is not an active member of this company.");
        const retirements = await retireOtherBindings(txDb, companyId, agentId, userId, "user", adminUserId);
        // The person now follows the agent (as when they choose it themselves).
        await tx.insert(agentMemberships).values({ companyId, agentId, userId, state: "joined", updatedAt: new Date() })
          .onConflictDoUpdate({
            target: [agentMemberships.companyId, agentMemberships.userId, agentMemberships.agentId],
            set: { state: "joined", updatedAt: new Date() },
          });
        await tx.insert(userCompanyPreferences).values({
          companyId, userId, primaryAgentId: agentId, primaryAgentInitialized: true,
        }).onConflictDoUpdate({
          target: [userCompanyPreferences.companyId, userCompanyPreferences.userId],
          set: { primaryAgentId: agentId, primaryAgentInitialized: true, updatedAt: new Date() },
        });
        const { publication } = await persistActivity(txDb, {
          companyId, actorType: "user", actorId: adminUserId, action: "primary_agent.set_by_admin",
          entityType: "user_preference", entityId: userId,
        });
        return { preference: await primaryAgentService(txDb).get(companyId, userId), publication, retirements };
      });
      publishActivity(result.publication);
      for (const publication of result.retirements) publishActivity(publication);
      return result.preference;
    },
    /**
     * `whileCurrent`: set only while the person's primary agent is still this one (the value a caller decided on).
     * `exclusive`: refuse an agent another person (active or suspended) holds as their primary, checked under the agent's row lock
     * so a racing assignment cannot leave the agent two owners.
     */
    async set(companyId: string, userId: string, agentId: string, actor: Express.Request["actor"], options: { whileCurrent?: string | null; exclusive?: boolean } = {}) {
      const result = await db.transaction(async tx => {
        const txDb = tx as unknown as Db;
        // Same lock order as leave/termination: agent, then preference. A racing
        // lifecycle change cannot leave a newly crowned unavailable agent.
        const [agent] = await tx.select().from(agents)
          .where(and(eq(agents.companyId, companyId), eq(agents.id, agentId))).for("update");
        if (!agent) throw notFound("Agent not found");
        if (agent.status === "terminated" || agent.status === "pending_approval" || agent.lifecycleHolds.includes("setup")) {
          throw unprocessable("Choose an active, approved agent as your primary.");
        }
        if (options.exclusive && await agentHasActivePrimaryOwner(txDb, companyId, agentId, userId, { includeInactive: true })) {
          throw forbidden("That is another person's primary agent. Choose an agent of your own as your primary.");
        }
        await resourceMembershipService(txDb).updateAgent({ companyId, userId, agentId, state: "joined", actor });
        // Serialize personal changes even when they target different agents.
        await tx.insert(userCompanyPreferences).values({ companyId, userId }).onConflictDoNothing();
        const [locked] = await tx.select().from(userCompanyPreferences).where(preferenceWhere(companyId, userId)).for("update");
        if (options.whileCurrent !== undefined && (locked?.primaryAgentId ?? null) !== options.whileCurrent) {
          throw conflict("Your primary agent changed meanwhile. Reload and choose again.");
        }
        // Only archived members' bindings are left here (the check above refused the rest): they end with this choice.
        const retirements = options.exclusive ? await retireOtherBindings(txDb, companyId, agentId, userId, "user", userId) : [];
        await tx.insert(userCompanyPreferences).values({
          companyId, userId, primaryAgentId: agentId, primaryAgentInitialized: true,
        }).onConflictDoUpdate({
          target: [userCompanyPreferences.companyId, userCompanyPreferences.userId],
          set: { primaryAgentId: agentId, primaryAgentInitialized: true, updatedAt: new Date() },
        });
        const { publication } = await persistActivity(txDb, {
          companyId, actorType: "user", actorId: userId, action: "primary_agent.updated",
          // Activity and its live events are company-visible. Audit the change
          // without disclosing the user's private agent selection.
          entityType: "user_preference", entityId: userId,
        });
        return { preference: await primaryAgentService(txDb).get(companyId, userId), publication, retirements };
      });
      publishActivity(result.publication);
      for (const publication of result.retirements) publishActivity(publication);
      return result.preference;
    },
  };
}
