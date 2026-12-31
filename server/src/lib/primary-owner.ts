import { and, eq, inArray, ne } from "drizzle-orm";
import { companyMemberships, userCompanyPreferences, type Db } from "@paperclipai/db";
import { currentNameAuthority } from "./request-attribution.js";

/**
 * Does a person (other than `exceptUserId`) who is an ACTIVE member of the company hold this agent as their primary? A preference outlives its
 * person's membership, so one whose person was archived (or never joined) is not an owner: the agent's name is free.
 */
export async function agentHasActivePrimaryOwner(
  db: Db, companyId: string, agentId: string, exceptUserId?: string, options: { includeInactive?: boolean } = {},
): Promise<boolean> {
  const [row] = await db.select({ id: userCompanyPreferences.id }).from(userCompanyPreferences)
    .innerJoin(companyMemberships, and(
      eq(companyMemberships.companyId, userCompanyPreferences.companyId),
      eq(companyMemberships.principalType, "user"),
      eq(companyMemberships.principalId, userCompanyPreferences.userId),
      options.includeInactive
        ? inArray(companyMemberships.status, ["active", "suspended", "pending"])
        : eq(companyMemberships.status, "active")))
    .where(and(eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.primaryAgentId, agentId),
      exceptUserId ? ne(userCompanyPreferences.userId, exceptUserId) : undefined)).limit(1);
  return Boolean(row);
}

/** A hire still waiting for approval, or still in setup, has no live name yet: nobody's primary fixes it. */
export function agentNameIsLive(agent: { status: string; lifecycleHolds: readonly string[] }): boolean {
  return agent.status !== "pending_approval" && !agent.lifecycleHolds.includes("setup");
}

/**
 * Would the rename check refuse this caller's rename: is the agent live and held as their primary by an active member
 * of the company? The check (agent-lifecycle configuration adapter) refuses such a rename, also for a signed-in
 * instance admin. The implicit local board's own choice does not count against itself, as in that check. The agent
 * detail response carries this answer as `nameFixed`, so the UI need not rebuild it from the SMARTIES list, which
 * leaves out a person who took their primary agent off it.
 */
export async function agentNameFixed(db: Db, agent: { id: string; companyId: string; status: string; lifecycleHolds: readonly string[] }): Promise<boolean> {
  if (!agentNameIsLive(agent)) return false;
  return agentHasActivePrimaryOwner(db, agent.companyId, agent.id, currentNameAuthority().ownerUserId ?? undefined);
}
