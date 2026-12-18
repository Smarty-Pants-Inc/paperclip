import { and, eq, inArray, ne } from "drizzle-orm";
import { companyMemberships, userCompanyPreferences, type Db } from "@paperclipai/db";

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
