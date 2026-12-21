import { and, eq, sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { companyMemberships, principalPermissionGrants } from "@paperclipai/db";
import type { PermissionKey } from "@paperclipai/shared";

/**
 * The board actor an agent acts as while it holds a person's unscoped grant of
 * `permissionKey`: the active member whose grant names this agent. Only a grant
 * a board user saved counts; a grant row written by an agent has no granting
 * user. A grant saved with a scope does not count, since the action runs with
 * the person's full access and could reach outside that scope. The actor covers
 * only the agent's company, so every gate the person meets applies unchanged.
 */
export async function agentPermissionGrantActor(
  db: Db,
  agent: { companyId: string; agentId: string; runId?: string },
  permissionKey: PermissionKey,
) {
  const [grantor] = await db.select({ userId: companyMemberships.principalId, membershipRole: companyMemberships.membershipRole })
    .from(principalPermissionGrants)
    .innerJoin(companyMemberships, and(eq(companyMemberships.companyId, principalPermissionGrants.companyId),
      eq(companyMemberships.principalType, "user"),
      eq(companyMemberships.principalId, principalPermissionGrants.grantedByUserId),
      eq(companyMemberships.status, "active")))
    .where(and(
      eq(principalPermissionGrants.companyId, agent.companyId),
      eq(principalPermissionGrants.principalType, "agent"),
      eq(principalPermissionGrants.principalId, agent.agentId),
      eq(principalPermissionGrants.permissionKey, permissionKey),
      sql`coalesce(${principalPermissionGrants.scope}, '{}'::jsonb) = '{}'::jsonb`))
    .limit(1);
  if (!grantor) return null;
  return {
    type: "board", userId: grantor.userId, companyIds: [agent.companyId], isInstanceAdmin: false,
    memberships: [{ companyId: agent.companyId, membershipRole: grantor.membershipRole, status: "active" }],
    source: "board_key", runId: agent.runId,
  } satisfies Express.Request["actor"];
}
