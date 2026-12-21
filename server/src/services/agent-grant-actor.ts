import { and, eq, sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { agents, companyMemberships, heartbeatRuns, principalPermissionGrants } from "@paperclipai/db";
import { isUuidLike, type PermissionKey } from "@paperclipai/shared";
import { APPROVALS_DECIDE_PERMISSION, isPersonsCurrentMainAgent } from "./approvals-decide-grant.js";
// Fork: an approvals:decide grant counts only while the agent is the grantor's current main agent.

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
  options: { lockGrant?: boolean } = {},
) {
  // Fork: a delegated decision that must hold the grant still takes the revocation route's
  // lock order: FOR KEY SHARE on the agent row first, then FOR SHARE on the grant row.
  // A concurrent PATCH permission-grants write must wait on the grant row until the decision commits.
  if (options.lockGrant) {
    await db.select({ id: agents.id }).from(agents)
      .where(and(eq(agents.id, agent.agentId), eq(agents.companyId, agent.companyId))).for("key share");
  }
  const grantQuery = db.select({ userId: companyMemberships.principalId, membershipRole: companyMemberships.membershipRole })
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
      sql`coalesce(${principalPermissionGrants.scope}, '{}'::jsonb) = '{}'::jsonb`));
  const [grantor] = await (options.lockGrant
    ? grantQuery.for("share", { of: principalPermissionGrants }).limit(1)
    : grantQuery.limit(1));
  if (!grantor) return null;
  // Fork: approvals:decide is a person's own delegation to their current main agent; a worker or
  // former main agent holding a stale grant no longer acts for that person.
  if (permissionKey === APPROVALS_DECIDE_PERMISSION
    && !await isPersonsCurrentMainAgent(db, agent.companyId, grantor.userId, agent.agentId)) return null;
  return {
    type: "board", userId: grantor.userId, companyIds: [agent.companyId], isInstanceAdmin: false,
    memberships: [{ companyId: agent.companyId, membershipRole: grantor.membershipRole, status: "active" }],
    source: "board_key", runId: agent.runId,
  } satisfies Express.Request["actor"];
}

/**
 * Fork: whether the agent is using a person's grant from one of its own runs, in its own company, that is
 * under way for that person. A key on its own, a finished run, or work started for someone else is not enough.
 */
export async function isLiveAgentRunForPerson(
  db: Db,
  agent: { companyId: string; agentId: string; runId?: string },
  personUserId: string,
) {
  if (!agent.runId || !isUuidLike(agent.runId)) return false;
  const [run] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.id, agent.runId),
    eq(heartbeatRuns.companyId, agent.companyId),
    eq(heartbeatRuns.agentId, agent.agentId),
    eq(heartbeatRuns.status, "running"),
    eq(heartbeatRuns.responsibleUserId, personUserId),
  )).limit(1);
  return Boolean(run);
}
