import { and, eq, inArray, isNotNull, or, sql, type SQL } from "drizzle-orm";
import { type Db, connectionGrants, heartbeatRuns, secretAccessEvents, toolInvocations } from "@paperclipai/db";

/**
 * Whether a saved conversation may hold a person's own data that this run's responsible user must not
 * inherit: a run on that session used a credential owned by a different person (or by any person, when this
 * run has no responsible user). An organization AI grant names no person, so without this check a
 * conversation would continue for whoever writes next.
 *
 * It reads the product's own records of the session's runs:
 * - every secret-backed credential resolved for a run, with its owner (secret_access_events: personal
 *   connection tokens, a person's secrets, Git and GitHub operation credentials, broker tokens);
 * - every tool call through the gateway on a connection that holds a personal grant of the person who was
 *   responsible for that run, whatever supplied its credential (tool_invocations).
 */
export async function anotherPersonsCredentialInSession(db: Db, input: {
  companyId: string;
  agentId: string;
  sessionIds: readonly (string | null | undefined)[];
  responsibleUserId: string | null;
}): Promise<boolean> {
  const ids = [...new Set(input.sessionIds.filter((id): id is string => typeof id === "string" && id.length > 0))];
  if (ids.length === 0) return false;
  const sessionRuns = db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, input.companyId),
    eq(heartbeatRuns.agentId, input.agentId),
    or(
      inArray(sql`${heartbeatRuns.nativeSessionId}::text`, ids),
      inArray(heartbeatRuns.sessionIdBefore, ids),
      inArray(heartbeatRuns.sessionIdAfter, ids),
    ),
  ));
  const notThisPerson = (owner: SQL | typeof secretAccessEvents.credentialOwnerUserId | typeof connectionGrants.subjectUserId) =>
    input.responsibleUserId === null ? sql`true` : sql`${owner} is distinct from ${input.responsibleUserId}`;
  const [credential] = await db.select({ id: secretAccessEvents.id }).from(secretAccessEvents).where(and(
    eq(secretAccessEvents.companyId, input.companyId),
    inArray(secretAccessEvents.heartbeatRunId, sessionRuns),
    eq(secretAccessEvents.outcome, "success"),
    isNotNull(secretAccessEvents.credentialOwnerUserId),
    notThisPerson(secretAccessEvents.credentialOwnerUserId),
  )).limit(1);
  if (credential) return true;
  const [tool] = await db.select({ id: toolInvocations.id }).from(toolInvocations)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, toolInvocations.runId), eq(heartbeatRuns.companyId, toolInvocations.companyId)))
    .innerJoin(connectionGrants, and(
      eq(connectionGrants.companyId, toolInvocations.companyId),
      eq(connectionGrants.connectionId, toolInvocations.connectionId),
      eq(connectionGrants.kind, "user"),
      eq(connectionGrants.subjectUserId, heartbeatRuns.responsibleUserId),
    ))
    .where(and(
      eq(toolInvocations.companyId, input.companyId),
      inArray(toolInvocations.runId, sessionRuns),
      notThisPerson(connectionGrants.subjectUserId),
    )).limit(1);
  return Boolean(tool);
}
