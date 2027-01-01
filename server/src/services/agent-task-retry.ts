import { and, count, eq, gt, sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { activityLog, agentWakeupRequests, companyMemberships, heartbeatRuns, principalPermissionGrants } from "@paperclipai/db";
import { HttpError } from "../errors.js";
import { logActivity, publishActivity, type ActivityPublication } from "./activity-log.js";

/** Retries one granted agent may request on one task in a rolling day. */
export const AGENT_TASK_RETRY_DAILY_CAP = 3;
export const AGENT_TASK_RETRY_ACTION = "issue.retry_requested_by_agent";

/**
 * The board actor an agent presses Retry as by a grant: the active member
 * whose tasks:retry grant names this agent, with the grant's id. On a person's
 * main agent it counts only as retryGrantCounts says (owner-agent-retry.ts).
 * Only a grant a board user saved counts;
 * a grant row written by an agent has no granting user. A grant saved with a
 * scope does not count, since the Retry runs with the person's full task
 * access and could reach outside that scope. The actor covers only
 * the agent's company, so every Retry gate the person meets applies unchanged.
 */
export async function agentTaskRetryActor(db: Db, agent: { companyId: string; agentId: string; runId?: string }) {
  const [grantor] = await db.select({ userId: companyMemberships.principalId, membershipRole: companyMemberships.membershipRole,
    grantId: principalPermissionGrants.id })
    .from(principalPermissionGrants)
    .innerJoin(companyMemberships, and(eq(companyMemberships.companyId, principalPermissionGrants.companyId),
      eq(companyMemberships.principalType, "user"),
      eq(companyMemberships.principalId, principalPermissionGrants.grantedByUserId),
      eq(companyMemberships.status, "active")))
    .where(and(
      eq(principalPermissionGrants.companyId, agent.companyId),
      eq(principalPermissionGrants.principalType, "agent"),
      eq(principalPermissionGrants.principalId, agent.agentId),
      eq(principalPermissionGrants.permissionKey, "tasks:retry"),
      sql`coalesce(${principalPermissionGrants.scope}, '{}'::jsonb) = '{}'::jsonb`))
    .limit(1);
  if (!grantor) return null;
  return { grantId: grantor.grantId, actor: {
    type: "board", userId: grantor.userId, companyIds: [agent.companyId], isInstanceAdmin: false,
    memberships: [{ companyId: agent.companyId, membershipRole: grantor.membershipRole, status: "active" }],
    source: "board_key", runId: agent.runId,
  } satisfies Express.Request["actor"] };
}

/** Whether the run id the agent sent names one of its own runs in its company. */
export async function agentOwnsRun(db: Db, input: { companyId: string; agentId: string; runId: string }) {
  if (!isUuidLike(input.runId)) return false;
  const [run] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.id, input.runId),
    eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId)));
  return Boolean(run);
}

/**
 * Count an agent's Retry toward its daily cap on the task. The activity row
 * names the agent, the person it pressed for (`forUserId`) and the basis that
 * let it (`switch` or `grant`; a grant also names its grantor), and is written
 * after every check the route makes without the task's lock and before the
 * Retry, so a stale, refused or failed attempt counts and a refusal at the door
 * does not. A replay is the same key from the same agent for the same person on
 * the same task: one whose receipt this agent saved, or that this agent already
 * counted within the current 24-hour window (a row from before the person was
 * recorded names the grantor instead). It counts once and is never a second
 * attempt; an old unsaved attempt from outside the window cannot bypass today's cap.
 */
export async function recordAgentTaskRetry(db: Db, input: {
  companyId: string; issueId: string; agentId: string; runId: string; forUserId: string; basis: "switch" | "grant";
  idempotencyKey: string; observedRunId: string;
}): Promise<{ replay: false } | { replay: true; observedRunId: string | null }> {
  const publications: ActivityPublication[] = [];
  const result = await db.transaction(async (tx): Promise<{ replay: false } | { replay: true; observedRunId: string | null }> => {
    await tx.execute(sql`select pg_advisory_xact_lock(hashtext(${`agent-task-retry:${input.issueId}`}))`);
    const [savedReceipt] = await tx.select({ id: agentWakeupRequests.id,
      observedRunId: sql<string | null>`${agentWakeupRequests.payload}#>>'{taskRetry,sourceRunId}'` }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, input.companyId),
      eq(agentWakeupRequests.idempotencyKey, `task-retry:${input.idempotencyKey}`),
      eq(agentWakeupRequests.requestedByActorId, input.forUserId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`,
      sql`${agentWakeupRequests.payload}#>>'{taskRetry,pressedBy,agentId}' = ${input.agentId}`)).limit(1);
    if (savedReceipt) return { replay: true, observedRunId: savedReceipt.observedRunId };
    const [recentReplay] = await tx.select({ id: activityLog.id,
      observedRunId: sql<string | null>`${activityLog.details}->>'observedRunId'` }).from(activityLog).where(and(
      eq(activityLog.companyId, input.companyId), eq(activityLog.entityType, "issue"),
      eq(activityLog.entityId, input.issueId), eq(activityLog.action, AGENT_TASK_RETRY_ACTION),
      eq(activityLog.actorId, input.agentId), gt(activityLog.createdAt, sql`now() - interval '1 day'`),
      sql`${activityLog.details}->>'idempotencyKey' = ${input.idempotencyKey}`,
      // The same person, recorded by this build: a row from before it (naming only its grantor) identifies no presser.
      sql`${activityLog.details}->>'forUserId' = ${input.forUserId}`)).limit(1);
    if (recentReplay) return { replay: true, observedRunId: recentReplay.observedRunId };
    const [{ value: recent }] = await tx.select({ value: count() }).from(activityLog).where(and(
      eq(activityLog.companyId, input.companyId), eq(activityLog.entityType, "issue"),
      eq(activityLog.entityId, input.issueId), eq(activityLog.action, AGENT_TASK_RETRY_ACTION),
      eq(activityLog.actorId, input.agentId), gt(activityLog.createdAt, sql`now() - interval '1 day'`)));
    if (recent >= AGENT_TASK_RETRY_DAILY_CAP)
      throw new HttpError(429, `An agent can request at most ${AGENT_TASK_RETRY_DAILY_CAP} Retries on a task per day`,
        { code: "agent_task_retry_cap_reached" });
    await logActivity(tx as unknown as Db, { companyId: input.companyId, actorType: "agent", actorId: input.agentId,
      agentId: input.agentId, runId: input.runId, action: AGENT_TASK_RETRY_ACTION, entityType: "issue",
      entityId: input.issueId, details: { forUserId: input.forUserId, basis: input.basis,
        ...(input.basis === "grant" ? { grantedByUserId: input.forUserId } : {}), idempotencyKey: input.idempotencyKey,
        observedRunId: input.observedRunId } },
      publications);
    return { replay: false };
  });
  for (const publication of publications) publishActivity(publication);
  return result;
}

/**
 * The recorded outcome of an agent's earlier press with this key, for this person, on this task: the outcome row the
 * route wrote after the Retry service answered. Null when none was recorded (the process stopped between the rows).
 */
export async function recordedAgentTaskRetryOutcome(db: Db, input: {
  companyId: string; issueId: string; agentId: string; forUserId: string; idempotencyKey: string;
}) {
  const [row] = await db.select({ details: activityLog.details }).from(activityLog).where(and(
    eq(activityLog.companyId, input.companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, input.issueId),
    eq(activityLog.action, "issue.retry_press_outcome"), eq(activityLog.actorId, input.agentId),
    sql`${activityLog.details}->>'idempotencyKey' = ${input.idempotencyKey}`,
    sql`${activityLog.details}->>'onBehalfOfUserId' = ${input.forUserId}`))
    .orderBy(activityLog.createdAt).limit(1);
  const details = (row?.details ?? null) as Record<string, unknown> | null;
  return details && typeof details.outcome === "string"
    ? { outcome: details.outcome, requestId: typeof details.requestId === "string" ? details.requestId : null,
      code: typeof details.code === "string" ? details.code : null }
    : null;
}
