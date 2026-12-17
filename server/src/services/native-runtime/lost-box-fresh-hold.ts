import { and, eq, sql } from "drizzle-orm";
import { activityLog, environmentLeases, heartbeatRuns, type Db } from "@paperclipai/db";
import { logger } from "../../middleware/logger.js";
import { AGENT_TASK_RETRY_ACTION } from "../agent-task-retry.js";
import { abandonLostBoxSettle, lostBoxSettleIncomplete } from "./lost-box-owner.js";

/** The failure code of a run held because the task's lost-box settle is incomplete (the executor's own keep-path refusal uses the same words). */
export const LOST_BOX_SETTLE_INCOMPLETE = "lost_box_settle_incomplete" as const;

/** What the person reads on the failed run: classified, in the product's words. */
export const LOST_BOX_SETTLE_INCOMPLETE_MESSAGE = "Paperclip did not start this run. An earlier recovery of this task's lost agent machine started and did "
  + "not finish, so a new session could act on a half-recovered machine. Your message is saved; the earlier recovery must be settled first.";

/**
 * Ours. The owner run of this task whose lost-box settle was dispatched and never saved (`lostBoxSettleIncomplete`, lost-box-owner.ts), or null. The settle's
 * record lives on the OWNER's lease (the run whose box was lost); the run that settles it, and every later run of the chain, may be several links away, so the
 * task's own runs are searched, not one run's parent.
 */
export async function lostBoxSettleHeldOnTask(db: Db, input: { companyId: string; issueId: string }): Promise<{ ownerRunId: string } | null> {
  return (await lostBoxSettlesHeldOnTask(db, input))[0] ?? null;
}

/** Every owner run of this task whose lost-box settle was dispatched and never saved. */
async function lostBoxSettlesHeldOnTask(db: Db, input: { companyId: string; issueId: string }): Promise<{ ownerRunId: string }[]> {
  const owners = await db.selectDistinct({ runId: heartbeatRuns.id }).from(environmentLeases)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, environmentLeases.companyId), eq(heartbeatRuns.id, environmentLeases.heartbeatRunId)))
    .where(and(eq(environmentLeases.companyId, input.companyId), eq(heartbeatRuns.nativeIssueId, input.issueId),
      sql`jsonb_exists(coalesce(${environmentLeases.metadata}, '{}'::jsonb), 'lostBoxCustody')`));
  const held: { ownerRunId: string }[] = [];
  for (const owner of owners) {
    if (await lostBoxSettleIncomplete(db, { companyId: input.companyId, ownerRunId: owner.runId })) held.push({ ownerRunId: owner.runId });
  }
  return held;
}

/**
 * The one way out of the hold: a person's own Retry of the run it held (the failure the chat shows with "Your message is saved" and Retry) releases
 * it, once, as that person (lost-box-owner.ts abandonLostBoxSettle records who and when; the kept original stays). The Retry then goes on as any
 * Retry does. A Retry that Paperclip requests itself (`initiatedBy`), a chat-run Retry action, and an agent's Retry made with a person's grant (the
 * route records it as the agent's, under the same key) never release it. Returns the owner runs released.
 */
export async function releaseLostBoxHoldByPersonRetry(db: Db, input: {
  companyId: string; issueId: string; actorId: string; sourceRunId: string; retryIdempotencyKey: string | null;
}): Promise<string[]> {
  const key = input.retryIdempotencyKey?.startsWith("task-retry:") ? input.retryIdempotencyKey.slice("task-retry:".length) : null;
  if (!key) return [];
  const [source] = await db.select({ errorCode: heartbeatRuns.errorCode }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId),
    eq(heartbeatRuns.id, input.sourceRunId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${input.issueId}`));
  if (source?.errorCode !== LOST_BOX_SETTLE_INCOMPLETE) return [];
  const [byAgent] = await db.select({ id: activityLog.id }).from(activityLog).where(and(eq(activityLog.companyId, input.companyId),
    eq(activityLog.entityType, "issue"), eq(activityLog.entityId, input.issueId), eq(activityLog.action, AGENT_TASK_RETRY_ACTION),
    sql`${activityLog.details}->>'idempotencyKey' = ${key}`)).limit(1);
  if (byAgent) return [];
  const released: string[] = [];
  for (const held of await lostBoxSettlesHeldOnTask(db, { companyId: input.companyId, issueId: input.issueId })) {
    if (await abandonLostBoxSettle(db, { companyId: input.companyId, ownerRunId: held.ownerRunId, releasedBy: input.actorId })) released.push(held.ownerRunId);
  }
  if (released.length) logger.info({ issueId: input.issueId, ownerRunIds: released, releasedBy: input.actorId, sourceRunId: input.sourceRunId },
    "lost-box settle hold released by the person's Retry");
  return released;
}
