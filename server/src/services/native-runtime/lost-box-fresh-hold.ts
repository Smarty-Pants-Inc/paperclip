import { and, eq, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRuns, type Db } from "@paperclipai/db";
import { lostBoxSettleIncomplete } from "./lost-box-owner.js";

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
  const owners = await db.selectDistinct({ runId: heartbeatRuns.id }).from(environmentLeases)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, environmentLeases.companyId), eq(heartbeatRuns.id, environmentLeases.heartbeatRunId)))
    .where(and(eq(environmentLeases.companyId, input.companyId), eq(heartbeatRuns.nativeIssueId, input.issueId),
      sql`jsonb_exists(coalesce(${environmentLeases.metadata}, '{}'::jsonb), 'lostBoxCustody')`));
  for (const owner of owners) {
    if (await lostBoxSettleIncomplete(db, { companyId: input.companyId, ownerRunId: owner.runId })) return { ownerRunId: owner.runId };
  }
  return null;
}
