import { and, eq, gt, isNotNull, or, sql } from "drizzle-orm";
import { issueComments, type Db, type heartbeatRuns } from "@paperclipai/db";
import { parseObject } from "../../adapters/utils.js";
import { waiterDidNoWork } from "./native-controller-recovery.js";

type Run = typeof heartbeatRuns.$inferSelect;

/** The mark on a waiting run's context: its opening no longer fits, and is prepared again before anything is sent. */
export const PREPARE_OPENING_AGAIN = "prepareOpeningAgain";
/** Servers' clocks differ. An opening prepared once more than needed does no harm. */
const CLOCK_MARGIN_MS = 60_000;

/**
 * A run that waits for a session another server holds prepared its opening before the wait, and has sent nothing of it. By the
 * time it is let in, a person can have taken a message back or changed it. Read under the claim's locks: what to add to the
 * run's context then, or null when the opening still fits.
 */
export async function openingToPrepareAgain(tx: Db, run: Run, issueId: string): Promise<Record<string, unknown> | null> {
  const [changed] = await tx.select({ id: issueComments.id }).from(issueComments).where(and(
    eq(issueComments.companyId, run.companyId), eq(issueComments.issueId, issueId),
    gt(issueComments.updatedAt, new Date((run.startedAt ?? run.createdAt).getTime() - CLOCK_MARGIN_MS)),
    or(isNotNull(issueComments.deletedAt), sql`${issueComments.updatedAt} > ${issueComments.createdAt}`))).limit(1);
  if (!changed || run.processStartedAt || run.sessionIdAfter || !await waiterDidNoWork(tx, run)) return null;
  return { [PREPARE_OPENING_AGAIN]: true };
}

/** The run as it was before its opening was chosen. Its folder, its box and its conversation stay. */
export function withoutOpening<T extends Pick<Run, "runnerProfileJson" | "completionContractId" | "completionContractSha256">>(run: T): T {
  const { nativeExecutionInput: _opening, sessionCheckpoint: _checkpoint, ...profile } = parseObject(run.runnerProfileJson);
  return { ...run, completionContractId: null, completionContractSha256: null, runnerProfileJson: profile };
}
