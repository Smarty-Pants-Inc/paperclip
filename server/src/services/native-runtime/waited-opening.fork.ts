import { and, eq, gt, isNotNull, or, sql } from "drizzle-orm";
import { issueComments, type Db, type heartbeatRuns } from "@paperclipai/db";
import { parseObject } from "../../adapters/utils.js";
import { allowsDependencyBlockedWake } from "../../modules/run-dispatch/index.js";
import { listUnresolvedBlockerSummaries } from "../heartbeat/queue.js";
import { ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS } from "../issue-tree-control.js";
import { issueService } from "../issues.js";
import { isVerifiedDependencyInteractionResponse } from "../queued-interaction-response.js";
import { nativeSha256 } from "./canonical.js";
import { waiterDidNoWork } from "./native-controller-recovery.js";

type Run = typeof heartbeatRuns.$inferSelect;

/** The mark on a waiting run's context: its opening no longer fits, and is prepared again before anything is sent. */
export const PREPARE_OPENING_AGAIN = "prepareOpeningAgain";
/** The changed messages that the opening was last prepared again for, so a wait of many looks does that once for each change. */
const OPENING_KNOWS = "openingKnowsChanges";
/** Servers' clocks differ. An opening prepared once more than needed does no harm. */
const CLOCK_MARGIN_MS = 60_000;

/**
 * A run that waits for a session another server holds prepared its opening before the wait, and has sent nothing of it. By the
 * time it is let in, a person can have taken a message back or changed it, or another task can have come up that this one waits
 * for. Read under the claim's locks: what to add to the run's context then, or null when the opening still fits.
 */
export async function openingToPrepareAgain(tx: Db, run: Run, issueId: string): Promise<Record<string, unknown> | null> {
  const { companyId, agentId } = run, context = run.contextSnapshot ?? {};
  const comments = await tx.select({ id: issueComments.id, at: issueComments.updatedAt }).from(issueComments).where(and(
    eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId),
    gt(issueComments.updatedAt, new Date((run.startedAt ?? run.createdAt).getTime() - CLOCK_MARGIN_MS)),
    or(isNotNull(issueComments.deletedAt), sql`${issueComments.updatedAt} > ${issueComments.createdAt}`))).orderBy(issueComments.id);
  const changes = comments.length ? nativeSha256(comments.map(comment => [comment.id, comment.at.toISOString()])) : null;
  const changed = changes !== null && changes !== context[OPENING_KNOWS];
  const blockers = await issueService(tx).getDependencyReadiness(issueId, tx), told = context.unresolvedBlockerIssueIds;
  const ids = blockers.unresolvedBlockerIssueIds;
  const alreadyTold = context.dependencyBlockedInteraction === true && Array.isArray(told) && ids.every(id => told.includes(id));
  // The queue's own rule for a comment or an answer on such a task: it is told what is open, and to answer only.
  const answersOnly = !blockers.isDependencyReady && !alreadyTold && allowsDependencyBlockedWake(context, ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS,
    false, await isVerifiedDependencyInteractionResponse(tx, { companyId, issueId, agentId, context }));
  if (!changed && !answersOnly || run.processStartedAt || run.sessionIdAfter || !await waiterDidNoWork(tx, run)) return null;
  return { [PREPARE_OPENING_AGAIN]: true, [OPENING_KNOWS]: changes, ...(answersOnly ? { dependencyBlockedInteraction: true, unresolvedBlockerIssueIds: ids,
    unresolvedBlockerCount: blockers.unresolvedBlockerCount,
    unresolvedBlockerSummaries: await listUnresolvedBlockerSummaries(tx, companyId, issueId, ids) } : {}) };
}

/** The run as it was before its opening was chosen. Its folder, its box and its conversation stay. */
export function withoutOpening<T extends Pick<Run, "runnerProfileJson" | "completionContractId" | "completionContractSha256">>(run: T): T {
  const { nativeExecutionInput: _opening, sessionCheckpoint: _checkpoint, ...profile } = parseObject(run.runnerProfileJson);
  return { ...run, completionContractId: null, completionContractSha256: null, runnerProfileJson: profile };
}
