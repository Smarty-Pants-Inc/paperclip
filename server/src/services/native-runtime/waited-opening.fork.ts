import { and, eq, gt, isNotNull, or, sql } from "drizzle-orm";
import { agentWakeupRequests, issueComments, type Db, type heartbeatRuns } from "@paperclipai/db";
import { parseObject } from "../../adapters/utils.js";
import { queuedCommentIdsFromWakePayload } from "../../lib/queued-comment-context.js";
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
/** The mark names its run. A later run can start with a copy of this context, and prepares nothing again because of it. */
export const preparesOpeningAgain = (runId: string, context: Record<string, unknown>) => context[PREPARE_OPENING_AGAIN] === runId;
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
  const changed = changes !== null && changes !== context[OPENING_KNOWS] || await openingHoldsRemovedMessage(tx, run, issueId);
  const blockers = await issueService(tx).getDependencyReadiness(issueId, tx), told = context.unresolvedBlockerIssueIds;
  const ids = blockers.unresolvedBlockerIssueIds;
  const alreadyTold = context.dependencyBlockedInteraction === true && Array.isArray(told) && ids.every(id => told.includes(id));
  // The queue's own rule for a comment or an answer on such a task: it is told what is open, and to answer only.
  const answersOnly = !blockers.isDependencyReady && !alreadyTold && allowsDependencyBlockedWake(context, ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS,
    false, await isVerifiedDependencyInteractionResponse(tx, { companyId, issueId, agentId, context }));
  if (!changed && !answersOnly || run.processStartedAt || run.sessionIdAfter || !await waiterDidNoWork(tx, run)) return null;
  return { [PREPARE_OPENING_AGAIN]: run.id, [OPENING_KNOWS]: changes, ...(answersOnly ? { dependencyBlockedInteraction: true, unresolvedBlockerIssueIds: ids,
    unresolvedBlockerCount: blockers.unresolvedBlockerCount,
    unresolvedBlockerSummaries: await listUnresolvedBlockerSummaries(tx, companyId, issueId, ids) } : {}) };
}

/** The messages of the task that the run's opening holds, or null for a run without a list of them. */
function openingMessageIds(context: Record<string, unknown>): string[] | null {
  const { messages } = parseObject(context.executionContinuation);
  return Array.isArray(messages) ? messages.map(message => String(parseObject(message).id)) : null;
}

/** A message that its author cancels in the queue leaves no row that says so. An opening prepared again no longer holds it. */
async function openingHoldsRemovedMessage(tx: Db, run: Run, issueId: string): Promise<boolean> {
  const held = openingMessageIds(run.contextSnapshot ?? {});
  if (!held?.length) return false;
  const rows = await tx.select({ id: issueComments.id }).from(issueComments).where(and(
    eq(issueComments.companyId, run.companyId), eq(issueComments.issueId, issueId)));
  const there = new Set(rows.map(row => row.id));
  return held.some(id => !there.has(id));
}

/**
 * The messages that an opening prepared again leaves out, because they reach the agent another way: one that came after the
 * first opening, and one that still waits in the task's queue. This run takes those in right before it sends
 * (first-turn-queued-input.ts), or a later run brings them. In the opening as well, the agent would get them twice.
 */
export async function arrivesAnotherWay(db: Db, task: { companyId: string; issueId: string; agentId: string }, context: Record<string, unknown>) {
  const first = openingMessageIds(context), held = first && new Set(first);
  const waiting = await db.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, task.companyId), eq(agentWakeupRequests.agentId, task.agentId),
    eq(agentWakeupRequests.status, "deferred_issue_execution"), sql`${agentWakeupRequests.payload}->>'issueId' = ${task.issueId}`,
    // A message parked for Retry starts nothing by itself. It stays in the history, as in every opening.
    sql`coalesce(${agentWakeupRequests.payload}->'preDispatchInputOnly', 'false'::jsonb) <> 'true'::jsonb`));
  const queued = new Set(waiting.flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload)));
  return (commentId: string) => queued.has(commentId) || (held !== null && !held.has(commentId));
}

/** The run as it was before its opening was chosen. Its folder, its box and its conversation stay. */
export function withoutOpening<T extends Pick<Run, "runnerProfileJson" | "completionContractId" | "completionContractSha256">>(run: T): T {
  const { nativeExecutionInput: _opening, sessionCheckpoint: _checkpoint, ...profile } = parseObject(run.runnerProfileJson);
  return { ...run, completionContractId: null, completionContractSha256: null, runnerProfileJson: profile };
}
