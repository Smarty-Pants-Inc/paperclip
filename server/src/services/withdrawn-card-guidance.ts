import { and, eq, sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { agentWakeupRequests, decisions, heartbeatRuns, issues as issueRows } from "@paperclipai/db";
import type { IssueReviewAttentionPathKind } from "@paperclipai/shared";
import { isConversation } from "../lib/conversation-wake-policy.js";
import { logger } from "../middleware/logger.js";
import { issueService } from "./issues.js";

/**
 * Whether this is the task's own running native run. Its status PATCH is refused
 * with 409 (`assertNativeRunKeepsOwnExecutionLock` in routes/issues.ts), because
 * it reports the task's status with paperclip_finish.
 */
async function isTasksOwnNativeRun(
  db: Db,
  issue: { companyId: string; assigneeAgentId: string | null; checkoutRunId: string | null; executionRunId: string | null },
  actor: { agentId?: string | null; runId?: string | null },
): Promise<boolean> {
  const { agentId, runId } = actor;
  if (!agentId || !runId || agentId !== issue.assigneeAgentId) return false;
  if (runId !== issue.executionRunId && runId !== issue.checkoutRunId) return false;
  const [run] = await db
    .select({ id: heartbeatRuns.id })
    .from(heartbeatRuns)
    .where(and(
      eq(heartbeatRuns.id, runId),
      eq(heartbeatRuns.companyId, issue.companyId),
      eq(heartbeatRuns.agentId, agentId),
      eq(heartbeatRuns.runtimeMode, "native"),
      eq(heartbeatRuns.status, "running"),
    ));
  return Boolean(run);
}

/**
 * Review paths on which somebody still has to act, so staying in review is
 * right regardless of who withdrew the card. Runs, wakes and monitors depend
 * on whether this is the task's own run (see below).
 */
const ANSWERABLE_REVIEW_PATHS: ReadonlySet<IssueReviewAttentionPathKind> = new Set([
  "human_reviewer",
  "execution_participant",
  "interaction",
  "approval",
  "external_response",
  "recovery",
]);

/** The withdrawal is saved: its answer must not wait long for this check. */
const READ_TIMEOUT_MS = 2_000;

/** Reads in one snapshot, so that a card and a decision cannot trade places between two reads. */
function readSnapshot<T>(db: Db, read: (tx: Db) => Promise<T>): Promise<T> {
  return db.transaction(async (tx) => {
    await tx.execute(sql`select set_config('statement_timeout', ${String(READ_TIMEOUT_MS)}, true)`);
    return await read(tx as unknown as Db);
  }, { isolationLevel: "repeatable read", accessMode: "read only" });
}

type ReviewedIssue = {
  id: string; companyId: string; statusVersion: number; checkoutRunId: string | null; executionRunId: string | null;
};

/**
 * Whether the task is still in the review that the snapshot shows, held by the
 * same run. The withdrawal can wake a run that takes the task out of review
 * meanwhile. The version also tells a review that ended and began again in
 * between, and a new assignee.
 */
async function isStillInSameReview(db: Db, issue: ReviewedIssue): Promise<boolean> {
  const [current] = await readSnapshot(db, (tx) => tx
    .select({
      status: issueRows.status, statusVersion: issueRows.statusVersion,
      checkoutRunId: issueRows.checkoutRunId, executionRunId: issueRows.executionRunId,
    })
    .from(issueRows)
    .where(and(eq(issueRows.id, issue.id), eq(issueRows.companyId, issue.companyId))));
  return current?.status === "in_review" && current.statusVersion === issue.statusVersion &&
    current.checkoutRunId === issue.checkoutRunId && current.executionRunId === issue.executionRunId;
}

/**
 * What an agent that just withdrew a card has to do next, or null when nothing
 * is left to do. It says so only when the task is still in review and nothing
 * else is open there to answer. It changes no status, and it never fails the
 * withdrawal, which is already saved.
 */
export async function withdrawnCardGuidance(
  db: Db,
  issueId: string,
  actor: { agentId?: string | null; runId?: string | null },
): Promise<string | null> {
  const { agentId, runId } = actor;
  if (!agentId) return null;
  try {
    const found = await readSnapshot(db, (tx) => guidanceInSnapshot(tx, issueId, { agentId, runId }));
    return found && await isStillInSameReview(db, found.issue) ? found.guidance : null;
  } catch (err) {
    logger.warn({ err, issueId }, "failed to check the task's review after a card withdrawal");
    return null;
  }
}

async function guidanceInSnapshot(
  db: Db,
  issueId: string,
  actor: { agentId: string; runId?: string | null },
): Promise<{ issue: ReviewedIssue; guidance: string } | null> {
  const issues = issueService(db);
  const issue = await issues.getById(issueId);
  if (!issue || issue.status !== "in_review" || isConversation(issue)) return null;
  const attention = (await issues.listReviewAttention(issue.companyId, [issue])).get(issue.id);
  if (!attention || attention.state === "none") return null;
  if (attention.paths.some((path) => ANSWERABLE_REVIEW_PATHS.has(path.kind))) return null;
  const [openDecision] = await db
    .select({ id: decisions.id })
    .from(decisions)
    .where(and(
      eq(decisions.companyId, issue.companyId),
      eq(decisions.originIssueId, issue.id),
      eq(decisions.status, "open"),
    ))
    .limit(1);
  if (openDecision) return null;

  const problem =
    "The card is withdrawn, but its task is still in review with nothing open to answer. " +
    "Without a next step it becomes a stuck Inbox card.";
  if (await isTasksOwnNativeRun(db, issue, actor)) {
    // The run may still finish and wait: a check that is already set is its next step.
    if (attention.paths.some((path) => path.kind === "monitor")) return null;
    return { issue, guidance: `${problem} This is the task's own run, so a status PATCH gets 409: do what is left and finish with ` +
      'paperclip_finish as "done". If the task still has to wait, call set_task_monitor, then finish as "yielded" ' +
      'with continuation "monitor". ' +
      "If the question moved to a card on another task, call set_dependencies with that task's id and every id " +
      "the task already waits for (it replaces the list), then paperclip_block." };
  }
  // Another run may already be answering, or a wake (even from this withdrawal)
  // may be waiting for its turn. Marking the task done could cancel that wake.
  if (attention.paths.some((path) =>
    path.kind === "active_run" && (!actor.runId || path.ref !== actor.runId)
  )) return null;

  // A running agent's own claimed wake still appears as queued_wake.
  // Its ref is the wake id, not the run id. No second wake can be exempt.
  const wakes = attention.paths.filter((path) => path.kind === "queued_wake");
  if (wakes.length > 0) {
    const wakeId = wakes[0]?.ref;
    if (wakes.length !== 1 || !wakeId || !actor.runId) return null;
    const [ownWake] = await db
      .select({ id: agentWakeupRequests.id })
      .from(agentWakeupRequests)
      .where(and(
        eq(agentWakeupRequests.id, wakeId),
        eq(agentWakeupRequests.companyId, issue.companyId),
        eq(agentWakeupRequests.agentId, actor.agentId),
        eq(agentWakeupRequests.runId, actor.runId),
        eq(agentWakeupRequests.status, "claimed"),
      ));
    if (!ownWake) return null;
  }

  const later = actor.agentId === issue.assigneeAgentId
    ? ` or set_task_monitor with taskId "${issue.id}" (later). A monitor without the status change keeps it in review.`
    : ".";
  return { issue, guidance: `${problem} Set its status now, in the same script: PATCH /api/issues/${issue.id} with status "done" if the task is finished, ` +
    `or use two calls: first PATCH with status "in_progress", then post a comment with resume: true (runs now)${later} ` +
    'If the question moved to a card on another task, use status "blocked" with that task\'s id and every id ' +
    'the task already waits for in blockedByIssueIds (it replaces the list): ' +
    '"done" would start the tasks that wait for this one.' };
}
