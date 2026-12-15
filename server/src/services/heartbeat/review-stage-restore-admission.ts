import { and, eq } from "drizzle-orm";
import { agentWakeupRequests, databaseClientErrorCode, heartbeatRuns, issueRecoveryActions, issues, type Db } from "@paperclipai/db";
import { parseIssueExecutionState } from "../issue-execution-policy.js";

/** The wake Send for review queues for a stage whose low-trust reviewer needed a boundary. */
export const REVIEW_STAGE_RESTORE_KEY_PREFIX = "review-stage-restored:";

/**
 * Whether a wake is a Send for review's ask. A person's message that later
 * joins it is only a part of it: discarding or steering that message never
 * ends the ask or its run.
 */
export function isReviewStageRestoreWake(wake: { idempotencyKey: string | null }) {
  return wake.idempotencyKey?.startsWith(REVIEW_STAGE_RESTORE_KEY_PREFIX) === true;
}

type Tx = Pick<Db, "select">;
type Run = typeof heartbeatRuns.$inferSelect;

/** The stage attempt and refusal a Send for review answered, as it carries them in its wake. */
type Binding = { stageId: unknown; stageAttemptId: unknown; refusedRunId: unknown };

function bindingOf(source: Record<string, unknown> | null | undefined): Binding {
  const stage = (source?.executionStage ?? {}) as { stageId?: unknown };
  return { stageId: stage.stageId ?? null, stageAttemptId: source?.stageAttemptId ?? null, refusedRunId: source?.refusedRunId ?? null };
}

/** Asks for the same stage attempt. Any such live ask answers a later Send:
 * the reviewer is asked for this attempt either way, and asking again would
 * double it. The refusal is checked where a new ask is made, and at resolve. */
function sameStageAttempt(a: Binding, b: Binding) {
  return a.stageId !== null && a.stageId === b.stageId && a.stageAttemptId === b.stageAttemptId;
}

/** A wake of this key that answers this Send: its run while queued or running, or the wake while it waits behind the reviewer's turn. */
function answersSend(wake: { status: string; payload: Record<string, unknown> | null; run: Run | null }, actionId: string, binding: Binding) {
  if (wake.run) {
    return ["queued", "running"].includes(wake.run.status) && wake.run.contextSnapshot?.recoveryActionId === actionId
      && sameStageAttempt(bindingOf(wake.run.contextSnapshot), binding);
  }
  return wake.status === "deferred_issue_execution" && !wake.payload?.executionWait && sameStageAttempt(bindingOf(wake.payload), binding);
}

function keyedWakes(tx: Tx, input: { companyId: string; idempotencyKey: string; agentId?: string }) {
  return tx.select({ status: agentWakeupRequests.status, payload: agentWakeupRequests.payload, requestedAt: agentWakeupRequests.requestedAt,
    run: heartbeatRuns })
    .from(agentWakeupRequests)
    .leftJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, agentWakeupRequests.companyId), eq(heartbeatRuns.id, agentWakeupRequests.runId)))
    .where(and(eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.idempotencyKey, input.idempotencyKey),
      input.agentId ? eq(agentWakeupRequests.agentId, input.agentId) : undefined));
}

/**
 * Admission of a Send for review wake, under the issue lock that serializes
 * every admission for the task. A live wake for the same action and stage
 * attempt answers a repeat: its run while that run is queued or running, or
 * the wake while it waits behind the reviewer's current turn. A wake whose run
 * already ended answers nothing. Otherwise the action must still be open, and
 * its stage attempt, reviewer and refused run must still be the ones the
 * person answered; anything else is skipped and the route keeps or replays
 * the action. Null lets ordinary admission queue the wake.
 */
export async function admitReviewStageRestore(tx: Tx, input: {
  issue: Pick<typeof issues.$inferSelect, "id" | "companyId" | "status">;
  agentId: string;
  idempotencyKey: string;
  payload: Record<string, unknown> | null | undefined;
}): Promise<{ kind: "replayed"; run: Run } | { kind: "deferred" } | { kind: "skipped" } | null> {
  const { issue, agentId, idempotencyKey } = input;
  const actionId = idempotencyKey.slice(REVIEW_STAGE_RESTORE_KEY_PREFIX.length);
  const payload = input.payload ?? {};
  const binding = bindingOf(payload);
  if (payload.recoveryActionId !== actionId || payload.issueId !== issue.id) return { kind: "skipped" };

  for (const wake of await keyedWakes(tx, { companyId: issue.companyId, idempotencyKey, agentId })) {
    if (!answersSend(wake, actionId, binding)) continue;
    return wake.run ? { kind: "replayed", run: wake.run } : { kind: "deferred" };
  }

  const [action] = await tx.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, issue.companyId),
    eq(issueRecoveryActions.sourceIssueId, issue.id), eq(issueRecoveryActions.id, actionId)));
  // The caller holds the task's row lock, so this read is the state it admits against.
  const [row] = await tx.select({ executionState: issues.executionState }).from(issues)
    .where(and(eq(issues.companyId, issue.companyId), eq(issues.id, issue.id)));
  return action && reviewStageRestoreIsCurrent({ action, status: issue.status, executionState: row?.executionState, agentId, binding })
    ? null : { kind: "skipped" };
}

/**
 * Whether the action is still open for the stage attempt, reviewer and refusal
 * a Send for review answered. Admission checks it before asking the reviewer,
 * and the route again, under the same locks, before resolving the action.
 */
export function reviewStageRestoreIsCurrent(input: {
  action: Pick<typeof issueRecoveryActions.$inferSelect, "status" | "cause" | "previousOwnerAgentId" | "evidence" | "fingerprint">;
  status: string;
  executionState: unknown;
  agentId: string;
  binding: Binding;
}) {
  const { action, binding, agentId } = input;
  const state = parseIssueExecutionState(input.executionState);
  return action.status === "active" && action.cause === "execution_review_participant_recovery"
    && action.previousOwnerAgentId === agentId && action.evidence.latestRunId === binding.refusedRunId
    && input.status === "in_review" && state?.status === "pending" && !!state.currentStageId
    && state.currentStageId === binding.stageId && (state.currentStageAttemptId ?? null) === binding.stageAttemptId
    && action.fingerprint.endsWith(`:missing_low_trust_boundary:${state.currentStageId}`)
    && state.currentParticipant?.type === "agent" && state.currentParticipant.agentId === agentId;
}

/**
 * Whether the wake this Send asked for was admitted: one that still answers it
 * (see admission), or one of the same key and stage attempt made since the
 * Send asked, whatever became of it since (promoted, run, or refused again).
 * A skipped or cancelled wake, or one held by an execution blocker, was not.
 */
export async function hasAdmittedReviewStageRestore(db: Tx, input: {
  companyId: string; idempotencyKey: string; since: Date; payload: Record<string, unknown>;
}) {
  const actionId = input.idempotencyKey.slice(REVIEW_STAGE_RESTORE_KEY_PREFIX.length);
  const binding = bindingOf(input.payload);
  return (await keyedWakes(db, input)).some((wake) => answersSend(wake, actionId, binding)
    || (wake.requestedAt >= input.since && !["skipped", "cancelled"].includes(wake.status) && !wake.payload?.executionWait
      && sameStageAttempt(bindingOf(wake.payload), binding)));
}

/**
 * A loggable summary of why a Send for review wake could not be queued. A
 * failed insert's error text and driver cause can carry the wake's payload,
 * which holds the stage's review request, so only the error's class and its
 * SQLSTATE leave this function.
 */
export function reviewStageRestoreErrorCategory(error: unknown): { errorName: string; sqlState?: string } {
  const errorName = error instanceof Error ? error.name : typeof error;
  for (let cause = error, depth = 0; cause instanceof Error && depth < 4; cause = cause.cause, depth++) {
    const code = databaseClientErrorCode(cause);
    if (code && /^[0-9A-Z]{5}$/.test(code)) return { errorName, sqlState: code };
  }
  return { errorName };
}
