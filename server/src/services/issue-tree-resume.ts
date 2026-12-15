import { createHash } from "node:crypto";
import { and, asc, eq, gt, gte, inArray, isNull, ne, or, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, issueComments, issueTreeHoldMembers, issueTreeHolds, issues, type Db } from "@paperclipai/db";
import { isUniqueViolation } from "../db-errors.js";
import { logActivity } from "./activity-log.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { getExecutionBlocker } from "./execution-blocker.js";
import { queuedCommentIdsFromWakePayload, withQueuedCommentIdsInRunContext, withQueuedCommentIdsInWakePayload } from "../lib/queued-comment-context.js";
import { deliveredQueuedCommentIds } from "./queued-comment-delivery.js";
import { ISSUE_TREE_RESUME_EXECUTABLE_STATUSES, issueTreeControlService } from "./issue-tree-control.js";

type ResumeActor = {
  actorType: "user" | "agent" | "system";
  actorId: string;
  agentId?: string | null;
  runId?: string | null;
  agentApiKeyId?: string | null;
};

type Wakeup = (agentId: string, opts: {
  source: "assignment";
  triggerDetail: "system";
  reason: string;
  payload: Record<string, unknown>;
  requestedByActorType: ResumeActor["actorType"];
  requestedByActorId: string;
  idempotencyKey: string;
  contextSnapshot: Record<string, unknown>;
}) => Promise<unknown>;

/** A claim older than this with no saved wake belongs to an interrupted dispatcher. */
export const PAUSE_RESUME_CLAIM_STALE_MS = 60_000;

/** Queue admission accepts one saved wake per interrupted run under this key. */
export const PAUSE_RESUME_WAKE_INDEX = "agent_wakeup_requests_tree_hold_resume_uq";

const SWEEP_PAGE_SIZE = 25;

export function pauseResumeWakeKey(runId: string) {
  return `tree-hold-resume:${runId}`;
}

const SYSTEM_ACTOR: ResumeActor = { actorType: "system", actorId: "system" };

function activity(db: Db, companyId: string, actor: ResumeActor, action: string, issueId: string,
  details: Record<string, unknown>) {
  return logActivity(db, {
    companyId, actorType: actor.actorType, actorId: actor.actorId, agentId: actor.agentId ?? null,
    runId: actor.runId ?? null, agentApiKeyId: actor.agentApiKeyId ?? null, action,
    entityType: "issue", entityId: issueId, details,
  });
}

/** A run the pause cancelled, or one whose live turn the pause stopped (it ends through its result). */
function resumableRunStatus() {
  return or(eq(heartbeatRuns.status, "cancelled"), sql`${heartbeatRuns.resultJson} ? 'treeHoldTurnStop'`);
}

/** Compare-and-set the run's resume record. Only the writer that wins dispatches. */
async function setResumeState(db: Db, input: {
  companyId: string; runId: string; next: Record<string, unknown>; expectedClaimedAt?: string | null;
}) {
  const guard = input.expectedClaimedAt === undefined
    ? sql`not (coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) ? 'treeHoldResume')`
    : sql`${heartbeatRuns.resultJson}->'treeHoldResume'->>'claimedAt' is not distinct from ${input.expectedClaimedAt}`;
  return db.transaction(async tx => {
    // A pending claim arms the recovery sweep in the same commit, so a crash
    // before the wake is saved is retried. Intent is registered before the write.
    if (input.next.state === "pending") await notifyDeliveryWork(tx, DELIVERY_QUEUES.executionContinuation);
    const [row] = await tx.update(heartbeatRuns).set({
      resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({ treeHoldResume: input.next })}::jsonb`,
    }).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId),
      resumableRunStatus(), guard)).returning({ id: heartbeatRuns.id });
    return Boolean(row);
  });
}

/** A saved, admitted resume wake (queued, deferred, coalesced, or run) for the interrupted run. */
async function findPauseResumeReceipt(db: Db, companyId: string, agentId: string, runId: string) {
  const [receipt] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId),
    eq(agentWakeupRequests.idempotencyKey, pauseResumeWakeKey(runId)),
    ne(agentWakeupRequests.status, "skipped"))).limit(1);
  return Boolean(receipt);
}

async function dispatch(db: Db, input: {
  companyId: string; issueId: string; agentId: string; runId: string; holdId: string;
  claimedAt: string; rootIssueId: string | null; actor: ResumeActor; wakeup: Wakeup;
}) {
  // The messages a task Pause's turn stop held (person-stop-before-turn.ts) go with this restart, once.
  const [interrupted] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId)));
  const runHeldIds = Array.isArray(interrupted?.resultJson?.treeHoldReturned)
    ? (interrupted.resultJson.treeHoldReturned as unknown[]).filter((id): id is string => typeof id === "string") : [];
  // A person's messages a pause cancelled in a waiting wake go with the same restart.
  const carries = await pendingHoldCarries(db, input.companyId, input.issueId);
  const heldIds = [...new Set([...runHeldIds, ...carries.flatMap(carry => carry.commentIds)])];
  const delivered = heldIds.length ? await deliveredQueuedCommentIds(db, { companyId: input.companyId, issueId: input.issueId,
    agentId: input.agentId, commentIds: heldIds }) : new Set<string>();
  const carried = heldIds.filter(id => !delivered.has(id));
  const saved = await input.wakeup(input.agentId, {
    source: "assignment",
    triggerDetail: "system",
    reason: "issue_tree_resumed",
    payload: withQueuedCommentIdsInWakePayload({ issueId: input.issueId, rootIssueId: input.rootIssueId, holdId: input.holdId,
      interruptedRunId: input.runId }, carried, { preserveSource: true }),
    // A restart that carries a person's messages is the system's, so no person-wake admission applies to it.
    requestedByActorType: carried.length ? SYSTEM_ACTOR.actorType : input.actor.actorType,
    requestedByActorId: carried.length ? SYSTEM_ACTOR.actorId : input.actor.actorId,
    // The saved wake request is the durable receipt the recovery sweep checks.
    idempotencyKey: pauseResumeWakeKey(input.runId),
    contextSnapshot: withQueuedCommentIdsInRunContext({
      issueId: input.issueId,
      taskId: input.issueId,
      wakeReason: "issue_tree_resumed",
      source: "issue.tree_resume",
      rootIssueId: input.rootIssueId,
      holdId: input.holdId,
      interruptedRunId: input.runId,
    }, carried),
  }).then((run) => run ? "saved" as const : "not_admitted" as const, (error: unknown) => {
    // Another dispatcher already saved this run's resume wake; it owns the work.
    if (isUniqueViolation(error, PAUSE_RESUME_WAKE_INDEX)) return "duplicate" as const;
    throw error;
  });
  if (saved === "duplicate") return;
  // Admission can skip the wake, for example when a new pause landed after the
  // eligibility check. A skipped request is no receipt, so the claim stays
  // pending and the sweep retries once the task is runnable again.
  if (saved === "not_admitted" && !await findPauseResumeReceipt(db, input.companyId, input.agentId, input.runId)) return;
  await settleHoldCarries(db, carries, "delivered");
  await setResumeState(db, { companyId: input.companyId, runId: input.runId, expectedClaimedAt: input.claimedAt,
    next: { holdId: input.holdId, state: "delivered", claimedAt: input.claimedAt, deliveredAt: new Date().toISOString() } });
}

/**
 * Re-dispatch, once, the work a subtree pause interrupted on each task that is
 * no longer paused. Both a hold release and the executor that settles a
 * cancelled preparation call this, so neither ordering loses the work. A task
 * that still needs execution reconciliation keeps its blocker and is skipped;
 * its obligation stays unclaimed for a later settlement or release. A claim
 * whose wake was never saved (for example after a restart) stays pending and
 * is finished by `deliverPendingPauseResumes`.
 */
export async function resumePauseInterruptedWork(
  db: Db,
  input: {
    companyId: string; issueIds: string[]; actor: ResumeActor; wakeup: Wakeup; rootIssueId?: string | null;
    /** Also revisit tasks whose work a gate refused for this hold, wherever they are now. */
    suppressedByHoldId?: string; excludeIssueIds?: string[];
  },
) {
  const treeControl = issueTreeControlService(db);
  const failures: Array<{ issueId: string; message: string }> = [];
  const suppressedIssueIds = input.suppressedByHoldId
    ? await listPauseSuppressedIssueIds(db, input.companyId, input.suppressedByHoldId) : [];
  const excluded = new Set(input.excludeIssueIds ?? []);
  for (const issueId of new Set([...input.issueIds, ...suppressedIssueIds])) {
    if (excluded.has(issueId)) continue;
    try {
      const target = await treeControl.findOwedPauseResume(input.companyId, issueId);
      if (!target) {
        await deliverHoldCarry(db, { companyId: input.companyId, issueId, actor: input.actor, wakeup: input.wakeup,
          rootIssueId: input.rootIssueId ?? null });
        continue;
      }
      if (target.unfinished) {
        // A turn-stopped run still finishing: claim it now. Its executor's end, or the
        // sweep once the run is terminal, sends the one restart (resumeTurnStoppedRun).
        await setResumeState(db, { companyId: input.companyId, runId: target.interruptedRunId,
          next: { holdId: target.holdId, state: "pending", claimedAt: new Date().toISOString() } });
        continue;
      }
      const blocker = await getExecutionBlocker(db, input.companyId, issueId);
      if (blocker) {
        await activity(db, input.companyId, input.actor, "issue.tree_resume_wake_skipped", issueId, {
          holdId: target.holdId, interruptedRunId: target.interruptedRunId, cause: blocker.cause,
        });
        continue;
      }
      const claimedAt = new Date().toISOString();
      if (!await setResumeState(db, { companyId: input.companyId, runId: target.interruptedRunId,
        next: { holdId: target.holdId, state: "pending", claimedAt } })) continue;
      await dispatch(db, { companyId: input.companyId, issueId, agentId: target.agentId, runId: target.interruptedRunId,
        holdId: target.holdId, claimedAt, rootIssueId: input.rootIssueId ?? null, actor: input.actor, wakeup: input.wakeup });
    } catch (error) {
      // A pending claim stays recoverable; the sweep retries it after it goes stale.
      const message = error instanceof Error ? error.message : String(error);
      failures.push({ issueId, message });
      await Promise.resolve(activity(db, input.companyId, input.actor, "issue.tree_resume_wake_failed", issueId,
        { error: message })).catch(() => null);
    }
  }
  return failures;
}

/**
 * Tasks with a run a dispatch gate refused for this hold. The gate also covers
 * tasks created under the tree after the hold's snapshot, and a task can move
 * out of the tree before release, so the refused runs name them.
 */
async function listPauseSuppressedIssueIds(db: Db, companyId: string, holdId: string) {
  const rows = await db.selectDistinct({
    issueId: sql<string | null>`coalesce(${heartbeatRuns.issueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId')`,
  }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.status, "cancelled"),
    // Matches the partial index heartbeat_runs_tree_hold_suppression_idx.
    sql`${heartbeatRuns.resultJson} ? 'treeHoldSuppression'`,
    sql`${heartbeatRuns.resultJson}->'treeHoldSuppression'->>'holdId' = ${holdId}`,
  ));
  return rows.flatMap((row) => row.issueId ? [row.issueId] : []);
}

/**
 * A gate that refused work for a pause re-checks the hold after its refusal is
 * saved. A release that committed in between did not see the refusal, so the
 * gate resumes that task itself; the resume claim keeps it to one dispatch.
 */
export async function resumeIfPauseAlreadyReleased(db: Db, input: {
  companyId: string; issueId: string; holdId: string; wakeup: Wakeup;
}) {
  const [hold] = await db.select({ status: issueTreeHolds.status }).from(issueTreeHolds)
    .where(and(eq(issueTreeHolds.companyId, input.companyId), eq(issueTreeHolds.id, input.holdId)));
  if (hold?.status === "active") return [];
  return resumePauseInterruptedWork(db, {
    companyId: input.companyId, issueIds: [input.issueId], actor: SYSTEM_ACTOR, wakeup: input.wakeup,
  });
}

function pendingResumePredicate(staleBefore: Date) {
  return and(resumableRunStatus(),
    sql`${heartbeatRuns.resultJson}->'treeHoldResume'->>'state' = 'pending'`,
    sql`(${heartbeatRuns.resultJson}->'treeHoldResume'->>'claimedAt')::timestamptz <= ${staleBefore.toISOString()}::timestamptz`);
}

/** True while a claimed resume, or a released pause's carried messages, has no durable receipt yet. */
export async function hasPendingPauseResume(db: Db) {
  const [row] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .where(and(resumableRunStatus(), sql`${heartbeatRuns.resultJson}->'treeHoldResume'->>'state' = 'pending'`))
    .limit(1);
  if (row) return true;
  const [carry] = await db.select({ id: issueTreeHoldMembers.id }).from(issueTreeHoldMembers)
    .innerJoin(issueTreeHolds, eq(issueTreeHolds.id, issueTreeHoldMembers.holdId))
    .where(and(pendingCarryPredicate(), eq(issueTreeHolds.status, "released"))).limit(1);
  return Boolean(carry);
}

// ---------------------------------------------------------------------------
// A person's messages a pause cancelled (issue-tree-control.ts recordPauseCarriedMessages)
// ---------------------------------------------------------------------------

const pendingCarryPredicate = () => and(eq(issueTreeHolds.mode, "pause"),
  sql`${issueTreeHoldMembers.returnedCommentIds} is not null`,
  sql`not (${issueTreeHoldMembers.returnedCommentIds} ? 'settled')`);

type HoldCarry = { memberId: string; holdId: string; holdCreatedAt: Date; commentIds: string[] };

/** Unsettled carries of the task's released pauses, oldest pause first. */
async function pendingHoldCarries(db: Db, companyId: string, issueId: string): Promise<HoldCarry[]> {
  const rows = await db.select({ memberId: issueTreeHoldMembers.id, holdId: issueTreeHolds.id,
    holdCreatedAt: issueTreeHolds.createdAt, carry: issueTreeHoldMembers.returnedCommentIds })
    .from(issueTreeHoldMembers).innerJoin(issueTreeHolds, eq(issueTreeHolds.id, issueTreeHoldMembers.holdId))
    .where(and(eq(issueTreeHoldMembers.companyId, companyId), eq(issueTreeHoldMembers.issueId, issueId),
      eq(issueTreeHolds.status, "released"), pendingCarryPredicate()))
    .orderBy(asc(issueTreeHolds.createdAt));
  return rows.map(row => ({ memberId: row.memberId, holdId: row.holdId, holdCreatedAt: row.holdCreatedAt,
    commentIds: Array.isArray(row.carry?.commentIds)
      ? (row.carry.commentIds as unknown[]).filter((id): id is string => typeof id === "string") : [] }));
}

export async function hasPendingHoldCarry(db: Db, companyId: string, issueId: string) {
  return (await pendingHoldCarries(db, companyId, issueId)).length > 0;
}

async function settleHoldCarries(db: Db, carries: HoldCarry[], state: "delivered" | "abandoned", reason?: string) {
  if (!carries.length) return;
  const settled = JSON.stringify({ settled: state, settledAt: new Date().toISOString(), ...(reason ? { reason } : {}) });
  await db.update(issueTreeHoldMembers).set({ returnedCommentIds: sql`${issueTreeHoldMembers.returnedCommentIds} || ${settled}::jsonb` })
    .where(and(inArray(issueTreeHoldMembers.id, carries.map(carry => carry.memberId)),
      sql`not (${issueTreeHoldMembers.returnedCommentIds} ? 'settled')`));
}

/** A carry still owed this long after its pause started is given up (settled 'abandoned', reason 'expired'). */
export const HOLD_CARRY_HORIZON_MS = 7 * 24 * 60 * 60 * 1000;

/** One saved resume wake per carried set; the existing tree-hold-resume index makes it unique. */
export function holdCarryWakeKey(holdId: string, issueId: string, commentIds: string[]) {
  const digest = createHash("sha256").update([...commentIds].sort().join(",")).digest("hex").slice(0, 16);
  return `tree-hold-resume:return:${holdId}:${issueId}:${digest}`;
}

/**
 * Send, once, the person's messages a released pause cancelled on a task with no owed interrupted
 * run (that run's restart carries them, see dispatch()). It is the system issue_tree_resumed wake for
 * the current assignee, so no person-wake admission (such as a stale owner's continuation) applies.
 * A message already delivered (a steer, the watchdog restore's run), deleted, or handed back by a
 * person's Stop is dropped. The carry stays pending while a pause, a blocker or a live run of the task
 * stands, and settles once delivered. It is abandoned, with a reason, when the task is done or cancelled
 * (task_closed), assigned to a person (task_user_assigned), every carried message was deleted
 * (comments_deleted), or the pause started more than HOLD_CARRY_HORIZON_MS ago (expired); so no carry
 * keeps the continuation sweep armed for ever.
 */
async function deliverHoldCarry(db: Db, input: {
  companyId: string; issueId: string; actor: ResumeActor; wakeup: Wakeup; rootIssueId: string | null;
  /** The sweep retries while a blocker stands; only the release records the skip. */
  quiet?: boolean;
}) {
  const { companyId, issueId } = input;
  let carries = await pendingHoldCarries(db, companyId, issueId);
  if (!carries.length) return;
  const [issue] = await db.select({ status: issues.status, assigneeAgentId: issues.assigneeAgentId,
    assigneeUserId: issues.assigneeUserId }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
  if (!issue || issue.status === "done" || issue.status === "cancelled") {
    await settleHoldCarries(db, carries, "abandoned", "task_closed");
    return;
  }
  // A person holds the task: the release wakes no agent for it.
  if (issue.assigneeUserId) {
    await settleHoldCarries(db, carries, "abandoned", "task_user_assigned");
    return;
  }
  const horizon = Date.now() - HOLD_CARRY_HORIZON_MS;
  const expired = carries.filter(carry => carry.holdCreatedAt.getTime() < horizon);
  if (expired.length) {
    await settleHoldCarries(db, expired, "abandoned", "expired");
    carries = carries.filter(carry => !expired.includes(carry));
    if (!carries.length) return;
  }
  const allIds = [...new Set(carries.flatMap(carry => carry.commentIds))];
  const live = new Set((allIds.length ? await db.select({ id: issueComments.id }).from(issueComments).where(and(
    eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId), inArray(issueComments.id, allIds),
    isNull(issueComments.deletedAt))) : []).map(row => row.id));
  if (!live.size) {
    await settleHoldCarries(db, carries, "abandoned", "comments_deleted");
    return;
  }
  const treeControl = issueTreeControlService(db);
  if (!issue.assigneeAgentId || issue.assigneeUserId || !ISSUE_TREE_RESUME_EXECUTABLE_STATUSES.includes(issue.status)
    || await treeControl.getActivePauseHoldGate(companyId, issueId)) return;
  const since = carries[0]!.holdCreatedAt.toISOString();
  // An interrupted run's restart, owed or still being claimed, carries these messages itself.
  const [liveOrClaimed] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId),
    sql`(${heartbeatRuns.issueId} = ${issueId} or ${heartbeatRuns.nativeIssueId} = ${issueId} or ${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId})`,
    or(inArray(heartbeatRuns.status, ["queued", "running", "scheduled_retry"]),
      sql`${heartbeatRuns.resultJson}->'treeHoldResume'->>'state' = 'pending'`))).limit(1);
  if (liveOrClaimed) return;
  const ids = allIds;
  // A person's Stop handed these back to the input box, or a saved resume wake already carries them.
  const taken = new Set<string>();
  for (const run of await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId), gte(heartbeatRuns.createdAt, carries[0]!.holdCreatedAt),
    sql`(${heartbeatRuns.issueId} = ${issueId} or ${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId})`,
    sql`${heartbeatRuns.resultJson}->'personStop'->'returned' is not null`))) {
    const returned = (run.resultJson?.personStop as { returned?: unknown } | undefined)?.returned;
    if (Array.isArray(returned)) for (const id of returned) if (typeof id === "string") taken.add(id);
  }
  for (const wake of await db.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, companyId), sql`${agentWakeupRequests.idempotencyKey} like 'tree-hold-resume:%'`,
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`, ne(agentWakeupRequests.status, "skipped"),
    sql`${agentWakeupRequests.createdAt} >= ${since}::timestamptz`))) {
    for (const id of queuedCommentIdsFromWakePayload(wake.payload)) taken.add(id);
  }
  const open = ids.filter(id => live.has(id) && !taken.has(id));
  const delivered = await deliveredQueuedCommentIds(db, { companyId, issueId, agentId: issue.assigneeAgentId, commentIds: open });
  const carried = open.filter(id => !delivered.has(id));
  if (!carried.length) {
    await settleHoldCarries(db, carries, "delivered");
    return;
  }
  const holdId = carries[carries.length - 1]!.holdId;
  const blocker = await getExecutionBlocker(db, companyId, issueId);
  if (blocker) {
    if (!input.quiet) await activity(db, companyId, input.actor, "issue.tree_resume_wake_skipped", issueId, { holdId, cause: blocker.cause,
      carriedCommentIds: carried });
    return;
  }
  const idempotencyKey = holdCarryWakeKey(holdId, issueId, carried);
  const saved = await input.wakeup(issue.assigneeAgentId, {
    source: "assignment",
    triggerDetail: "system",
    reason: "issue_tree_resumed",
    payload: withQueuedCommentIdsInWakePayload({ issueId, rootIssueId: input.rootIssueId, holdId }, carried, { preserveSource: true }),
    // The system's wake, whoever released the pause: a person's-wake admission (such as the stale-owner
    // check of a handed-over task, explicit-native-continuation.ts) never strands it.
    requestedByActorType: SYSTEM_ACTOR.actorType,
    requestedByActorId: SYSTEM_ACTOR.actorId,
    idempotencyKey,
    contextSnapshot: withQueuedCommentIdsInRunContext({ issueId, taskId: issueId, wakeReason: "issue_tree_resumed",
      source: "issue.tree_resume", rootIssueId: input.rootIssueId, holdId }, carried),
  }).then((run) => run ? "saved" as const : "not_admitted" as const, (error: unknown) => {
    if (isUniqueViolation(error, PAUSE_RESUME_WAKE_INDEX)) return "duplicate" as const;
    throw error;
  });
  if (saved !== "duplicate") {
    const [receipt] = await db.select({ id: agentWakeupRequests.id, status: agentWakeupRequests.status,
      runId: agentWakeupRequests.runId, payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.idempotencyKey, idempotencyKey),
      ne(agentWakeupRequests.status, "skipped"))).limit(1);
    // A skipped request is no receipt: the carry stays pending for the sweep.
    if (!receipt) return;
    // Admission saved it behind a wait (a blocker that appeared after the check above). Only a person's
    // saved message is released from such a wait (queue.ts resumeDeferredExecutionReceipts), so this
    // system wake would be stranded: withdraw it, keep the carry pending, and let the sweep send it.
    if (receipt.status === "deferred_issue_execution" && !receipt.runId && receipt.payload?.executionWait) {
      await db.update(agentWakeupRequests).set({ status: "skipped", finishedAt: new Date(), updatedAt: new Date(),
        error: "Withdrawn: the pause release sends these messages once the task can run" })
        .where(and(eq(agentWakeupRequests.id, receipt.id), eq(agentWakeupRequests.status, "deferred_issue_execution"),
          isNull(agentWakeupRequests.runId)));
      return;
    }
  }
  await settleHoldCarries(db, carries, "delivered");
}

/** The sweep's pass over released pauses' carries (a blocker or a live run kept them pending). */
async function deliverPendingHoldCarries(db: Db, wakeup: Wakeup) {
  let after: string | null = null;
  for (;;) {
    const rows: Array<{ id: string; companyId: string; issueId: string }> = await db.select({ id: issueTreeHoldMembers.id,
      companyId: issueTreeHoldMembers.companyId, issueId: issueTreeHoldMembers.issueId }).from(issueTreeHoldMembers)
      .innerJoin(issueTreeHolds, eq(issueTreeHolds.id, issueTreeHoldMembers.holdId))
      .where(and(pendingCarryPredicate(), eq(issueTreeHolds.status, "released"),
        after ? gt(issueTreeHoldMembers.id, after) : undefined))
      .orderBy(asc(issueTreeHoldMembers.id)).limit(SWEEP_PAGE_SIZE);
    if (!rows.length) return;
    after = rows[rows.length - 1]!.id;
    const treeControl = issueTreeControlService(db);
    for (const row of rows) {
      try {
        // An owed interrupted run is resumed by release or settlement, and its restart carries these;
        // past the horizon they are given up here too, so a restart that never comes keeps nothing armed.
        if (await treeControl.findOwedPauseResume(row.companyId, row.issueId)) {
          const horizon = Date.now() - HOLD_CARRY_HORIZON_MS;
          await settleHoldCarries(db, (await pendingHoldCarries(db, row.companyId, row.issueId))
            .filter(carry => carry.holdCreatedAt.getTime() < horizon), "abandoned", "expired");
          continue;
        }
        await deliverHoldCarry(db, { companyId: row.companyId, issueId: row.issueId, actor: SYSTEM_ACTOR, wakeup,
          rootIssueId: null, quiet: true });
      } catch (error) {
        await Promise.resolve(activity(db, row.companyId, SYSTEM_ACTOR, "issue.tree_resume_wake_failed", row.issueId,
          { error: error instanceof Error ? error.message : String(error) })).catch(() => null);
      }
    }
    if (rows.length < SWEEP_PAGE_SIZE) return;
  }
}

/**
 * Finish resume claims whose dispatcher stopped between claiming and saving the
 * wake (for example a restart). A saved wake with the stable key is the receipt.
 * Otherwise the task's current state is checked again before one dispatch.
 */
export async function deliverPendingPauseResumes(db: Db, wakeup: Wakeup, now = new Date()) {
  const staleBefore = new Date(now.getTime() - PAUSE_RESUME_CLAIM_STALE_MS);
  // Page through the stale claims: a claim still waiting on a pause or blocker
  // is skipped without a write, so any fixed batch could starve the rest. Each
  // pass visits every stale claim in bounded pages.
  let after: string | null = null;
  for (;;) {
    const rows: PendingResumeRow[] = await db.select({
      id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId, status: heartbeatRuns.status,
      createdAt: heartbeatRuns.createdAt, resultJson: heartbeatRuns.resultJson,
      issueId: sql<string | null>`coalesce(${heartbeatRuns.issueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId')`,
    }).from(heartbeatRuns)
      .where(and(pendingResumePredicate(staleBefore), after ? gt(heartbeatRuns.id, after) : undefined))
      .orderBy(asc(heartbeatRuns.id)).limit(SWEEP_PAGE_SIZE);
    if (!rows.length) break;
    after = rows[rows.length - 1]!.id;
    await deliverPendingPage(db, wakeup, now, rows);
    if (rows.length < SWEEP_PAGE_SIZE) break;
  }
  await deliverPendingHoldCarries(db, wakeup);
}

type PendingResumeRow = {
  id: string; companyId: string; agentId: string; status: string; createdAt: Date;
  resultJson: Record<string, unknown> | null; issueId: string | null;
};

async function deliverPendingPage(db: Db, wakeup: Wakeup, now: Date, rows: PendingResumeRow[]) {
  for (const run of rows) {
    const claim = run.resultJson?.treeHoldResume as { holdId?: unknown; claimedAt?: unknown } | undefined;
    if (typeof claim?.claimedAt !== "string" || typeof claim.holdId !== "string" || !run.issueId) continue;
    // A turn-stopped run is restarted only once it has finished through its result.
    if (!["succeeded", "failed", "cancelled", "timed_out", "interrupted"].includes(run.status)) continue;
    const finish = (state: "delivered" | "abandoned", reason?: string) => setResumeState(db, {
      companyId: run.companyId, runId: run.id, expectedClaimedAt: claim.claimedAt as string,
      next: { holdId: claim.holdId, state, claimedAt: claim.claimedAt, settledAt: now.toISOString(), ...(reason ? { reason } : {}) },
    });
    try {
      if (await findPauseResumeReceipt(db, run.companyId, run.agentId, run.id)) { await finish("delivered"); continue; }
      const [issue] = await db.select({ status: issues.status, assigneeAgentId: issues.assigneeAgentId,
        assigneeUserId: issues.assigneeUserId }).from(issues)
        .where(and(eq(issues.companyId, run.companyId), eq(issues.id, run.issueId)));
      const [newer] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
        eq(heartbeatRuns.companyId, run.companyId),
        sql`coalesce(${heartbeatRuns.issueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId') = ${run.issueId}`,
        // JavaScript dates drop microseconds, so exclude the run itself by id.
        sql`${heartbeatRuns.id} <> ${run.id}`,
        sql`${heartbeatRuns.createdAt} >= ${run.createdAt.toISOString()}::timestamptz`)).limit(1);
      if (!issue || issue.assigneeAgentId !== run.agentId || issue.assigneeUserId || newer
        || !ISSUE_TREE_RESUME_EXECUTABLE_STATUSES.includes(issue.status)) {
        await finish("abandoned", "task_changed");
        continue;
      }
      // A paused or blocked task keeps its claim; release or settlement revisits it.
      if (await issueTreeControlService(db).getActivePauseHoldGate(run.companyId, run.issueId)
        || await getExecutionBlocker(db, run.companyId, run.issueId)) continue;
      const claimedAt = now.toISOString();
      if (!await setResumeState(db, { companyId: run.companyId, runId: run.id, expectedClaimedAt: claim.claimedAt,
        next: { holdId: claim.holdId, state: "pending", claimedAt } })) continue;
      await dispatch(db, { companyId: run.companyId, issueId: run.issueId, agentId: run.agentId, runId: run.id,
        holdId: claim.holdId, claimedAt, rootIssueId: null, actor: SYSTEM_ACTOR, wakeup });
    } catch (error) {
      await Promise.resolve(activity(db, run.companyId, SYSTEM_ACTOR, "issue.tree_resume_wake_failed", run.issueId,
        { error: error instanceof Error ? error.message : String(error), interruptedRunId: run.id })).catch(() => null);
    }
  }
}

/**
 * The executor's end of a run whose live turn a task Pause stopped. A Resume that came while the run
 * was still finishing left a pending claim (or, before any Resume, nothing is owed yet). Send the one
 * restart now. A release that woke its tasks explicitly ("Wake affected agents") already restarted it.
 */
export async function resumeTurnStoppedRun(db: Db, runId: string, wakeup: Wakeup) {
  const [run] = await db.select({
    id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId, status: heartbeatRuns.status,
    createdAt: heartbeatRuns.createdAt, resultJson: heartbeatRuns.resultJson,
    issueId: sql<string | null>`coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.issueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId')`,
  }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
  const holdId = (run?.resultJson?.treeHoldTurnStop as { holdId?: unknown } | undefined)?.holdId;
  if (!run?.issueId || typeof holdId !== "string"
    || !["succeeded", "failed", "cancelled", "timed_out", "interrupted"].includes(run.status)) return;
  // A release that woke its tasks ("Wake affected agents") saved a wake for this task. While that wake
  // still waits it is the restart; one that merged into this finishing run was spent with it.
  const [waiting] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${run.issueId}`, isNull(agentWakeupRequests.runId),
    sql`${agentWakeupRequests.status} in ('queued', 'deferred_issue_execution')`,
    sql`${agentWakeupRequests.createdAt} >= ${run.createdAt.toISOString()}::timestamptz`)).limit(1);
  if (waiting) return;
  if ((run.resultJson?.treeHoldResume as { state?: unknown } | undefined)?.state === "pending") {
    await deliverPendingPage(db, wakeup, new Date(), [run]);
    return;
  }
  await resumePauseInterruptedWork(db, { companyId: run.companyId, issueIds: [run.issueId], actor: SYSTEM_ACTOR, wakeup });
}
