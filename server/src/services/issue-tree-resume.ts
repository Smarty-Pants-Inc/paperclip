import { createHash } from "node:crypto";
import { and, asc, eq, gt, gte, inArray, isNull, ne, notInArray, or, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, issueComments, issueTreeHoldMembers, issueTreeHolds, issues, type Db } from "@paperclipai/db";
import { isUniqueViolation } from "../db-errors.js";
import { logActivity } from "./activity-log.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { getExecutionBlocker } from "./execution-blocker.js";
import { queuedCommentIdsFromWakePayload, withQueuedCommentIdsInRunContext, withQueuedCommentIdsInWakePayload } from "../lib/queued-comment-context.js";
import { deliveredQueuedCommentIds, historyReadBySucceededRunCommentIds } from "./queued-comment-delivery.js";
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
  idempotencyKey?: string;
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

/**
 * The saved resume wake under `idempotencyKey` for `agentId`, if it is a live receipt: queued, coalesced,
 * run, or waiting in a way that will be released. A system wake that admission saved behind an execution
 * wait with no run is not: only a person's saved message is released from such a wait (heartbeat/queue.ts
 * resumeDeferredExecutionReceipts), and an acknowledged Stop's drain promotes nothing (wake-queue postgres
 * adapter). Such a wake is withdrawn here (skipped, so the unique key is free again) and the caller keeps
 * its claim or carry pending for the sweep, which sends it once the task can run.
 */
async function liveResumeReceipt(db: Db, companyId: string, agentId: string, idempotencyKey: string) {
  const [receipt] = await db.select({ id: agentWakeupRequests.id, status: agentWakeupRequests.status, runId: agentWakeupRequests.runId,
    payload: agentWakeupRequests.payload, requestedByActorType: agentWakeupRequests.requestedByActorType })
    .from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId),
      eq(agentWakeupRequests.idempotencyKey, idempotencyKey), ne(agentWakeupRequests.status, "skipped"))).limit(1);
  if (!receipt) return false;
  if (receipt.status !== "deferred_issue_execution" || receipt.runId || !receipt.payload?.executionWait
    || receipt.requestedByActorType === "user") return true;
  const [withdrawn] = await db.update(agentWakeupRequests).set({ status: "skipped", finishedAt: new Date(), updatedAt: new Date(),
    error: "Withdrawn: the pause release sends this once the task can run" })
    .where(and(eq(agentWakeupRequests.id, receipt.id), eq(agentWakeupRequests.status, "deferred_issue_execution"),
      isNull(agentWakeupRequests.runId))).returning({ id: agentWakeupRequests.id });
  // Lost the race to a release that gave it a run: then it is a receipt.
  return !withdrawn;
}

async function dispatch(db: Db, input: {
  companyId: string; issueId: string; agentId: string; runId: string; holdId: string;
  claimedAt: string; rootIssueId: string | null; actor: ResumeActor; wakeup: Wakeup;
}) {
  // The messages a task Pause's turn stop held (person-stop-before-turn.ts) go with this restart, once.
  const [interrupted] = await db.select({ resultJson: heartbeatRuns.resultJson, createdAt: heartbeatRuns.createdAt }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId)));
  const runHeldIds = Array.isArray(interrupted?.resultJson?.treeHoldReturned)
    ? (interrupted.resultJson.treeHoldReturned as unknown[]).filter((id): id is string => typeof id === "string") : [];
  // A person's messages a released pause carried ride this same restart as its input: one run, never a
  // separate later wake. The carries are claimed first, so expiry and the other send path cannot race it.
  let carries = await claimHoldCarries(db, await pendingHoldCarries(db, input.companyId, input.issueId));
  const since = new Date(Math.min(interrupted?.createdAt.getTime() ?? Date.now(), ...carries.map(carry => carry.holdCreatedAt.getTime())));
  // Only live messages that were not handed back or already sent or delivered, in dispatch order: the
  // run's identity is taken from them (heartbeat/run-preparation.ts), and a deleted one would make the
  // queue discard the whole restart (queued_comment_discarded). Without any, the original work restarts.
  const owed = await openCarriedIds(db, { companyId: input.companyId, issueId: input.issueId, since,
    ids: [...runHeldIds, ...carries.flatMap(carry => carry.commentIds)], targetAgentId: input.agentId,
    recipients: carries.map(carry => carry.recipientAgentId), historyReads: false });
  carries = await settleSpentCarries(db, carries, owed);
  const carried = owed.open.filter(id => runHeldIds.includes(id) || carries.some(carry => carry.commentIds.includes(id)));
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
  }).then(() => "saved" as const, (error: unknown) => {
    // Another dispatcher already saved this run's resume wake; it owns the work.
    if (isUniqueViolation(error, PAUSE_RESUME_WAKE_INDEX)) return "duplicate" as const;
    throw error;
  }).catch(async (error: unknown) => { await releaseHoldCarryClaims(db, carries); throw error; });
  // Admission can skip the wake (a new pause landed after the eligibility check) or save it behind a wait
  // nothing releases (a blocker that appeared after it): neither is a receipt, so the claim stays pending
  // and the sweep retries once the task is runnable again.
  if (saved === "duplicate" || !await liveResumeReceipt(db, input.companyId, input.agentId, pauseResumeWakeKey(input.runId))) {
    await releaseHoldCarryClaims(db, carries);
    return;
  }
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
    /** Tasks the release was asked to wake ("Wake affected agents") but left to this pass for their carried messages. */
    explicitWakeIssueIds?: readonly string[];
  },
) {
  const treeControl = issueTreeControlService(db);
  const failures: Array<{ issueId: string; message: string }> = [];
  const suppressedIssueIds = input.suppressedByHoldId
    ? await listPauseSuppressedIssueIds(db, input.companyId, input.suppressedByHoldId) : [];
  const excluded = new Set(input.excludeIssueIds ?? []);
  const explicitWake = new Set(input.explicitWakeIssueIds ?? []);
  for (const issueId of new Set([...input.issueIds, ...suppressedIssueIds])) {
    if (excluded.has(issueId)) continue;
    try {
      const target = await treeControl.findOwedPauseResume(input.companyId, issueId);
      if (!target?.interruptedRunId) {
        const outcome = await deliverHoldCarry(db, { companyId: input.companyId, issueId, actor: input.actor, wakeup: input.wakeup,
          rootIssueId: input.rootIssueId ?? null });
        // The operator asked to wake this task, and the carry did not send that wake itself.
        if (outcome !== "sent" && explicitWake.has(issueId) && input.suppressedByHoldId) await sendOperatorWake(db, {
          companyId: input.companyId, issueId, holdId: input.suppressedByHoldId, rootIssueId: input.rootIssueId ?? null,
          actor: input.actor, wakeup: input.wakeup });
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
// A person's messages a pause carried (issue-tree-control.ts recordPauseCarry)
// ---------------------------------------------------------------------------
//
// The member row's returned_comment_ids is the one durable carry: { commentIds, claimedAt?, settled? }.
// Every path that sends, settles or expires it first takes its claim (claimedAt, compare-and-set), and
// writes the terminal state only while it is unsettled, so exactly one of them wins.

const pendingCarryPredicate = () => and(eq(issueTreeHolds.mode, "pause"),
  sql`${issueTreeHoldMembers.returnedCommentIds} is not null`,
  sql`not (${issueTreeHoldMembers.returnedCommentIds} ? 'settled')`);

type HoldCarry = {
  memberId: string; companyId: string; issueId: string; holdId: string; holdCreatedAt: Date;
  /** The assignee the pause took the messages from: its delivery counts as well as the current one's. */
  recipientAgentId: string | null;
  commentIds: string[];
};

/** Unsettled carries of the task's released pauses, oldest pause first. */
async function pendingHoldCarries(db: Db, companyId: string, issueId: string): Promise<HoldCarry[]> {
  const rows = await db.select({ memberId: issueTreeHoldMembers.id, holdId: issueTreeHolds.id,
    holdCreatedAt: issueTreeHolds.createdAt, recipientAgentId: issueTreeHoldMembers.assigneeAgentId,
    carry: issueTreeHoldMembers.returnedCommentIds })
    .from(issueTreeHoldMembers).innerJoin(issueTreeHolds, eq(issueTreeHolds.id, issueTreeHoldMembers.holdId))
    .where(and(eq(issueTreeHoldMembers.companyId, companyId), eq(issueTreeHoldMembers.issueId, issueId),
      eq(issueTreeHolds.status, "released"), pendingCarryPredicate()));
  return rows.map(row => ({ memberId: row.memberId, companyId, issueId, holdId: row.holdId, holdCreatedAt: row.holdCreatedAt,
    recipientAgentId: row.recipientAgentId,
    commentIds: Array.isArray(row.carry?.commentIds)
      ? (row.carry.commentIds as unknown[]).filter((id): id is string => typeof id === "string") : [] }))
    .sort((a, b) => a.holdCreatedAt.getTime() - b.holdCreatedAt.getTime() || a.memberId.localeCompare(b.memberId));
}

/** A claim older than this belongs to a sender that stopped; another path may take the carry. */
const HOLD_CARRY_CLAIM_STALE_MS = PAUSE_RESUME_CLAIM_STALE_MS;

/** Take the carries' claim; returns the ones this caller now holds. */
async function claimHoldCarries(db: Db, carries: HoldCarry[]): Promise<HoldCarry[]> {
  if (!carries.length) return [];
  const staleBefore = new Date(Date.now() - HOLD_CARRY_CLAIM_STALE_MS).toISOString();
  const claim = JSON.stringify({ claimedAt: new Date().toISOString() });
  const won = new Set((await db.update(issueTreeHoldMembers)
    .set({ returnedCommentIds: sql`${issueTreeHoldMembers.returnedCommentIds} || ${claim}::jsonb` })
    .where(and(inArray(issueTreeHoldMembers.id, carries.map(carry => carry.memberId)),
      sql`not (${issueTreeHoldMembers.returnedCommentIds} ? 'settled')`,
      sql`(not (${issueTreeHoldMembers.returnedCommentIds} ? 'claimedAt')
        or (${issueTreeHoldMembers.returnedCommentIds}->>'claimedAt')::timestamptz <= ${staleBefore}::timestamptz)`))
    .returning({ id: issueTreeHoldMembers.id })).map(row => row.id));
  return carries.filter(carry => won.has(carry.memberId));
}

/** Give back a claim whose carry stays pending (a pause, blocker, live run or refused admission). */
async function releaseHoldCarryClaims(db: Db, carries: HoldCarry[]) {
  if (!carries.length) return;
  await db.update(issueTreeHoldMembers).set({ returnedCommentIds: sql`${issueTreeHoldMembers.returnedCommentIds} - 'claimedAt'` })
    .where(and(inArray(issueTreeHoldMembers.id, carries.map(carry => carry.memberId)),
      sql`not (${issueTreeHoldMembers.returnedCommentIds} ? 'settled')`));
}

/**
 * Write the terminal state of claimed carries. An abandonment that wins is published on the task
 * (issue.tree_hold_carry_abandoned, naming the messages and why), so the person is not left waiting.
 */
async function settleHoldCarries(db: Db, carries: HoldCarry[], state: "delivered" | "abandoned", reason?: string) {
  if (!carries.length) return;
  const settled = JSON.stringify({ settled: state, settledAt: new Date().toISOString(), ...(reason ? { reason } : {}) });
  const won = new Set((await db.update(issueTreeHoldMembers)
    .set({ returnedCommentIds: sql`(${issueTreeHoldMembers.returnedCommentIds} - 'claimedAt') || ${settled}::jsonb` })
    .where(and(inArray(issueTreeHoldMembers.id, carries.map(carry => carry.memberId)),
      sql`not (${issueTreeHoldMembers.returnedCommentIds} ? 'settled')`))
    .returning({ id: issueTreeHoldMembers.id })).map(row => row.id));
  if (state !== "abandoned") return;
  for (const carry of carries.filter(candidate => won.has(candidate.memberId))) {
    await activity(db, carry.companyId, SYSTEM_ACTOR, "issue.tree_hold_carry_abandoned", carry.issueId, {
      holdId: carry.holdId, commentIds: carry.commentIds, reason,
      message: HOLD_CARRY_ABANDONED_MESSAGES[reason ?? ""] ?? "A message held by a pause was not sent to the agent.",
    });
  }
}

const HOLD_CARRY_ABANDONED_MESSAGES: Record<string, string> = {
  task_closed: "The task was closed while paused, so the messages held by the pause were not sent.",
  task_user_assigned: "The task was assigned to a person while paused, so the messages held by the pause were not sent to an agent.",
  comments_deleted: "The messages held by the pause were deleted, so nothing was sent.",
  expired: "The messages held by the pause were not sent within 7 days of the pause. Send them again if they still apply.",
};

/** A carry still owed this long after its pause started is given up (settled 'abandoned', reason 'expired'). */
export const HOLD_CARRY_HORIZON_MS = 7 * 24 * 60 * 60 * 1000;

/** One saved resume wake per carried set and recipient; the existing tree-hold-resume index makes it unique. */
export function holdCarryWakeKey(holdId: string, issueId: string, agentId: string, commentIds: string[]) {
  const digest = createHash("sha256").update(`${agentId}:${[...commentIds].sort().join(",")}`).digest("hex").slice(0, 16);
  return `tree-hold-resume:return:${holdId}:${issueId}:${digest}`;
}

export type OpenCarriedIds = { open: string[]; live: Set<string> };

/**
 * The carried ids still owed to `targetAgentId`, in the given (dispatch) order. Dropped: a message deleted
 * (its tombstone keeps the author, who must not become the run's identity), handed back by a person's Stop,
 * already carried by a live saved resume wake for the same agent, or delivered to the target or to the
 * assignee the pause took it from (a steer, an accepted first turn, a run that took it as input or read and
 * cited it). `historyReads` also counts a succeeded run that read it in its task history: a resume run
 * started with no message ids answers from history, so a later send would answer it twice.
 */
export async function openCarriedIds(db: Db, input: {
  companyId: string; issueId: string; ids: string[]; since: Date; targetAgentId: string;
  recipients: Array<string | null>; historyReads: boolean;
}): Promise<OpenCarriedIds> {
  const { companyId, issueId } = input;
  const ids = [...new Set(input.ids)];
  if (!ids.length) return { open: [], live: new Set() };
  const live = new Set((await db.select({ id: issueComments.id }).from(issueComments).where(and(
    eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId), inArray(issueComments.id, ids),
    isNull(issueComments.deletedAt)))).map(row => row.id));
  const taken = new Set<string>();
  for (const run of await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId), gte(heartbeatRuns.createdAt, input.since),
    sql`(${heartbeatRuns.issueId} = ${issueId} or ${heartbeatRuns.nativeIssueId} = ${issueId} or ${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId})`,
    sql`${heartbeatRuns.resultJson}->'personStop'->'returned' is not null`))) {
    const returned = (run.resultJson?.personStop as { returned?: unknown } | undefined)?.returned;
    if (Array.isArray(returned)) for (const id of returned) if (typeof id === "string") taken.add(id);
  }
  // A cancelled or skipped resume wake (a later pause stopped it, or it was withdrawn) carried nothing.
  for (const wake of await db.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, input.targetAgentId),
    sql`${agentWakeupRequests.idempotencyKey} like 'tree-hold-resume:%'`,
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
    notInArray(agentWakeupRequests.status, ["skipped", "cancelled", "failed"]),
    sql`${agentWakeupRequests.createdAt} >= ${input.since.toISOString()}::timestamptz`))) {
    for (const id of queuedCommentIdsFromWakePayload(wake.payload)) taken.add(id);
  }
  const candidates = ids.filter(id => live.has(id) && !taken.has(id));
  const delivered = new Set<string>();
  for (const agentId of new Set([input.targetAgentId, ...input.recipients.filter((id): id is string => Boolean(id))])) {
    const remaining = candidates.filter(id => !delivered.has(id));
    for (const id of await deliveredQueuedCommentIds(db, { companyId, issueId, agentId, commentIds: remaining })) delivered.add(id);
    if (input.historyReads) {
      for (const id of await historyReadBySucceededRunCommentIds(db, { companyId, issueId, agentId,
        commentIds: remaining.filter(candidate => !delivered.has(candidate)) })) delivered.add(id);
    }
  }
  return { open: candidates.filter(id => !delivered.has(id)), live };
}

/**
 * Settle the claimed carries with nothing left to send ('delivered', or 'abandoned' when every message was
 * deleted), then give up those still owed past the horizon ('expired'). Delivery is checked before expiry.
 * Returns the carries still to send.
 */
async function settleSpentCarries(db: Db, carries: HoldCarry[], owed: OpenCarriedIds) {
  const open = new Set(owed.open);
  const spent = carries.filter(carry => !carry.commentIds.some(id => open.has(id)));
  await settleHoldCarries(db, spent.filter(carry => carry.commentIds.some(id => owed.live.has(id))), "delivered");
  await settleHoldCarries(db, spent.filter(carry => !carry.commentIds.some(id => owed.live.has(id))), "abandoned", "comments_deleted");
  const horizon = Date.now() - HOLD_CARRY_HORIZON_MS;
  const remaining = carries.filter(carry => !spent.includes(carry));
  const expired = remaining.filter(carry => carry.holdCreatedAt.getTime() < horizon);
  await settleHoldCarries(db, expired, "abandoned", "expired");
  return remaining.filter(carry => !expired.includes(carry));
}

type HoldCarryOutcome = "sent" | "pending" | "settled" | "none";

/**
 * Send, once, the person's messages a released pause carried on a task with no owed interrupted run (that
 * run's restart carries them, see dispatch()). It is the system issue_tree_resumed wake for the current
 * assignee, so no person-wake admission (such as a stale owner's continuation) applies. The carry stays
 * pending while the task has no agent assignee, or a pause, a blocker or a live run of it stands; the
 * release and every later sweep retry it (the release arms the continuation worker). It is abandoned,
 * visibly, when the task is done or cancelled (task_closed), assigned to a person (task_user_assigned),
 * every carried message was deleted (comments_deleted), or the pause started more than
 * HOLD_CARRY_HORIZON_MS ago (expired).
 */
async function deliverHoldCarry(db: Db, input: {
  companyId: string; issueId: string; actor: ResumeActor; wakeup: Wakeup; rootIssueId: string | null;
  /** The sweep retries while a blocker stands; only the release records the skip. */
  quiet?: boolean;
}): Promise<HoldCarryOutcome> {
  const { companyId, issueId } = input;
  const pending = await pendingHoldCarries(db, companyId, issueId);
  if (!pending.length) return "none";
  let carries = await claimHoldCarries(db, pending);
  if (!carries.length) return "pending";
  try {
    const [issue] = await db.select({ status: issues.status, assigneeAgentId: issues.assigneeAgentId,
      assigneeUserId: issues.assigneeUserId }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    if (!issue || issue.status === "done" || issue.status === "cancelled") {
      await settleHoldCarries(db, carries, "abandoned", "task_closed");
      return "settled";
    }
    // A person holds the task: the release wakes no agent for it.
    if (issue.assigneeUserId) {
      await settleHoldCarries(db, carries, "abandoned", "task_user_assigned");
      return "settled";
    }
    const agentId = issue.assigneeAgentId;
    if (!agentId) {
      await releaseHoldCarryClaims(db, carries);
      return "pending";
    }
    const owed = await openCarriedIds(db, { companyId, issueId, since: carries[0]!.holdCreatedAt,
      ids: carries.flatMap(carry => carry.commentIds), targetAgentId: agentId,
      recipients: carries.map(carry => carry.recipientAgentId), historyReads: true });
    carries = await settleSpentCarries(db, carries, owed);
    if (!carries.length) return "settled";
    const carried = owed.open.filter(id => carries.some(carry => carry.commentIds.includes(id)));
    const treeControl = issueTreeControlService(db);
    // An interrupted run's restart, owed or still being claimed, carries these messages itself.
    const [liveOrClaimed] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, companyId),
      sql`(${heartbeatRuns.issueId} = ${issueId} or ${heartbeatRuns.nativeIssueId} = ${issueId} or ${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId})`,
      or(inArray(heartbeatRuns.status, ["queued", "running", "scheduled_retry"]),
        sql`${heartbeatRuns.resultJson}->'treeHoldResume'->>'state' = 'pending'`))).limit(1);
    if (!ISSUE_TREE_RESUME_EXECUTABLE_STATUSES.includes(issue.status) || liveOrClaimed
      || await treeControl.getActivePauseHoldGate(companyId, issueId)) {
      await releaseHoldCarryClaims(db, carries);
      return "pending";
    }
    const holdId = carries[carries.length - 1]!.holdId;
    const blocker = await getExecutionBlocker(db, companyId, issueId);
    if (blocker) {
      if (!input.quiet) await activity(db, companyId, input.actor, "issue.tree_resume_wake_skipped", issueId, { holdId, cause: blocker.cause,
        carriedCommentIds: carried });
      await releaseHoldCarryClaims(db, carries);
      return "pending";
    }
    const idempotencyKey = holdCarryWakeKey(holdId, issueId, agentId, carried);
    await input.wakeup(agentId, {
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
    }).catch((error: unknown) => {
      // The same set already has a saved wake: its receipt is checked below like any other.
      if (!isUniqueViolation(error, PAUSE_RESUME_WAKE_INDEX)) throw error;
    });
    // Skipped, or saved behind a wait nothing releases: not a receipt, so the carry stays pending.
    if (!await liveResumeReceipt(db, companyId, agentId, idempotencyKey)) {
      await releaseHoldCarryClaims(db, carries);
      return "pending";
    }
    await settleHoldCarries(db, carries, "delivered");
    return "sent";
  } catch (error) {
    await releaseHoldCarryClaims(db, carries).catch(() => undefined);
    throw error;
  }
}

/**
 * The wake the operator asked for with "Wake affected agents", for a task the release left to this pass
 * because it held carried messages: sent as the route would have sent it when the carry itself sent nothing.
 */
async function sendOperatorWake(db: Db, input: {
  companyId: string; issueId: string; holdId: string; rootIssueId: string | null; actor: ResumeActor; wakeup: Wakeup;
}) {
  const [issue] = await db.select({ status: issues.status, assigneeAgentId: issues.assigneeAgentId, assigneeUserId: issues.assigneeUserId })
    .from(issues).where(and(eq(issues.companyId, input.companyId), eq(issues.id, input.issueId)));
  if (!issue?.assigneeAgentId || issue.assigneeUserId || !ISSUE_TREE_RESUME_EXECUTABLE_STATUSES.includes(issue.status)
    || await issueTreeControlService(db).getActivePauseHoldGate(input.companyId, input.issueId)) return;
  await input.wakeup(issue.assigneeAgentId, {
    source: "assignment",
    triggerDetail: "system",
    reason: "issue_tree_resumed",
    payload: { issueId: input.issueId, rootIssueId: input.rootIssueId, holdId: input.holdId },
    requestedByActorType: input.actor.actorType,
    requestedByActorId: input.actor.actorId,
    contextSnapshot: { issueId: input.issueId, taskId: input.issueId, wakeReason: "issue_tree_resumed",
      source: "issue.tree_resume", rootIssueId: input.rootIssueId, holdId: input.holdId },
  });
}

/** The sweep's pass over released pauses' carries (a blocker, a live run or a refused admission kept them pending). */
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
        // An owed interrupted run's restart carries these. Past the horizon they are given up here (under the
        // same claim, after the delivery check), so a restart that never comes keeps nothing armed.
        const owed = await treeControl.findOwedPauseResume(row.companyId, row.issueId);
        if (owed?.interruptedRunId) {
          const horizon = Date.now() - HOLD_CARRY_HORIZON_MS;
          const old = (await pendingHoldCarries(db, row.companyId, row.issueId)).filter(carry => carry.holdCreatedAt.getTime() < horizon);
          const claimed = await claimHoldCarries(db, old);
          try {
            const remaining = await settleSpentCarries(db, claimed, await openCarriedIds(db, { companyId: row.companyId,
              issueId: row.issueId, since: claimed[0]?.holdCreatedAt ?? new Date(), ids: claimed.flatMap(carry => carry.commentIds),
              targetAgentId: owed.agentId, recipients: claimed.map(carry => carry.recipientAgentId), historyReads: false }));
            await releaseHoldCarryClaims(db, remaining);
          } catch (error) {
            await releaseHoldCarryClaims(db, claimed).catch(() => undefined);
            throw error;
          }
          // The release found the restart blocked (for example behind a reassigned run's hold) and left it
          // unclaimed for a later settlement or release that may never come. With a person's messages riding
          // it, the sweep sends it once the task can run: the restart takes them as its input.
          if (!owed.unfinished && (await pendingHoldCarries(db, row.companyId, row.issueId)).length
            && !await getExecutionBlocker(db, row.companyId, row.issueId)) {
            await resumePauseInterruptedWork(db, { companyId: row.companyId, issueIds: [row.issueId], actor: SYSTEM_ACTOR, wakeup });
          }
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
      if (await liveResumeReceipt(db, run.companyId, run.agentId, pauseResumeWakeKey(run.id))) { await finish("delivered"); continue; }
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
