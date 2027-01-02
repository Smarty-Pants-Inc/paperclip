import { SERVER_RESTART_RETRY_MAX_ATTEMPTS, SERVER_RESTART_RETRY_WINDOW_MS } from "../execution-recovery-attempt.js";

/**
 * The assigned-work invariant. Every open task assigned to an agent (`todo`,
 * `in_progress`, or `blocked` where the block is not a person's to resolve)
 * has, at all times, exactly one of:
 *
 * 1. a live run (queued or running) whose owner is not proven gone;
 * 2. a durable pending intent that will start one (a queued wake, a scheduled
 *    retry, a monitor check, a native recovery the coordinator still owns);
 * 3. a named, user-visible reason it is waiting that is truly someone else's
 *    move. The list is closed (`WAITING_REASONS`): anything not on it is not a
 *    reason to wait.
 *
 * Anything else is a violation, and the assigned-work sweep repairs it with
 * one ordinary continuation wake. This module is pure: facts in, verdict out.
 */

/** Clause 2: a durable intent that will start a run without anyone acting. */
export const PENDING_INTENTS = [
  "queued_wake",
  "scheduled_retry",
  "scheduled_monitor",
  "native_recovery",
  "session_goal",
  "system_recovery_working",
  "saved_work_recovery",
] as const;
export type PendingIntent = (typeof PENDING_INTENTS)[number];

/** Clause 3: the closed list of waits that are someone else's move. */
export const WAITING_REASONS = [
  "question",
  "approval",
  "dependency",
  "review",
  "provider_limit",
  "budget",
  "credential",
  "agent_paused",
  "company_paused",
  "user_stop",
  "assignee_declared_block",
  "conversation",
  "awaiting_first_message",
  "board_confirmation",
  "board_response",
] as const;
export type WaitingReason = (typeof WAITING_REASONS)[number];

export const VIOLATION_REASONS = [
  /** A run row says running but its owning server is proven gone. */
  "run_owner_gone",
  /** A native run still says running, waiting for evidence or a reattach
   * that no live owner will deliver: no renewal for NATIVE_STALL_MS. It holds
   * its agent's slot. Reported; its ending belongs to native recovery. */
  "native_run_stalled",
  /** Open, assigned, nothing running, nothing pending, no one else's move. */
  "no_pending_path",
  /** The visible state offers a Retry that only the system can act on. */
  "retry_offered",
  /** Blocked by an automatic recovery outcome, not by a person. */
  "recovery_block",
  /** Blocked, and nothing recorded says why. */
  "unknown_block",
  "blocked_with_live_run",
  /** The task's saved files must be recovered before it can run, and the
   * recovery queue has not started that recovery within its bound. Repaired
   * by starting the recovery, never by a wake its hold would refuse. */
  "saved_work_recovery_overdue",
  "queued_run_stalled",
] as const;
export type ViolationReason = (typeof VIOLATION_REASONS)[number];

/** A run's owner, judged by the shared owner proof (owner-proof.ts). */
export type RunOwnerVerdict = "alive" | "gone" | "unprovable" | "stalled";

/** How long a native restart-recovery claim may go without renewal before
 * its run no longer counts as live. */
export const NATIVE_STALL_MS = 5 * 60_000;

/** Interruption presentation `userAction`s that are a person's move. */
const PERSON_ACTIONS: Readonly<Record<string, WaitingReason>> = {
  approval: "approval",
  question: "question",
  reconnect: "credential",
  choose_model: "credential",
  project_access: "credential",
  assign_agent: "agent_paused",
  budget: "budget",
  resume: "agent_paused",
  confirm_owner_stop: "board_confirmation",
  confirm_run_stopped: "board_confirmation",
  unblock: "assignee_declared_block",
};

export const CONTINUATION_REFUSAL_EXHAUSTED_CAUSE = "automatic_continuation_refused";

/** Active recovery-action causes that name a person's move. Every other cause
 * (stranded work, interrupted sessions, unknown codes) is a recovery outcome. */
const WAITING_RECOVERY_CAUSES: Readonly<Record<string, WaitingReason>> = {
  configuration_incomplete: "credential",
  dot_remote_workspace_access_unavailable: "credential",
  ownership_owner_unprovable: "board_confirmation",
  fresh_continuation_limit_reached: "board_confirmation",
  [CONTINUATION_REFUSAL_EXHAUSTED_CAUSE]: "board_confirmation",
};
/** Provider usage limits are a wait only while a resume time is known. */
const PROVIDER_LIMIT_CAUSES = new Set(["provider_quota", "native_provider_usage_limit"]);

/** How long a just-finished run may still be settling (retry scheduling,
 * claim release) before its task is judged. A re-check follows at the end. */
export const SETTLING_GRACE_MS = 90_000;

/** Resume wakes the delivery queues and the watch together. Give delivery first turn on existing work. */
export function companyResumeGraceUntil(resumedAt?: Date | null, createdAt?: Date | null): number {
  return resumedAt && (!createdAt || createdAt <= resumedAt) ? resumedAt.getTime() + SETTLING_GRACE_MS : 0;
}

/** Upper bound on how long another server's lease can keep a finished run settling. */
export const SETTLING_MAX_MS = 5 * 60_000;
export const SYSTEM_RECOVERY_WORKING_BOUND_MS = 17 * 60_000;
/** How long a queued saved-work recovery may wait for the recovery queue to
 * start it, counted from the run stopping or its last attempt, before the
 * sweep starts it itself. */
export const SAVED_WORK_RECOVERY_START_BOUND_MS = 10 * 60_000;
/** A running saved-work recovery renews its observation every 15 seconds. */
const SAVED_WORK_RECOVERY_ACTIVE_MS = 45_000;
/** Blocked tasks older than this are reported, never continued automatically. */
export const STALE_BLOCK_MS = 7 * 24 * 60 * 60_000;
/** Automatic continuations per task, shared with the server-restart lane. */
export const CONTINUATION_CAP = SERVER_RESTART_RETRY_MAX_ATTEMPTS;
export const CONTINUATION_CAP_WINDOW_MS = SERVER_RESTART_RETRY_WINDOW_MS;
/** Spacing between continuations of one task, doubling with each one in the window. */
export const CONTINUATION_BASE_BACKOFF_MS = 2 * 60_000;
/** Spacing never exceeds this below the cap, so a task that keeps needing
 * continuation is retried at the hourly cap's pace, never left for hours. */
export const CONTINUATION_MAX_BACKOFF_MS = 15 * 60_000;

export type AssignedWorkFacts = {
  issue: {
    status: string;
    assigneeAgentId: string | null;
    assigneeUserId: string | null;
    hidden: boolean;
    blockedTransitionAt: Date | null;
    updatedAt: Date;
    /** When the task was created; a task that never ran settles from it. */
    createdAt?: Date | null;
    /** Fork: for a task that its assignee has yet to run, until when its assigner's own wake may still come. */
    assignerWakeDueBy?: Date | null;
    /** Owner of the agent's declared unblock action, when it declared one. */
    unblockOwner: { agentId: string } | { userId: string } | "board" | null;
    monitorNextCheckAt: Date | null;
    /** Fork: the task's last turn was cut off without anybody's order, and its check was booked before that turn began. */
    monitorOlderThanCut?: boolean;
    isConversation: boolean;
    awaitingFirstMessage: boolean;
  };
  /** Non-terminal runs (queued, running, scheduled_retry) for this task. */
  activeRuns: Array<{ id: string; status: string; scheduledRetryAt: Date | null; owner: RunOwnerVerdict;
    queuedStall?: { personWork: boolean; replacement: boolean; queuedSince: Date } | null }>;
  latestRun: {
    id: string;
    agentId?: string | null;
    status: string;
    runtimeMode?: string | null;
    errorCode: string | null;
    finishedAt: Date | null;
    /** Another server still holds this run's controller lease to settle it. */
    settlingUntil: Date | null;
    operatorStopped: boolean;
    boardResponseWaiting?: boolean;
    workspaceWait?: boolean;
  } | null;
  pendingWakes: number;
  nativeRecoveryPending: boolean;
  sessionGoal: "active" | "paused" | null;
  /** The user-visible interruption projection (task-interruption-presentation.ts). */
  interruption: {
    responsibility: "system" | "user";
    state: string;
    userAction: string | null;
    nextRetryAt: string | null;
    canRetry: boolean;
  } | null;
  pendingInteractions: number;
  pendingApprovals: number;
  openBlockers: number;
  /** When the task's most recent blocker was finished, if any. */
  lastBlockerResolvedAt?: Date | null;
  openChildren: number;
  reviewPending: boolean;
  activeRecoveryAction: { cause: string; ownerType: string; resumeAt: Date | null;
    continuedBySweep?: boolean; id?: string } | null;
  /** A saved-work recovery the recovery queue still owes this task: the
   * task's saved files must be recovered before any run can start. */
  savedWorkRecovery?: SavedWorkRecoveryFact | null;
  workspaceWriterRefused?: boolean;
  agent: { status: string; invokable: boolean; updatedAt?: Date; configDigest?: string;
    /** Set only for an agent held by a pause (its `paused` status, or a
     * pause's lifecycle hold): whether it could take work with the pause
     * lifted (not awaiting setup, no other lifecycle hold, a valid reporting
     * chain). Read only by `violationBehindPause`; absent on a `paused`
     * agent means yes. */
    invokableUnpaused?: boolean } | null;
  companyPaused: boolean;
  companyEmergencyStopped?: boolean;
  companyResumedAt?: Date | null;
  pauseHold: boolean;
  budgetStop: boolean;
  /** Who moved the task to `blocked`, from its activity. */
  blockedBy: "user" | "assignee" | "system" | "unknown" | null;
};

export type SavedWorkRecoveryFact = {
  actionId: string;
  runId: string;
  state: "scheduled" | "running" | "awaiting_evidence";
  /** When the next attempt is due (epoch ms); null when due now. */
  nextAttemptAt: number | null;
  /** Last observation of a running attempt (epoch ms). */
  activeAt: number | null;
  /** When the recovered run stopped. */
  sourceFinishedAt: Date | null;
};

/** Whether the recovery queue still has time to start or finish this
 * recovery: an attempt is running, the next one is scheduled, or it became
 * due less than SAVED_WORK_RECOVERY_START_BOUND_MS ago. */
export function savedWorkRecoveryPending(recovery: SavedWorkRecoveryFact, now: Date): boolean {
  const at = now.getTime();
  if (recovery.activeAt !== null && recovery.activeAt > at - SAVED_WORK_RECOVERY_ACTIVE_MS) return true;
  if (recovery.nextAttemptAt !== null && recovery.nextAttemptAt > at) return true;
  return at - savedWorkRecoveryDueSince(recovery) < SAVED_WORK_RECOVERY_START_BOUND_MS;
}

/** When the queue became responsible for the next attempt. */
export function savedWorkRecoveryDueSince(recovery: SavedWorkRecoveryFact): number {
  return Math.max(recovery.sourceFinishedAt?.getTime() ?? 0, recovery.nextAttemptAt ?? 0, recovery.activeAt ?? 0);
}

export type AssignedWorkVerdict =
  | { kind: "not_applicable" }
  | { kind: "ok"; clause: "live_run"; runId: string }
  | { kind: "ok"; clause: "pending_intent"; intent: PendingIntent }
  | { kind: "ok"; clause: "waiting"; reason: WaitingReason }
  | { kind: "settling"; recheckAt: Date }
  | { kind: "violation"; reason: ViolationReason; runId?: string; stale: boolean };

const IN_SCOPE_STATUSES = new Set(["todo", "in_progress", "blocked"]);

export function evaluateAssignedWork(facts: AssignedWorkFacts, now: Date = new Date()): AssignedWorkVerdict {
  const { issue } = facts;
  if (!IN_SCOPE_STATUSES.has(issue.status) || !issue.assigneeAgentId || issue.assigneeUserId || issue.hidden) {
    return { kind: "not_applicable" };
  }

  // A company STOP is authoritative even before its run and agent rows have caught up.
  if (facts.companyEmergencyStopped) return { kind: "ok", clause: "waiting", reason: "company_paused" };

  // 1. A live run with an owner that is not proven gone. An unprovable owner
  // fails closed: during a deploy overlap another server may still own it.
  const stalledQueued = issue.status === "blocked" ? undefined
    : facts.activeRuns.find(run => run.status === "queued" && run.queuedStall);
  const live = facts.activeRuns.find(run => (run.status === "queued" || run.status === "running")
    && run.owner !== "gone" && run.owner !== "stalled" && !(stalledQueued && run.queuedStall));
  if (live) {
    if (issue.status === "blocked" && !waitingReason(facts, now)) {
      return { kind: "violation", reason: "blocked_with_live_run", runId: live.id, stale: false };
    }
    return { kind: "ok", clause: "live_run", runId: live.id };
  }

  // A run row still says running but its server is proven gone. It holds the
  // task's execution lock, so nothing pending can start until it is settled.
  const ownerGone = facts.activeRuns.find(run => run.status === "running" && run.owner === "gone");
  if (ownerGone) return { kind: "violation", reason: "run_owner_gone", runId: ownerGone.id, stale: false };
  const stalled = facts.activeRuns.find(run => run.status === "running" && run.owner === "stalled");
  if (stalled) return { kind: "violation", reason: "native_run_stalled", runId: stalled.id, stale: false };

  // 2. A durable intent that starts a run without anyone acting.
  const intent = pendingIntent(facts, now, Boolean(stalledQueued));
  if (intent) return { kind: "ok", clause: "pending_intent", intent };

  // A run that ended moments ago is still settling: its own failure path may
  // be scheduling the retry right now. Look again after the grace.
  const settling = settlingUntil(facts, now);
  if (settling) return { kind: "settling", recheckAt: settling };

  // 3. Someone else's move, from the closed list.
  const waiting = waitingReason(facts, now);
  if (waiting) return { kind: "ok", clause: "waiting", reason: waiting };

  // The saved files must be recovered first, and the queue has not reached
  // them in time. A continuation wake would only wait behind the same hold.
  if (facts.savedWorkRecovery) return { kind: "violation", reason: "saved_work_recovery_overdue", stale: false };

  if (stalledQueued) return { kind: "violation", reason: "queued_run_stalled", runId: stalledQueued.id, stale: false };

  if (issue.status === "blocked") {
    const blockedAt = issue.blockedTransitionAt ?? issue.updatedAt;
    const stale = now.getTime() - blockedAt.getTime() > STALE_BLOCK_MS;
    // An active recovery hold that is not a person's move (checked above)
    // names the block as a recovery outcome even when no activity says who.
    const recovery = facts.blockedBy === "system" || facts.activeRecoveryAction !== null;
    return { kind: "violation", reason: recovery ? "recovery_block" : "unknown_block", stale };
  }
  if (facts.interruption?.responsibility === "system" && facts.interruption.state === "failed" && facts.interruption.canRetry) {
    return { kind: "violation", reason: "retry_offered", stale: false };
  }
  return { kind: "violation", reason: "no_pending_path", stale: false };
}

/**
 * Fork: whether the sweep goes on with this held task, now or once a run or wake that is already there has ended. The verdict is the sweep's
 * own. A run that just ended is judged as at the end of its settling time, so that no card comes and goes meanwhile.
 */
export function goesOnByItself(facts: AssignedWorkFacts, now: Date = new Date()): boolean {
  if (!facts.activeRecoveryAction?.continuedBySweep) return false;
  const verdict = evaluateAssignedWork(facts, now);
  if (verdict.kind === "settling") return goesOnByItself(facts, verdict.recheckAt);
  if (verdict.kind === "ok") return verdict.clause !== "waiting" && !waitingReason(facts, now);
  return verdict.kind === "violation" && !verdict.stale;
}

/** The waits that name a pause. */
export type PauseWait = Extract<WaitingReason, "company_paused" | "agent_paused">;

/**
 * What a task that waits on a pause would be with the pause lifted. A pause
 * is a wait in the invariant, so the sweep never wakes a paused agent; but a
 * task that is stuck for another reason (a recovery block, no pending path)
 * stays stuck behind the pause. The report counts it apart from
 * `violationCount`. Only pause facts are lifted: the company's pause, a pause
 * hold on the task's tree, and an agent's pause (its `paused` status and the
 * lifecycle hold the pause wrote), when that is its only reason not to take
 * work. A missing, terminated, awaiting-setup or otherwise held agent still waits.
 * A pause also shows on the task as a Resume for a person; `unpausedInterruption`
 * is the task's interruption projected without the pause, when the caller
 * has it (omitted: the facts' own). Read-only: nothing acts on this verdict.
 */
export function violationBehindPause(facts: AssignedWorkFacts, verdict: AssignedWorkVerdict, now: Date = new Date(),
  unpausedInterruption?: AssignedWorkFacts["interruption"]):
  { pause: PauseWait; verdict: Extract<AssignedWorkVerdict, { kind: "violation" }> } | null {
  const lifted = verdictWithPauseLifted(facts, verdict, now, unpausedInterruption);
  if (!lifted || lifted.verdict.kind !== "violation" || lifted.verdict.stale) return null;
  return { pause: lifted.pause, verdict: lifted.verdict };
}

/** For a pause wait, the verdict with only the pause lifted (as in
 * `violationBehindPause`), whatever its kind; null when no pause explains the
 * wait. Read-only. */
export function verdictWithPauseLifted(facts: AssignedWorkFacts, verdict: AssignedWorkVerdict, now: Date = new Date(),
  unpausedInterruption?: AssignedWorkFacts["interruption"]):
  { pause: PauseWait; verdict: AssignedWorkVerdict; facts: AssignedWorkFacts } | null {
  const pause = liftablePause(facts, verdict);
  if (!pause) return null;
  const agent = facts.agent && agentHeldByPause(facts.agent)
    ? { ...facts.agent, invokable: facts.agent.invokableUnpaused ?? true } : facts.agent;
  const interruption = unpausedInterruption === undefined ? facts.interruption : unpausedInterruption;
  const lifted = { ...facts, companyPaused: false, companyEmergencyStopped: false, pauseHold: false, agent, interruption };
  return { pause, verdict: evaluateAssignedWork(lifted, now), facts: lifted };
}

/**
 * A blocked task that began as a chat message reads as `conversation`, the
 * person's next message, before its block is read: a block whose unblock
 * owner is the board, or a failed last run whose Retry only the system acts
 * on, is never seen. For a blocked conversation wait, the verdict with the
 * conversation lifted, whatever its kind; null for any other verdict. Only
 * the report reads it: the sweep never acts on it.
 */
export function verdictWithConversationLifted(facts: AssignedWorkFacts, verdict: AssignedWorkVerdict,
  now: Date = new Date()): AssignedWorkVerdict | null {
  if (verdict.kind !== "ok" || verdict.clause !== "waiting" || verdict.reason !== "conversation") return null;
  if (facts.issue.status !== "blocked") return null;
  return evaluateAssignedWork({ ...facts, issue: { ...facts.issue, isConversation: false } }, now);
}

/** The task's interruption is a system failure that offers a Retry only the system acts on. */
export function failedBySystem(facts: AssignedWorkFacts): boolean {
  return facts.interruption?.responsibility === "system" && facts.interruption.state === "failed" && facts.interruption.canRetry;
}

/** Waits whose next move is the board's. */
const BOARD_WAITS: ReadonlySet<WaitingReason> = new Set<WaitingReason>(["board_confirmation", "board_response"]);

/**
 * Whether the board holds the task: an active recovery action the board owns,
 * whatever its kind or cause and whatever the task's status, that the sweep
 * does not continue by itself; or, for a wait, a move that is the board's (a
 * confirmation, a response, or a declared block whose unblock owner is the
 * board; not a person's own stop or a dependency).
 * Read only by the report.
 */
export function heldForBoard(facts: AssignedWorkFacts, verdict: AssignedWorkVerdict): boolean {
  const hold = facts.activeRecoveryAction;
  if (hold && hold.ownerType === "board" && !hold.continuedBySweep) return true;
  if (verdict.kind !== "ok" || verdict.clause !== "waiting") return false;
  // A block names the board as its unblock owner only when the invariant reads
  // it so; a person's own stop or a dependency is not the board's move, even
  // when an earlier run's handoff still shows the task's Unblock.
  return BOARD_WAITS.has(verdict.reason) || (verdict.reason === "assignee_declared_block"
    && facts.issue.status === "blocked" && facts.issue.unblockOwner === "board" && facts.blockedBy !== "user");
}

/** For a pause wait, the pause that holds the task: the company's pause, or
 * else a pause hold or the agent's `paused` status. A company pause can show
 * as `agent_paused` too, through the Resume the task offers a person. */
export function liftablePause(facts: AssignedWorkFacts, verdict: AssignedWorkVerdict): PauseWait | null {
  if (verdict.kind !== "ok" || verdict.clause !== "waiting") return null;
  if (verdict.reason !== "company_paused" && verdict.reason !== "agent_paused") return null;
  // Lifting STOP in a report cannot put back the starts it cancelled.
  if (facts.companyEmergencyStopped && facts.issue.status !== "blocked" && facts.latestRun?.status === "cancelled") return null;
  if (facts.companyPaused) return "company_paused";
  return facts.pauseHold || (facts.agent !== null && agentHeldByPause(facts.agent)) ? "agent_paused" : null;
}

function agentHeldByPause(agent: NonNullable<AssignedWorkFacts["agent"]>): boolean {
  return agent.status === "paused" || agent.invokableUnpaused !== undefined;
}

function pendingIntent(facts: AssignedWorkFacts, now: Date, queuedRunStalled = false): PendingIntent | null {
  if (facts.pendingWakes > 0) return "queued_wake";
  if (facts.activeRuns.some(run => run.status === "scheduled_retry")) return "scheduled_retry";
  if (facts.nativeRecoveryPending) return "native_recovery";
  if (facts.sessionGoal === "active") return "session_goal";
  // Fork: such a check was booked for something else. It stays booked, and the cut turn goes on as on a task without one.
  if (facts.issue.monitorNextCheckAt && facts.issue.monitorNextCheckAt.getTime() > now.getTime() && !facts.issue.monitorOlderThanCut) return "scheduled_monitor";
  if (facts.savedWorkRecovery && savedWorkRecoveryPending(facts.savedWorkRecovery, now)) return "saved_work_recovery";
  const interruption = facts.interruption;
  if (interruption?.responsibility === "system") {
    if (interruption.state === "working" && !queuedRunStalled && !(facts.latestRun?.finishedAt
      && now.getTime() - facts.latestRun.finishedAt.getTime() > SYSTEM_RECOVERY_WORKING_BOUND_MS)) return "system_recovery_working";
    if (interruption.state === "retry_scheduled" && interruption.nextRetryAt
      && Date.parse(interruption.nextRetryAt) > now.getTime()) return "scheduled_retry";
  }
  return null;
}

/** The owners of three specific events act on them first: a run's failure
 * path schedules its retry when the run ends, the stranded sweep dispatches a
 * new assignment, the dependency wake follows a resolved blocker. Each grants
 * SETTLING_GRACE_MS from its own event; routine touches (comments, reads,
 * labels) never count. A held controller lease can extend the run's window,
 * but never past SETTLING_MAX_MS after the run ended.
 * Fork: a task can also be assigned, or handed over, long after it was
 * created. Until its assignee runs it, it has the short wait of
 * `assignerWakeDueBy`, once for each assignment. */
function settlingUntil(facts: AssignedWorkFacts, now: Date): Date | null {
  const run = facts.latestRun;
  const candidates: number[] = [];
  if (facts.issue.status !== "blocked") candidates.push(companyResumeGraceUntil(facts.companyResumedAt, facts.issue.createdAt));
  if (run?.finishedAt) {
    const ended = run.finishedAt.getTime();
    candidates.push(ended + SETTLING_GRACE_MS);
    if (run.settlingUntil) candidates.push(Math.min(run.settlingUntil.getTime(), ended + SETTLING_MAX_MS));
  }
  // A task that never ran: its assignment was just created.
  if (!run && facts.issue.createdAt) candidates.push(facts.issue.createdAt.getTime() + SETTLING_GRACE_MS);
  if (facts.issue.assignerWakeDueBy) candidates.push(facts.issue.assignerWakeDueBy.getTime());
  if (facts.lastBlockerResolvedAt) candidates.push(facts.lastBlockerResolvedAt.getTime() + SETTLING_GRACE_MS);
  if (!candidates.length) return null;
  const until = Math.max(...candidates);
  return until > now.getTime() ? new Date(until) : null;
}

function waitingReason(facts: AssignedWorkFacts, now: Date): WaitingReason | null {
  const { issue, interruption } = facts;
  if (interruption?.responsibility === "user" && interruption.state === "waiting_for_user" && interruption.userAction) {
    const mapped = PERSON_ACTIONS[interruption.userAction];
    if (mapped) return mapped;
  }
  if (facts.pendingInteractions > 0) return "question";
  if (facts.pendingApprovals > 0) return "approval";
  if (facts.openBlockers > 0 || facts.openChildren > 0) return "dependency";
  if (facts.reviewPending) return "review";
  if (facts.budgetStop) return "budget";
  if (facts.companyPaused) return "company_paused";
  if (facts.pauseHold || !facts.agent || !facts.agent.invokable) return "agent_paused";
  if (facts.sessionGoal === "paused") return "user_stop";
  if (facts.latestRun?.operatorStopped) return "user_stop";
  const action = facts.activeRecoveryAction;
  if (action) {
    const mapped = WAITING_RECOVERY_CAUSES[action.cause];
    if (mapped) return mapped;
    if (PROVIDER_LIMIT_CAUSES.has(action.cause) && action.resumeAt && action.resumeAt.getTime() > now.getTime()) {
      return "provider_limit";
    }
  }
  if (facts.latestRun?.boardResponseWaiting) return "board_response";
  if (issue.isConversation) return "conversation";
  if (issue.awaitingFirstMessage) return "awaiting_first_message";
  if (issue.status === "blocked") {
    if (facts.blockedBy === "user") return "user_stop";
    const owner = issue.unblockOwner;
    const declaredForSomeoneElse = owner !== null
      && !(typeof owner === "object" && "agentId" in owner && owner.agentId === issue.assigneeAgentId);
    if (declaredForSomeoneElse || facts.blockedBy === "assignee") return "assignee_declared_block";
  }
  return null;
}

/** Spacing and cap for automatic continuations of one task. `recent` are the
 * times of its earlier started automatic continuations and `spacedBy` includes
 * refused attempts too. At most CONTINUATION_CAP per rolling hour apply to both
 * started and total attempts so repeated refusals cannot loop unboundedly.
 * Below the cap the spacing doubles with each attempt in the hour, 2, 4, 8 and
 * then 15 minutes at most. At the cap the next one waits until the oldest
 * leaves the hour. */
export function continuationAllowance(recent: Date[], now: Date = new Date(), spacedBy: Date[] = recent):
  { allowed: true } | { allowed: false; retryAt: Date; capped: boolean } {
  const windowed = (dates: Date[]) => dates.filter(at => at.getTime() > now.getTime() - CONTINUATION_CAP_WINDOW_MS)
    .sort((a, b) => b.getTime() - a.getTime());
  const inWindow = windowed(recent);
  if (inWindow.length >= CONTINUATION_CAP) {
    const oldest = inWindow[CONTINUATION_CAP - 1];
    return { allowed: false, capped: true, retryAt: new Date(oldest.getTime() + CONTINUATION_CAP_WINDOW_MS) };
  }
  const spacingWindow = windowed(spacedBy);
  if (spacingWindow.length >= CONTINUATION_CAP) {
    const oldest = spacingWindow[CONTINUATION_CAP - 1];
    return { allowed: false, capped: true, retryAt: new Date(oldest.getTime() + CONTINUATION_CAP_WINDOW_MS) };
  }
  if (spacingWindow.length > 0) {
    const spacing = Math.min(CONTINUATION_MAX_BACKOFF_MS, CONTINUATION_BASE_BACKOFF_MS * 2 ** (spacingWindow.length - 1));
    const next = spacingWindow[0].getTime() + spacing;
    if (next > now.getTime()) return { allowed: false, capped: false, retryAt: new Date(next) };
  }
  return { allowed: true };
}

/** Activity text while a continuation is being admitted, and when admission refused it. */
export const CONTINUATION_PENDING_MESSAGE = "Starting this task again automatically after an interruption.";
/** Fork: the same when the task's last run, if it had one, was not its assignee's: no interruption is known. */
export const FIRST_START_PENDING_MESSAGE = "Starting this task automatically.";
export const FIRST_START_MESSAGE = "Started automatically. Nothing was running or scheduled, so Paperclip queued the task for its agent.";
export const FIRST_START_REFUSED_MESSAGE =
  "Paperclip tried to start this task automatically, but it could not start yet. It will try again shortly.";
export const CONTINUATION_REVIEW_MESSAGE =
  "Returned to review automatically after an interruption. Nothing needed you, so the review picks up where it stopped.";
export const CONTINUATION_REFUSED_MESSAGE =
  "Paperclip tried to continue this task automatically, but it could not start yet. It will try again shortly.";
export const CONTINUATION_REFUSED_AGAIN_MESSAGE =
  "Paperclip still could not start this task. It will keep trying, less often each time, and right away when something on the task changes.";

/** Plain-language activity text for an admitted continuation. No codes, no ids. */
export function continuationActivityMessage(reason: ViolationReason): string {
  switch (reason) {
    case "native_run_stalled":
    case "run_owner_gone":
      return "Continued automatically: the server running this task stopped, so Paperclip queued it again.";
    case "recovery_block":
    case "unknown_block":
      return "Continued automatically after an interruption. Nothing needed you, so Paperclip queued the task again.";
    case "retry_offered":
      return "Continued automatically after an interruption. Paperclip queued the task again, so you don't need to press Retry.";
    case "blocked_with_live_run":
      return "No longer blocked: this task is already queued to continue, so nothing needs you.";
    case "saved_work_recovery_overdue":
      return "Paperclip started recovering this task's saved files. The task continues once they are recovered.";
    case "queued_run_stalled":
      return "Continued automatically: this task had waited over an hour to start while its agent started other work, so Paperclip queued it again.";
    default:
      return "Continued automatically after an interruption. Nothing was running or scheduled, so Paperclip queued the task again.";
  }
}
