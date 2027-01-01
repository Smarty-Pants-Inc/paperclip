// Fork: a turn that makes no provider progress for its limit is stalled. A tool call that never returns keeps its run
// `running` for ever, and the task's messages wait behind it. The watchdog stops the turn, never the conversation:
//
// 1. Interrupt. A live Pi turn is interrupted as a person's Stop interrupts it, so the run ends through its own result
//    and saves its session. The work is unfinished: the status decision that ends the run keeps the task open and owes
//    the next run in the same transaction. It goes on in the same conversation, with the messages that waited.
// 2. Hold. A turn that did not settle, or a provider without that interrupt, is cancelled, and the task gets a hold with
//    the conversation's saved point (kept-restart-source.fork.ts). No run starts by itself. One message goes on from it.
//
// A second stall in a row starts no further run either, and neither does any other chain of automatic runs that only stalls
// keep alive (stalledTurnHold). Everything the stop knows is on the run (`stallTurnStop`), so a server that starts later
// goes on from there.
import { and, asc, desc, eq, gt, inArray, isNull, ne, or, sql } from "drizzle-orm";
import { agentTaskSessions, agentWakeupRequests, authUsers, heartbeatRunEvents, heartbeatRuns, heartbeatRunWatchdogDecisions, issueComments, issueRecoveryActions, issues,
  issueThreadInteractions, nativeRunFinalizations, statusDecisions, afterTransactionCommit, type Db } from "@paperclipai/db";
import { readStalledTurnProgress, stalledTurnDueAt, type StalledTurnLimits, type StopStalledRun } from "../modules/active-run-watchdog/index.js";
import { conflict } from "../errors.js";
import { logger } from "../middleware/logger.js";
import { logActivity, logActivityAfterCommit, publishActivity, type ActivityPublication } from "./activity-log.js";
import { crossProcessWorkEnabled } from "./cross-process-work.js";
import { executionRetryAccounting, type ExecutionRetryAccounting } from "./execution-recovery-attempt.js";
import { getExecutionBlocker } from "./execution-blocker.js";
import { appendHeartbeatRunEvent } from "./heartbeat-run-events.js";
import { notifyDeferredWakesForIssue } from "./deferred-execution-notifications.js";
import { nativeRunHeldByLivePeerUntil } from "./heartbeat/recovery-run-ownership.js";
import type { CancelRunOptions } from "./heartbeat/run-control.js";
import { isHeartbeatRunTerminalStatus } from "./heartbeat/terminal-status.js";
import { issueRecoveryActionService } from "./issue-recovery-actions.js";
import { turnHasPendingRuntimeRequest } from "./native-runtime/runtime-request-resolution-authority.js";
import { activeNativeExecutionRunIds } from "./native-runtime/native-active-runs.js";
import { leftInStalledStop, pinStalledConversation, RUN_STALLED_CODE, STALL_HOLD_CAUSES } from "./native-runtime/kept-restart-source.fork.js";
import { isFailedTurnContinuationRun } from "./native-runtime/native-failed-turn-continuation.js";
import type { NativeStatusDecision } from "./native-runtime/status-arbiter.js";
import type { NativeTaskSessionPublicationContext } from "./native-runtime/native-task-session-publication.js";
import { sharedAudienceSessionParams } from "./managed-ai-session-personal-use.js";
import { readUnreadSteeredMessages } from "./native-runtime/unread-steered-messages.js";
import type { NativeExecutionInput, PrpEvent, PrpStructuredRunResult } from "../vendor/paperclip-runner/index.js";
import { readRunCancellation, requestedRunCancellation, type RunCancellation } from "./run-cancellation.js";
import { returnSteeredToOwnReceipt, wakeCarrying, withoutEarlierRuns } from "./person-stop-before-turn.js";
import { processMayOwnRuns } from "./server-process-role.js";
import { isTransientLockContention, retryTransientLockContention } from "./transient-lock-contention.js";
import type { IssuePostCommitAction } from "./issues.js";

/** The task waits with its conversation saved: one message goes on in it. */
export const STALLED_CONVERSATION_KEPT = "stalled_conversation_kept";
/** The stop itself did not settle in any of its attempts: the board has to look at the run. */
export const STALLED_STOP_UNSETTLED = "stalled_stop_unsettled";

const INTERRUPT_TIMEOUT_MS = 10_000;
/** How long an interrupted turn has to end, from the interrupt or from the last thing the provider still did after it. */
const SETTLE_MS = 60_000;
/** The session's own close has bounds below this one. Before it, the Runner may first have to answer an interrupt (settleStalledNativeTurn). */
const RUNNER_SETTLE_MS = 60_000;
const CANCEL_ATTEMPTS = 3;
const CANCEL_RETRY_MS = 5 * 60_000;
/** How often one chain of automatic runs may go on after a stall, as after the tool-call limit. */
const MAX_STALL_CONTINUATIONS = 3;

type Tx = Parameters<Parameters<Db["transaction"]>[0]>[0];
type Run = typeof heartbeatRuns.$inferSelect;
type StallTurnStop = {
  /** The turn that was judged. Every later step is about this turn only. */
  turnId: string;
  requestedAt: string;
  lastProgressAt: string;
  limitMs: number;
  toolCallOpen: boolean;
  /** The task's previous run ended by a stall too, with nothing in between that resets the count. */
  secondInARow: boolean;
  interrupt?: { state: "sent" | "acknowledged" | "unconfirmed"; at: string };
  /** When the run was cancelled, at most CANCEL_ATTEMPTS times. */
  cancelAttempts?: string[];
  /** The last attempt failed. Until the next one the run goes on, and so does its result (stalledRunRefusesResult). */
  cancelFailedAt?: string;
  /** After the cancellation: whether the Runner's shutdown settled this turn. */
  settlement?: { settled: boolean; at: string };
  nextCheckAt: string;
};
type Claim = { kind: "none"; retryAt?: number } | { kind: "interrupt" | "cancel" | "unsettled"; run: Run; issueId: string; stop: StallTurnStop };

const record = (value: unknown): Record<string, unknown> => value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
const runScope = (companyId: string, runId: string) => and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId));
const prpTurnId = sql`${heartbeatRunEvents.payload} #>> '{prpEvent,turnId}'`;
const prpKind = sql`${heartbeatRunEvents.payload} #>> '{prpEvent,payload,kind}'`;
/**
 * A turn's event as proof: reported by a Runner of this run, in the run's own session, the binding under which the status
 * decision reads a turn too (status-decision-committer.ts). A restart can give the run another Runner, so the one that
 * opened the event's turn counts as well as the run's present one. Qualified by name: drizzle leaves the columns of a
 * one-table select unqualified, and inside the subqueries they would bind to the wrong rows.
 */
const provenByRunner = sql`(${heartbeatRunEvents.sourceEventId} is not null
  and ${heartbeatRunEvents.payload} #>> '{prpEvent,sourceKind}' = 'runner' and exists (select 1 from heartbeat_runs own
    where own.company_id = "heartbeat_run_events"."company_id" and own.id = "heartbeat_run_events"."run_id"
      and "heartbeat_run_events"."payload" #>> '{prpEvent,runId}' = own.id::text
      and "heartbeat_run_events"."payload" #>> '{prpEvent,normalizedSessionId}' = own.native_session_id::text
      and ("heartbeat_run_events"."source_instance_id" = own.runner_instance_id::text or exists (select 1 from heartbeat_run_events opened
        where opened.company_id = own.company_id and opened.run_id = own.id and opened.event_type in ('turn.started', 'turn.accepted')
          and opened.source_instance_id = "heartbeat_run_events"."source_instance_id" and opened.payload #>> '{prpEvent,sourceKind}' = 'runner'
          and opened.payload #>> '{prpEvent,normalizedSessionId}' = own.native_session_id::text
          and opened.payload #>> '{prpEvent,turnId}' = "heartbeat_run_events"."payload" #>> '{prpEvent,turnId}'))))`;

export function readStallTurnStop(resultJson: unknown): StallTurnStop | null {
  const stop = record(record(resultJson).stallTurnStop);
  return typeof stop.turnId === "string" ? stop as unknown as StallTurnStop : null;
}

function minutes(ms: number) {
  const total = Math.max(1, Math.round(ms / 60_000));
  if (total < 120) return `${total} min`;
  return `${Math.floor(total / 60)} h` + (total % 60 ? ` ${total % 60} min` : "");
}

// Another Stop, Pause or cancellation of this run: the stall is left to it.
const OTHER_STOPS = ["personStop", "personStopHeld", "pauseTurnStop", "pauseTurnRequest", "treeHoldTurnStop", "reassignmentStopRequested",
  "operatorInterrupted", "cancelledByActorType", "budgetAdmissionStop"] as const;
function hasOtherStop(resultJson: unknown): boolean {
  const result = record(resultJson);
  if (OTHER_STOPS.some(mark => result[mark] != null && result[mark] !== false)) return true;
  return ["startupCancellation", "executionCancellation", "nativeCancellation"].some(mark => result[mark] != null)
    && record(result.startupCancellation).errorCode !== RUN_STALLED_CODE;
}

/** Why a result comes too late for this run: the watchdog cancelled it as stalled, or its cancellation is under way. The stop
 * has won then. A result next to a cancelled run would keep every later message of the task waiting for a run that both
 * succeeded and was stopped. A person's Stop meanwhile changes nothing: the recorded cancellation still ends the run. After an
 * attempt that failed the turn can still end by itself, and its result counts. Read it under the run's lock. */
export function stalledRunRefusesResult(run: Pick<Run, "status" | "errorCode" | "resultJson">): "cancelled" | "stop_pending" | null {
  if (run.status === "cancelled" && run.errorCode === RUN_STALLED_CODE) return "cancelled";
  const stop = readStallTurnStop(run.resultJson);
  return run.status === "running" && stop?.cancelAttempts?.length && !stop.cancelFailedAt ? "stop_pending" : null;
}

/**
 * The turn ended because the stall's interrupt ended it: the run carries the stall's mark for this turn, no result was
 * proposed before the interrupt, and the provider either acknowledged it or failed. The provider reports an interrupted
 * turn as completed, and its short last reply as a finished result, so a completed turn needs the acknowledgement. A
 * frozen provider acknowledges nothing: its driver gives up on the interrupt and fails the turn, or the whole run fails.
 * Such an end counts only with the Runner's own record that it sent this interrupt to this very turn: the mark is written
 * before that, and a turn or a run that fails for a reason of its own, as in a provider's outage, is no stall. Each of
 * these facts must come from this run's own Runner and session (provenByRunner).
 * A person's Stop or a Pause of the same turn owns its end instead.
 */
export async function endedByStallInterrupt(db: Pick<Db, "select">, run: Pick<Run, "id" | "companyId" | "status" | "resultJson">): Promise<(StallTurnStop & { completedEventId: string | null }) | null> {
  const stop = readStallTurnStop(run.resultJson);
  if (!stop?.interrupt || hasOtherStop(run.resultJson)) return null;
  const own = and(eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.id));
  const facts = await db.select({ seq: heartbeatRunEvents.seq, type: heartbeatRunEvents.eventType, sourceEventId: heartbeatRunEvents.sourceEventId }).from(heartbeatRunEvents)
    .where(and(own, or(
      and(sql`${prpTurnId} = ${stop.turnId}`, provenByRunner, or(
        and(eq(heartbeatRunEvents.eventType, "item.completed"), sql`${prpKind} = 'interrupt_acknowledgement'`,
          sql`${heartbeatRunEvents.payload} #>> '{prpEvent,payload,status}' = 'acknowledged'`),
        inArray(heartbeatRunEvents.eventType, ["turn.completed", "turn.failed", "turn.cancelled", "turn.interrupted"]))),
      and(eq(heartbeatRunEvents.eventType, "harness.diagnostic"), sql`${heartbeatRunEvents.payload} #>> '{prpEvent,payload,code}' = 'provider_interrupt_requested'`,
        sql`${heartbeatRunEvents.payload} #>> '{prpEvent,payload,providerTurnId}' = ${stop.turnId}`, provenByRunner),
      inArray(heartbeatRunEvents.eventType, ["run.result.proposed", "run.result.rejected", "run.result.accepted"])))).orderBy(heartbeatRunEvents.seq);
  const acknowledged = facts.find(fact => fact.type === "item.completed"), sent = facts.find(fact => fact.type === "harness.diagnostic");
  const ends = facts.filter(fact => fact.type.startsWith("turn."));
  const failed = !ends.some(fact => fact.type === "turn.completed") && (ends.length > 0 || run.status === "failed");
  // A failing turn gets a result of its own just before its end, so without an acknowledgement the interrupt itself decides.
  const interrupted = acknowledged ?? (failed && !ends.some(fact => sent && fact.seq < sent.seq) ? sent : undefined);
  if (!interrupted) return null;
  const before = facts.findLast(fact => fact.type.startsWith("run.result.") && fact.seq < interrupted.seq);
  if (before && before.type !== "run.result.rejected") return null;
  const completed = ends.find(fact => fact.type === "turn.completed");
  return { ...stop, completedEventId: completed?.sourceEventId ?? null };
}

/** A controller attached the session of a run that had done provider work before: its stall clock starts anew. */
export async function recordSessionAttachedAgain(db: Db, binding: { companyId: string; agentId: string; runId: string }): Promise<void> {
  const [worked] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, binding.companyId),
    eq(heartbeatRunEvents.runId, binding.runId), sql`${heartbeatRunEvents.sourceEventId} is not null`)).limit(1);
  if (worked) await appendHeartbeatRunEvent(db, { companyId: binding.companyId, runId: binding.runId, agentId: binding.agentId,
    eventType: "native.session_attached", stream: "system", level: "info", message: "The session is attached again", payload: {} });
}

/**
 * Whether this is the second stall in a row. The task's previous run ended by a stall's interrupt, or an earlier turn of
 * this same run did, and since then no person wrote, and this turn itself reached no saved point. The point that the
 * interrupt itself commits belongs to the previous run, so it does not count: otherwise the task could stall and resume for ever.
 */
async function isSecondStallInARow(tx: Tx, run: Run, issueId: string, turnId: string): Promise<boolean> {
  const [previous] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, run.companyId),
    eq(heartbeatRuns.nativeIssueId, issueId), ne(heartbeatRuns.id, run.id), sql`${heartbeatRuns.startedAt} is not null`,
    sql`(${heartbeatRuns.createdAt}, ${heartbeatRuns.id}) < (select newer.created_at, newer.id from heartbeat_runs newer where newer.company_id = ${run.companyId} and newer.id = ${run.id})`,
  )).orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  const stall = await endedByStallInterrupt(tx, run) ?? (previous?.agentId === run.agentId && await endedByStallInterrupt(tx, previous));
  if (!stall || await personWroteSince(tx, run.companyId, issueId, new Date(stall.requestedAt))) return false;
  // Both numbers are this run's own event sequence.
  const saved = record(run.runnerProfileJson?.sessionCheckpoint);
  const cursor = record(saved.identity).runId === run.id ? Number(saved.cursor ?? 0) : 0;
  const [accepted] = await tx.select({ sourceSeq: sql<number>`(${heartbeatRunEvents.payload} #>> '{prpEvent,sourceSeq}')::float8` }).from(heartbeatRunEvents)
    .where(and(eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.id),
      inArray(heartbeatRunEvents.eventType, ["turn.started", "turn.accepted"]), sql`${prpTurnId} = ${turnId}`))
    .orderBy(desc(heartbeatRunEvents.seq)).limit(1);
  return !(accepted && Number.isFinite(cursor) && cursor > accepted.sourceSeq);
}

async function personWroteSince(db: Pick<Db, "select">, companyId: string, issueId: string, since: Date): Promise<boolean> {
  const [message] = await db.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, companyId),
    eq(issueComments.issueId, issueId), eq(issueComments.authorType, "user"), isNull(issueComments.deletedAt),
    gt(issueComments.createdAt, since))).limit(1);
  return message !== undefined;
}

const stoppedReason = (stop: StallTurnStop) => `Paperclip stopped this run: its turn made no progress for ${quietFor(stop)}.`;

/**
 * Decide and record the next step under the task's and the run's row locks. Everything that can overtake the stop (an
 * event, a result, a person's Stop, a decision of the board) is read in statements after the run's lock is held: a
 * subquery of the locking statement would still see the state from before the wait.
 */
async function claimStalledTurn(db: Db, companyId: string, runId: string, limits: StalledTurnLimits, enabled: (tx: Tx) => Promise<boolean>): Promise<Claim> {
  const [found] = await db.select({ issueId: heartbeatRuns.nativeIssueId }).from(heartbeatRuns).where(runScope(companyId, runId));
  const issueId = found?.issueId;
  if (!issueId) return { kind: "none" };
  const { runCancellationFenceSql } = await import("./heartbeat/run-control.js");
  return db.transaction(async (tx): Promise<Claim> => {
    // The order of every Stop: the task, then the run.
    await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))).for("no key update");
    await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(runScope(companyId, runId)).for("no key update");
    const [run] = await tx.select().from(heartbeatRuns).where(runScope(companyId, runId));
    const [issue] = await tx.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    const [clock] = await tx.execute<{ now: Date }>(sql`select clock_timestamp() as now`);
    const now = new Date(clock!.now).getTime();
    if (!run || run.status !== "running" || run.runtimeMode !== "native" || hasOtherStop(run.resultJson)) return { kind: "none" };
    if (!issue || issue.assigneeAgentId !== run.agentId || issue.assigneeUserId || issue.hiddenAt || !["todo", "in_progress"].includes(issue.status)
      || (issue.conversationAgentId && !limits.agentChat)) return { kind: "none" };
    const [decision] = await tx.select({ decision: heartbeatRunWatchdogDecisions.decision, until: heartbeatRunWatchdogDecisions.snoozedUntil })
      .from(heartbeatRunWatchdogDecisions).where(and(eq(heartbeatRunWatchdogDecisions.companyId, companyId), eq(heartbeatRunWatchdogDecisions.runId, runId),
        or(eq(heartbeatRunWatchdogDecisions.decision, "dismissed_false_positive"), and(inArray(heartbeatRunWatchdogDecisions.decision, ["snooze", "continue"]),
          sql`${heartbeatRunWatchdogDecisions.snoozedUntil} > clock_timestamp()`)))).orderBy(desc(heartbeatRunWatchdogDecisions.createdAt)).limit(1);
    if (decision) return { kind: "none", ...(decision.until ? { retryAt: decision.until.getTime() } : {}) };
    // A turn that waits for a person's answer is quiet on purpose.
    const [asked] = await tx.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions).where(and(
      eq(issueThreadInteractions.companyId, companyId), eq(issueThreadInteractions.issueId, issueId),
      eq(issueThreadInteractions.sourceRunId, runId), eq(issueThreadInteractions.status, "pending"))).limit(1);
    if (asked) return { kind: "none" };
    const progress = await readStalledTurnProgress(tx, companyId, runId);
    if (!progress || (progress.turnId && await turnHasPendingRuntimeRequest(tx, companyId, runId, progress.turnId)))
      return { kind: "none" };

    const save = async (kind: "interrupt" | "cancel" | "unsettled", stop: StallTurnStop): Promise<Claim> => {
      // The cancellation's own fence is written with this decision, under the same locks. The cancellation only finishes
      // it, so nothing that lands between the two finds a run whose stop is decided and not yet recorded.
      const base = kind === "cancel" ? runCancellationFenceSql({ cancellation: requestedRunCancellation({}, stoppedReason(stop)),
        errorCode: RUN_STALLED_CODE, preserveCancellation: true }) : sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb)`;
      const [marked] = await tx.update(heartbeatRuns).set({ resultJson: sql`${base} || ${JSON.stringify({ stallTurnStop: stop })}::jsonb` }).where(and(runScope(companyId, runId),
        eq(heartbeatRuns.status, "running"))).returning();
      if (!marked) return { kind: "none" };
      // The hold is there before the run is cancelled: from then on no other path starts a run for this task by itself.
      // It promises nothing until the Runner's stop is proven, so a restart in between leaves a true one.
      if (kind !== "interrupt") await holdStalledTask(tx, marked, issueId, kind === "unsettled"
        ? `A turn made no progress for ${quietFor(stop)}, and Paperclip could not stop its run in ${CANCEL_ATTEMPTS} attempts. Open the run and stop it, or stop its environment.`
        : `Paperclip is stopping a run whose turn made no progress for ${quietFor(stop)}. If this stays, open the run and check that it stopped.`);
      return { kind, run: marked, issueId, stop };
    };
    const at = (ms: number) => new Date(ms).toISOString();
    const cancel = (stop: StallTurnStop) => save("cancel", { ...stop, cancelFailedAt: undefined, cancelAttempts: [...stop.cancelAttempts ?? [], at(now)], nextCheckAt: at(now + CANCEL_RETRY_MS) });

    const saved = readStallTurnStop(run.resultJson);
    if (saved && (progress.turnId === null || progress.turnId === saved.turnId)) {
      const attempts = saved.cancelAttempts ?? [];
      if (attempts.length > 0) {
        const retryAt = Date.parse(attempts.at(-1)!) + CANCEL_RETRY_MS;
        if (now < retryAt) return { kind: "none", retryAt };
        if (attempts.length < CANCEL_ATTEMPTS) return cancel(saved);
        return save("unsettled", { ...saved, nextCheckAt: at(now + 24 * 60 * 60_000) });
      }
      // The turn has ended: the run's own finalization is at work, and it has its own bounds.
      if (progress.turnId === null) return { kind: "none", retryAt: now + SETTLE_MS };
      const [worked] = await tx.select({ at: heartbeatRunEvents.createdAt }).from(heartbeatRunEvents).where(and(
        eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId), sql`(${heartbeatRunEvents.sourceEventId} is not null or ${heartbeatRunEvents.eventType} = 'native.session_attached')`,
        sql`coalesce(${prpKind}, '') not in ('steering_acknowledgement', 'interrupt_acknowledgement')`,
        sql`coalesce(${heartbeatRunEvents.payload} #>> '{prpEvent,payload,code}', '') <> 'provider_interrupt_requested'`))
        .orderBy(desc(heartbeatRunEvents.seq)).limit(1);
      const settledBy = Math.max(Date.parse(saved.interrupt?.at ?? saved.requestedAt), worked?.at.getTime() ?? 0) + SETTLE_MS;
      return now < settledBy ? { kind: "none", retryAt: settledBy } : cancel(saved);
    }
    if (!progress.turnId) return { kind: "none" };
    if (progress.toolCallOpen) {
      const { unloggedCommandOutput } = await import("./native-runtime/native-session-executor.js");
      const output = unloggedCommandOutput({ companyId, runId }, progress.turnId);
      if (output && output > progress.lastProgressAt) progress.lastProgressAt = output;
    }
    const dueAt = stalledTurnDueAt(progress, limits);
    if (dueAt === null) return { kind: "none" };
    if (now < dueAt) return { kind: "none", retryAt: dueAt };
    // Read here, under both locks: the switch can go off while this waits for them. Look again soon, it can go on again at any time.
    const on = await tx.transaction(enabled).catch((error: unknown) => {
      logger.warn({ runId, errorName: stallErrorName(error) }, "stalled turn: the switch could not be read");
      return false;
    });
    if (!on) return { kind: "none", retryAt: now + SETTLE_MS };
    const stop: StallTurnStop = { turnId: progress.turnId, requestedAt: at(now), lastProgressAt: progress.lastProgressAt.toISOString(),
      limitMs: progress.toolCallOpen ? limits.toolCallMs : limits.turnMs, toolCallOpen: progress.toolCallOpen,
      secondInARow: await isSecondStallInARow(tx, run, issueId, progress.turnId), nextCheckAt: at(now + SETTLE_MS) };
    const pi = record(record(run.runnerProfileJson?.nativeExecutionInput).provider).kind === "pi_rpc";
    return pi ? save("interrupt", { ...stop, interrupt: { state: "sent", at: at(now) } }) : cancel(stop);
  });
}

/** How long the turn was quiet for its limit. A tool that hangs looks the same as one that works on in silence, so the text says what counted. */
const quietFor = (stop: StallTurnStop) => `${minutes(stop.limitMs)}${stop.toolCallOpen ? " (a tool call without any reported output for that long counts as stalled)" : ""}`;

/** The person whose conversation a run is: the one it was launched for. An accepted steer from someone else moves the run's
 * responsible user, and never this record. */
export async function personOfRun(db: Pick<Db, "select">, run: Pick<Run, "contextSnapshot">): Promise<{ id: string; name: string } | null> {
  const id = record(run.contextSnapshot?.paperclipSecretIdentity).responsibleUserId;
  if (typeof id !== "string" || !id) return null;
  const [user] = await db.select({ name: authUsers.name }).from(authUsers).where(eq(authUsers.id, id)).limit(1);
  return { id, name: user?.name?.trim() || "the person it was started for" };
}

/** The board's hold on the task, for this run. Another hold that already keeps the task from running stays as it is, also one
 * that names this run. An active recovery record that holds nothing makes room: it is closed with its text and evidence. */
async function holdStalledTask(tx: Tx, run: Run, issueId: string, nextAction: string) {
  const recovery = issueRecoveryActionService(tx as unknown as Db);
  const active = await recovery.getActiveForIssue(run.companyId, issueId);
  const own = active?.evidence?.runId === run.id && (STALL_HOLD_CAUSES as readonly string[]).includes(active.cause);
  if (active && !own && await getExecutionBlocker(tx as unknown as Db, run.companyId, issueId, { recoveryHoldOnly: true })) return;
  await recovery.upsertSourceScoped({ companyId: run.companyId, sourceIssueId: issueId, kind: "active_run_watchdog", ownerType: "board",
    returnOwnerAgentId: run.agentId, cause: STALLED_STOP_UNSETTLED, fingerprint: `stalled-turn:${run.id}`, evidence: { runId: run.id }, nextAction, wakePolicy: null,
    supersedeOnIdentityChange: !own });
}

type CancelRun = (runId: string, reason: string, options: CancelRunOptions) => Promise<{ status: string } | null | undefined>;

/** The watchdog's stop (StopStalledRun). Each step is recorded on the run before it is taken. `enabled` is the instance's
 * switch, read on the claim's own transaction: while it is off, or can't be read, no new stall is stopped. A stop that is
 * under way is still finished. */
export function createStalledTurnStop(db: Db, cancelRun: CancelRun, enabled: (tx: Tx) => Promise<boolean>): StopStalledRun {
  return async ({ companyId, runId, limits }) => {
    // Only the controller that runs the turn holds its live session. After a restart a healthy run waits, silent, until a
    // controller attaches it again: it is not interrupted, cancelled or held as a stall.
    const { beginStalledCancellation, holdsWatchedNativeSession } = await import("./native-runtime/native-session-executor.js");
    if (!processMayOwnRuns() || !activeNativeExecutionRunIds.has(runId) || !holdsWatchedNativeSession({ companyId, runId })) return { stopped: false };
    const claim = await claimStalledTurn(db, companyId, runId, limits, enabled);
    if (claim.kind === "none") return { stopped: false, ...(claim.retryAt ? { retryAt: claim.retryAt } : {}) };
    const { run, issueId, stop } = claim;
    const activity = (action: string, details: Record<string, unknown> = {}) => logActivity(db, { companyId, actorType: "system", actorId: "system",
      agentId: run.agentId, runId, action, entityType: "heartbeat_run", entityId: runId, details: { sourceIssueId: issueId, turnId: stop.turnId,
        lastProgressAt: stop.lastProgressAt, limitMs: stop.limitMs, toolCallOpen: stop.toolCallOpen, ...details } })
      .catch((error: unknown) => logger.warn({ runId, errorName: stallErrorName(error) }, "stalled turn: activity not saved"));
    if (claim.kind === "unsettled") {
      await activity("heartbeat.stalled_run_unsettled");
      logStalledStop(run, stop, "not_stopped");
      return { stopped: false };
    }
    if (claim.kind === "interrupt") {
      const { interruptNativeTurn } = await import("./native-runtime/native-session-executor.js");
      // The interrupt names the turn that was judged: a turn that ended meanwhile is not interrupted, and neither is the next one.
      const outcome = await interruptNativeTurn({ runId, reason: "person_stop", expectedTurnId: stop.turnId, timeoutMs: INTERRUPT_TIMEOUT_MS, forStall: true }).catch(() => null);
      const own = and(runScope(companyId, runId), sql`${heartbeatRuns.resultJson} #>> '{stallTurnStop,requestedAt}' = ${stop.requestedAt}`);
      if (outcome === "no_turn") {
        await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} - 'stallTurnStop'` }).where(own);
        return { stopped: false };
      }
      await db.update(heartbeatRuns).set({ resultJson: sql`jsonb_set(${heartbeatRuns.resultJson}, '{stallTurnStop,interrupt,state}',
        to_jsonb(${outcome ? "acknowledged" : "unconfirmed"}::text))` }).where(own);
      await activity("heartbeat.stalled_turn_interrupted", { acknowledged: outcome !== null });
      return { stopped: outcome !== null, retryAt: Date.parse(stop.nextCheckAt) };
    }
    const reason = stoppedReason(stop), session = beginStalledCancellation({ companyId, runId });
    const cancelled = await cancelRun(runId, reason, cancelOptions(runId, reason, stop)).catch((error: unknown) => {
      logger.warn({ runId, errorName: stallErrorName(error) }, "stalled run: the stop did not settle");
      return null;
    });
    if (cancelled?.status !== "cancelled") {
      session.giveUp();
      await db.update(heartbeatRuns).set({ resultJson: sql`jsonb_set(${heartbeatRuns.resultJson}, '{stallTurnStop,cancelFailedAt}', to_jsonb(${new Date().toISOString()}::text))` })
        .where(and(runScope(companyId, runId), eq(heartbeatRuns.status, "running"), sql`${heartbeatRuns.resultJson} ? 'stallTurnStop'`))
        .catch((error: unknown) => logger.warn({ runId, errorName: stallErrorName(error) }, "stalled run: its failed cancellation could not be noted"));
      return { stopped: false, retryAt: Date.parse(stop.nextCheckAt) };
    }
    // Cancelled is not stopped. Only the Runner's settled shutdown proves that nothing more is written to the conversation
    // and that the next run finds its saved state. The reported end of the turn proves neither: the Runner may still hang.
    const settled = await session.settle({ sessionId: run.nativeSessionId ?? "", turnId: stop.turnId, timeoutMs: RUNNER_SETTLE_MS })
      .catch((error: unknown) => {
        logger.warn({ runId, errorName: stallErrorName(error) }, "stalled run: its Runner's stop is not proven");
        return false;
      });
    await recordSettlement(db, { companyId, runId, issueId, settled, context: session.taskSession });
    // The executor still saves what the provider reported during the close, and pins the point when it is done. When it
    // is done already, or never will be, that falls to this step.
    if (!settled || !activeNativeExecutionRunIds.has(runId)) {
      await settleStalledHold(db, { companyId, runId });
      await tellOfStalledTurn(db, { companyId, runId });
    }
    await activity("heartbeat.stalled_run_stopped", { settled });
    return { stopped: true };
  };
}

const cancelOptions = (runId: string, reason: string, stop: StallTurnStop): CancelRunOptions => ({ errorCode: RUN_STALLED_CODE, expectedStatus: "running",
  finishRecordedStop: true, suppressImmediateRecovery: true, eventMessage: reason, eventPayload: { reason: RUN_STALLED_CODE, turnId: stop.turnId },
  onSettlementError: error => logger.warn({ runId, errorName: stallErrorName(error) }, "stalled run: cleanup after its stop failed") });

/**
 * Ends a run whose server went in the middle of this stop (leftInStalledStop). The restart recovery has proven that server
 * gone and holds no session of the run, so nothing can prove any more that the Runner stopped: the hold promises nothing.
 * False when the run could not be ended now.
 */
export async function finishLeftStalledStop(db: Db, cancelRun: (...input: Parameters<CancelRun>) => Promise<unknown>, input: { companyId: string; runId: string }): Promise<boolean> {
  const { companyId, runId } = input;
  try {
    const [run] = await db.select().from(heartbeatRuns).where(runScope(companyId, runId));
    const stop = readStallTurnStop(run?.resultJson);
    if (!run?.nativeIssueId || !stop || !leftInStalledStop(run)) return true;
    const reason = stoppedReason(stop);
    // Before the end of the run, whose release reads it.
    await recordSettlement(db, { companyId, runId, issueId: run.nativeIssueId, settled: false, context: undefined });
    // Across processes the cancellation itself waits until the old server is declared gone, so that is tried again until then.
    await cancelRun(runId, reason, { ...cancelOptions(runId, reason, stop), nativeAckWaitMs: 0,
      nativeStopRecovery: { exitedBeforeDispatch: !crossProcessWorkEnabled() } });
    const [now] = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(runScope(companyId, runId));
    return now?.status !== "running";
  } catch (error) {
    logger.warn({ runId, errorName: stallErrorName(error) }, "stalled run: the stop that its server left could not be finished");
    return false;
  }
}

/**
 * How the stop ended, and with a proven one the conversation of a task's first run, in one write: a server that goes
 * between the two would leave a proven stop with nothing to go on from. A conversation that can't be saved keeps back only
 * itself: the hold then says that there is no saved point.
 */
async function recordSettlement(db: Db, input: { companyId: string; runId: string; issueId: string; settled: boolean;
  context: NativeTaskSessionPublicationContext | undefined }): Promise<void> {
  const { companyId, runId, issueId, settled, context } = input;
  const save = (tx: Pick<Db, "update">) => tx.update(heartbeatRuns).set({ resultJson: sql`jsonb_set(${heartbeatRuns.resultJson}, '{stallTurnStop,settlement}',
    ${JSON.stringify({ settled, at: new Date().toISOString() })}::jsonb)` }).where(and(runScope(companyId, runId), sql`${heartbeatRuns.resultJson} ? 'stallTurnStop'`));
  // Its writes are short, so a lock that another writer holds is no reason to lose the conversation: all of it is tried again.
  const saved = settled && context?.taskKey === issueId && await retryTransientLockContention(() => db.transaction(async tx => {
    await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))).for("no key update");
    await save(tx);
    await saveStalledFirstConversation(tx, { companyId, runId, context });
    return true;
  })).catch((error: unknown) => {
    logger.warn({ runId, errorName: stallErrorName(error) }, "stalled run: its conversation could not be saved to its task");
    return false;
  });
  if (!saved) await save(db);
}

/** Provider errors can carry private input even in their name. Emit only fixed categories. */
export function stallErrorName(error: unknown): string {
  if (error instanceof TypeError) return "TypeError";
  if (error instanceof RangeError) return "RangeError";
  if (error instanceof SyntaxError) return "SyntaxError";
  return error instanceof Error ? "Error" : "UnknownError";
}

/** No provider-supplied names: even a syntactically valid tool name can contain command text. */
function logStalledStop(run: Pick<Run, "id" | "nativeIssueId">, stop: StallTurnStop,
  ended: "interrupted" | "failed" | "held_with_saved_point" | "held_without_saved_point" | "not_stopped"): void {
  logger.warn({ runId: run.id, issueId: run.nativeIssueId, ended, limit: stop.toolCallOpen ? "open_tool_call" : "turn", limitMinutes: stop.limitMs / 60_000,
    quietMinutes: Math.round((Date.parse(stop.requestedAt) - Date.parse(stop.lastProgressAt)) / 60_000), secondInARow: stop.secondInARow },
    "stalled turn stopped");
}

/** The same line for a turn that the interrupt ended. A cancelled run's line comes with its hold (settleStalledHold). */
export async function logInterruptedStall(db: Pick<Db, "select">, run: Pick<Run, "id" | "companyId" | "status" | "resultJson" | "nativeIssueId">): Promise<void> {
  const stop = run.status === "cancelled" ? null : await endedByStallInterrupt(db, run);
  if (stop) logStalledStop(run, stop, run.status === "failed" ? "failed" : "interrupted");
}

/** The provider's stop is not the end of the executor's writes. On the page server the
 * local set is empty: use the same lease and database clock as native recovery. Read
 * under the coordinator lock before settling; an unlocked read only schedules a check. */
export async function stalledRunPeerUntil(db: Pick<Db, "select">, companyId: string, runId: string): Promise<number | null> {
  const [row] = await db.select({ until: nativeRunHeldByLivePeerUntil() }).from(nativeRunFinalizations)
    .where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId)));
  return row?.until?.getTime() ?? null;
}

export async function stalledRunStillOwned(db: Pick<Db, "select">, companyId: string, runId: string) {
  return activeNativeExecutionRunIds.has(runId) || await stalledRunPeerUntil(db, companyId, runId) !== null;
}

/**
 * A run that the stall's stop cancelled has ended, whoever wrote its end. Its coordinator closes, and messages that were
 * steered into the turn and never read wait again. Once the stop is proven and the run's executor is done, the hold pins
 * the conversation's saved point and says whose message goes on from it: an event that lands after the pin would undo
 * it. Without that proof the hold stays the board's, with no point and no promise. Every step is safe to repeat, and a
 * hold that a message has already settled is left alone. A run that ended in any other way before its stop was done keeps
 * no hold.
 */
export async function settleStalledHold(db: Db, input: { companyId: string; runId: string }): Promise<void> {
  const { companyId, runId } = input;
  const [found] = await db.select({ issueId: heartbeatRuns.nativeIssueId, errorCode: heartbeatRuns.errorCode, status: heartbeatRuns.status })
    .from(heartbeatRuns).where(runScope(companyId, runId));
  if (!found?.issueId) return;
  const issueId = found.issueId;
  if (found.errorCode !== RUN_STALLED_CODE) {
    if (isHeartbeatRunTerminalStatus(found.status)) await withdrawStalledHold(db, { companyId, runId, issueId });
    return;
  }
  const unread = await readUnreadSteeredMessages(db, { companyId, runId, issueId });
  await retryTransientLockContention(() => db.transaction(async tx => {
    // A frozen Runner's executor can still be recording a pre-result failure: like it, take the task
    // before the coordinator. A result finalizer takes them in reverse, and other writers take the run before the coordinator.
    // So never wait for either row with a lock in hand: release them all and start the transaction over.
    await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))).for("no key update");
    const [coordinator] = await tx.select().from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.companyId, companyId),
      eq(nativeRunFinalizations.runId, runId))).for("update", { noWait: true });
    if (!coordinator || coordinator.issueId !== issueId || await stalledRunPeerUntil(tx, companyId, runId) !== null) return;
    await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(runScope(companyId, runId)).for("no key update", { noWait: true });
    const [run] = await tx.select().from(heartbeatRuns).where(runScope(companyId, runId));
    const [hold] = await tx.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId),
      eq(issueRecoveryActions.sourceIssueId, issueId), eq(issueRecoveryActions.status, "active"),
      inArray(issueRecoveryActions.cause, [...STALL_HOLD_CAUSES]),
      sql`${issueRecoveryActions.evidence}->>'runId' = ${runId}`)).for("update");
    const stop = readStallTurnStop(run?.resultJson);
    if (run?.status !== "cancelled" || !stop) return;
    const now = new Date();
    // The local watchdog already knows that shutdown was not confirmed, even if the
    // executor is still draining. Report that outcome now, without taking its lease.
    if (hold && stop.settlement?.settled === false) {
      const nextAction = `${stoppedTurn(stop)} Paperclip could not confirm that its Runner stopped. `
        + "Open the run and check its environment. Once the run has stopped, the next message sets the task going again. Paperclip can't promise that the conversation goes on.";
      if (hold.nextAction !== nextAction || hold.cause !== STALLED_STOP_UNSETTLED) {
        await tx.update(issueRecoveryActions).set({ cause: STALLED_STOP_UNSETTLED, updatedAt: now, nextAction })
          .where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.id, hold.id)));
        logStalledStop(run, stop, "held_without_saved_point");
      }
    }
    if (activeNativeExecutionRunIds.has(runId)) return;
    // No finalizer will come for a cancelled run without a result: a hold that its own release did not make must close it.
    if (!coordinator.resultId && !["committed", "terminal_failure"].includes(coordinator.phase)) {
      await tx.update(nativeRunFinalizations).set({ phase: "terminal_failure", leaseOwner: null, leaseExpiresAt: null, nextAttemptAt: null,
        recoveryState: "blocked", failureCode: RUN_STALLED_CODE, updatedAt: new Date() }).where(and(
          eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId)));
      // Another hold of the board was there first (holdStalledTask). It keeps no point of this conversation.
      if (!hold) logStalledStop(run, stop, "held_without_saved_point");
    }
    if (hold && stop.settlement?.settled && !record(hold.evidence.stalledConversation).keptCheckpoint) {
      const person = await personOfRun(tx, run);
      const keptCheckpoint = person ? await pinStalledConversation(tx as unknown as Db, run) : undefined;
      await tx.update(issueRecoveryActions).set({ cause: STALLED_CONVERSATION_KEPT, updatedAt: now,
        evidence: { ...hold.evidence, stalledConversation: { heldAt: now.toISOString(), ...(keptCheckpoint ? { person: person!.id, keptCheckpoint } : {}) } },
        nextAction: `${stoppedTurn(stop)} ` + (keptCheckpoint
          ? `Its conversation is saved. ${whoContinues(person!.name)}`
          : "Its conversation has no saved point. The next message starts a new conversation."),
      }).where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.id, hold.id)));
      if (!hold.evidence.stalledConversation) logStalledStop(run, stop, keptCheckpoint ? "held_with_saved_point" : "held_without_saved_point");
    }
    const acknowledgements = record(run.resultJson?.queuedSteeringAcknowledgements), released = { ...record(run.resultJson?.steeredWakeReleases) };
    // The task's wakes in id order, as a person's Stop takes them.
    const wakes = unread.some(({ id }) => !released[id]) ? await tx.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, run.agentId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`)).orderBy(asc(agentWakeupRequests.id)).for("update") : [];
    const carriers = await withoutEarlierRuns(tx, run, wakes);
    for (const { id: commentId } of unread) {
      // Pi can have handed the message back on the interrupt, before it hung: then it waits already.
      if (released[commentId] || wakeCarrying(carriers, runId, commentId)) continue;
      const wakeId = await returnSteeredToOwnReceipt(tx, { companyId, runId, commentId, acknowledgement: acknowledgements[commentId], wakes, now });
      if (wakeId) released[commentId] = { wakeId, at: now.toISOString() };
    }
    // What was given back, and a message that came while the stop was under way, wait for this decision.
    if (stop.settlement) await notifyDeferredWakesForIssue(tx, { companyId, issueId });
    if (Object.keys(released).length) await tx.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} ||
      ${JSON.stringify({ steeredWakeReleases: released })}::jsonb` }).where(runScope(companyId, runId));
  })).catch((error: unknown) => {
    // Another writer keeps a row that this needs: the coordinator or the run, or another one until the server's lock timeout
    // or a deadlock ended the wait. Neither this run's release nor another task's owed run may fail for that: the hold
    // promises nothing yet, and the end of the run's executor, or the next message, settles it.
    if (!isTransientLockContention(error)) throw error;
    logger.warn({ runId, errorName: stallErrorName(error) }, "stalled run: another writer keeps a lock that its hold needs, so the hold is settled later");
  });
}

const whoContinues = (name: string) => `A message from ${name} continues it. A message from anyone else starts a new conversation in its place, and this one can't be continued after that.`;
export const stallNoticeKey = (runId: string) => `stalled-turn-notice:${runId}`;
/** The thread's notice and a held task's own text begin with the same words: the page leaves out of the one what the other is showing. */
const stoppedAfter = (stop: StallTurnStop) => { const limit = Math.max(1, Math.round(stop.limitMs / 60_000));
  return `This turn made no progress for ${limit} ${limit === 1 ? "minute" : "minutes"}, so Paperclip stopped it.`; };
const stoppedTurn = (stop: StallTurnStop) => stoppedAfter(stop) + (stop.toolCallOpen ? " A tool call without any reported output for that long counts as stalled." : "");

/**
 * The thread says in Paperclip's own name that a turn stalled, and how the task goes on: nobody pressed Stop, and the agent says nothing of it.
 * Once for each run, below what the agent had written: when the run is released, or when the hold of a cancelled one has its text. Before
 * that, and for a run that ended in another way, this does nothing. The notice names its run only in its key: with the run in its
 * metadata the page would take it for a passing status and drop it when the next run starts.
 */
export async function tellOfStalledTurn(db: Db, { companyId, runId }: { companyId: string; runId: string }): Promise<void> {
  await retryTransientLockContention(() => db.transaction(async tx => {
    const [found] = await tx.select({ issueId: heartbeatRuns.nativeIssueId }).from(heartbeatRuns).where(runScope(companyId, runId));
    if (!found?.issueId) return;
    const ofTask = and(eq(issues.companyId, companyId), eq(issues.id, found.issueId)), clientRequestId = stallNoticeKey(runId);
    await tx.select({ id: issues.id }).from(issues).where(ofTask).for("update");
    const [told] = await tx.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, companyId),
      eq(issueComments.issueId, found.issueId), eq(issueComments.clientRequestId, clientRequestId))).limit(1);
    const [run] = await tx.select().from(heartbeatRuns).where(runScope(companyId, runId));
    const [issue] = await tx.select().from(issues).where(ofTask);
    const stop = readStallTurnStop(run?.resultJson);
    if (told || !run || !issue || !stop || !isHeartbeatRunTerminalStatus(run.status)) return;
    const body = await whatBecameOf(tx, run, issue, stop);
    if (!body) return;
    const { issueService } = await import("./issues.js");
    const notice = await issueService(tx as unknown as Db).addComment(issue.id, body, {}, { authorType: "system", clientRequestId,
      presentation: { kind: "system_notice", tone: "neutral", title: "No progress", detailsDefaultOpen: true } }, tx);
    // With its run named, the stalled run counts as one that left something on the task, as it did with Pi's word as its reply. Otherwise the
    // brake on runs without progress (issue-rewake-throttle.ts) would hold back the automatic runs after it.
    await logActivityAfterCommit(tx, { companyId, actorType: "system", actorId: "system", action: "issue.comment_added", entityType: "issue", entityId: issue.id,
      runId, details: { commentId: notice.id, source: "stalled_turn_notice" } });
  })).catch((error: unknown) => logger.warn({ runId, errorName: stallErrorName(error) }, "stalled turn: the thread could not be told"));
}

/** The notice of one stalled run: a held task's own text, or that the work goes on, or only the stop where someone else decided about the
 * task meanwhile. Null when there is nothing to tell, or not yet. */
async function whatBecameOf(tx: Tx, run: Run, issue: Task, stop: StallTurnStop): Promise<string | null> {
  if (run.errorCode === RUN_STALLED_CODE) {
    if (!stop.settlement) return null;
    const [hold] = await tx.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, run.companyId),
      eq(issueRecoveryActions.sourceIssueId, issue.id), eq(issueRecoveryActions.status, "active"), inArray(issueRecoveryActions.cause, [...STALL_HOLD_CAUSES]),
      sql`${issueRecoveryActions.evidence}->>'runId' = ${run.id}`)).limit(1);
    if (!hold) return stoppedAfter(stop);
    // Until its conversation is pinned, the hold of a proven stop says nothing final.
    return hold.cause === STALLED_CONVERSATION_KEPT || !stop.settlement.settled ? hold.nextAction : null;
  }
  if (!await endedByStallInterrupt(tx, run)) return null;
  const [decision] = await tx.select({ id: statusDecisions.id, reason: statusDecisions.reasonCode }).from(statusDecisions).where(and(
    eq(statusDecisions.companyId, run.companyId), eq(statusDecisions.issueId, issue.id), eq(statusDecisions.runId, run.id)))
    .orderBy(desc(statusDecisions.createdAt), desc(statusDecisions.id)).limit(1);
  if (decision?.reason === "live_continuation_registered") return `${stoppedAfter(stop)} The work goes on in the same conversation.`;
  return decision?.reason === STALLED_CONVERSATION_KEPT && decision.id === issue.lastStatusDecisionId && issue.unblockDescriptor?.action || stoppedAfter(stop);
}

/** The run ended by itself, or by someone else's Stop, before the stall's stop was done. The hold that this stop wrote
 * says something untrue now, and it would keep back the task's next run: it goes, and the wakes behind it go on. */
async function withdrawStalledHold(db: Db, { companyId, runId, issueId }: { companyId: string; runId: string; issueId: string }) {
  const own = and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId), eq(issueRecoveryActions.status, "active"),
    inArray(issueRecoveryActions.cause, [...STALL_HOLD_CAUSES]), sql`${issueRecoveryActions.evidence}->>'runId' = ${runId}`);
  const [held] = await db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(own).limit(1);
  if (held) await db.transaction(async tx => {
    await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))).for("no key update");
    await issueRecoveryActionService(tx as unknown as Db).resolveActiveForIssue({ companyId, sourceIssueId: issueId, actionId: held.id, status: "resolved",
      outcome: "restored", resolutionNote: "The run ended before its stop was done." }, tx);
    await notifyDeferredWakesForIssue(tx, { companyId, issueId });
  });
}

/**
 * A run saves its conversation to the task when it ends with a result. A task's first run that finished a good turn and
 * then hung in its next one never got there: its point is good, but the task names no conversation yet. Once the stop is
 * proven, save it, with the session parameters that the run itself was prepared with, so that the hold can pin it. A run
 * without a finished turn has no point worth keeping, and a task that names a conversation already is left alone. The
 * caller holds the task's and the run's row.
 */
async function saveStalledFirstConversation(tx: Tx, input: { companyId: string; runId: string; context: NativeTaskSessionPublicationContext }): Promise<void> {
  const { companyId, runId, context } = input;
  const [run] = await tx.select().from(heartbeatRuns).where(runScope(companyId, runId));
  const stop = readStallTurnStop(run?.resultJson), saved = record(run?.runnerProfileJson?.sessionCheckpoint);
  if (run?.status !== "cancelled" || run.errorCode !== RUN_STALLED_CODE || !stop?.settlement?.settled || record(saved.identity).runId !== runId
    || record(saved.identity).sessionId !== run.nativeSessionId || typeof saved.sessionId !== "string") return;
  const [finished] = await tx.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, companyId),
    eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, "turn.completed"), provenByRunner,
    sql`${prpTurnId} <> ${stop.turnId}`)).limit(1);
  if (!finished) return;
  const [row] = await tx.select().from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, companyId), eq(agentTaskSessions.agentId, run.agentId),
    eq(agentTaskSessions.adapterType, context.adapterType), eq(agentTaskSessions.taskKey, context.taskKey))).for("update");
  // The run's own stub, and nothing that another run or a reset wrote since.
  if (!row || row.lastRunId || record(row.sessionParamsJson).sessionId || !row.goalSourceId?.endsWith(`:${runId}`)) return;
  await tx.update(agentTaskSessions).set({ sessionParamsJson: await sharedAudienceSessionParams(tx, { ...context.sessionParamsJson, sessionId: run.nativeSessionId },
    context.sharedAudience, { companyId, runId }), sessionDisplayId: typeof saved.providerSessionId === "string" ? saved.providerSessionId : saved.sessionId,
    lastRunId: runId, lastError: null, updatedAt: new Date() }).where(and(
      eq(agentTaskSessions.companyId, companyId), eq(agentTaskSessions.id, row.id)));
}

const CONTINUATION_KEY = "stalled-turn:";
/** The run whose stalled turn this status wake goes on from; null for any other wake. */
export function stalledTurnContinuationSource(payload: unknown): string | null {
  const key = record(payload).continuationIdempotencyKey;
  return typeof key === "string" && key.startsWith(CONTINUATION_KEY) ? key.slice(CONTINUATION_KEY.length) : null;
}

/** Whether the end of this stalled run still owes the task its next run. That one waits in the outbox until the stalled run
 * is released (heartbeat/queue.ts), so the release must not block the task as stranded, or recover it with a run of its own. */
export async function owesRunAfterStall(tx: Pick<Db, "select">, companyId: string, runId: string): Promise<boolean> {
  const [owed] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
    eq(agentWakeupRequests.requestedByActorId, "native-status-committer"), inArray(agentWakeupRequests.status, ["queued", "claimed"]),
    isNull(agentWakeupRequests.runId), sql`${agentWakeupRequests.payload}->>'continuationIdempotencyKey' = ${CONTINUATION_KEY + runId}`)).limit(1);
  return owed !== undefined;
}

/**
 * What holds a task whose stalled run was the last automatic one (stalledTurnHold); null when nothing does. Its run ended
 * through its own result, so the task is blocked by that decision and has no recovery hold, and an agent's comment, a
 * timer or a sweep could wake it. Only a person's message goes on from there. The hold belongs to the agent that
 * stalled, not to a new assignee.
 */
export async function heldAfterSecondStall(tx: Pick<Db, "select">, companyId: string, issueId: string): Promise<string | null> {
  const [held] = await tx.select({ unblock: issues.unblockDescriptor, runId: statusDecisions.runId }).from(issues).innerJoin(statusDecisions, and(
    eq(statusDecisions.id, issues.lastStatusDecisionId), eq(statusDecisions.companyId, issues.companyId), eq(statusDecisions.issueId, issues.id)))
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, issues.companyId), eq(heartbeatRuns.id, statusDecisions.runId),
      eq(heartbeatRuns.agentId, issues.assigneeAgentId)))
    .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId), eq(issues.status, "blocked"),
      eq(statusDecisions.reasonCode, STALLED_CONVERSATION_KEPT))).limit(1);
  if (!held || await hasRunAfterStalledRun(tx, companyId, issueId, held.runId)) return null;
  return held.unblock?.action ?? "Send a message to go on.";
}

/** Only a person goes on from a stall's hold. An agent that hands the held task on, lets go of it or opens it again would start the
 * next run in a person's place, and the rights of every ordinary hire allow all of that. So this asks for no right: the call is
 * refused for any agent. The caller holds the task's row lock. A hold of an agent that no longer has the task keeps nobody out. */
export async function assertNoAgentOpensStallHold(tx: Pick<Db, "select">, actorAgentId: string | null | undefined,
  issue: { id: string; companyId: string; assigneeAgentId: string | null }): Promise<void> {
  if (!actorAgentId || !issue.assigneeAgentId) return;
  const [hold] = await tx.select({ nextAction: issueRecoveryActions.nextAction }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, issue.companyId), eq(issueRecoveryActions.sourceIssueId, issue.id),
    inArray(issueRecoveryActions.status, ["active", "escalated"]), inArray(issueRecoveryActions.cause, [...STALL_HOLD_CAUSES]),
    eq(issueRecoveryActions.returnOwnerAgentId, issue.assigneeAgentId))).limit(1);
  const nextAction = hold?.nextAction ?? await heldAfterSecondStall(tx, issue.companyId, issue.id);
  if (nextAction) throw conflict(`Issue stays blocked until its execution recovery hold is released. ${nextAction}`,
    { issueId: issue.id, cause: STALLED_CONVERSATION_KEPT, nextAction });
}

type Task = typeof issues.$inferSelect;

/** The same for a road that takes several changes at once. An agent may close the held task; whatever else sets it going is refused. */
export async function assertNoAgentChangeOpensStallHold(tx: Pick<Db, "select">, actorAgentId: string | null | undefined, task: Task,
  change: Partial<Pick<Task, "assigneeAgentId" | "assigneeUserId" | "status">>): Promise<void> {
  const changes = (field: keyof typeof change) => change[field] !== undefined && change[field] !== task[field];
  if (changes("assigneeAgentId") || changes("assigneeUserId") || (changes("status") && !["done", "cancelled"].includes(change.status!)))
    await assertNoAgentOpensStallHold(tx, actorAgentId, task);
}

/**
 * A stall's hold belongs to the agent that stalled, so it ends when another agent gets the task, by whatever road. So does what a second
 * stall wrote on the task itself: it names the first agent's saved conversation. With `movedOn` a person also set the task going again,
 * and then the hold ends for its own agent too. Call it in the transaction of the change, with the task's row locked.
 */
export async function endStallHoldAtHandover(tx: Tx, task: Pick<Task, "id" | "companyId" | "status">, nextAgentId: string | null | undefined,
  movedOn = false): Promise<void> {
  if (!nextAgentId) return;
  const [hold] = await tx.select({ id: issueRecoveryActions.id, agentId: issueRecoveryActions.returnOwnerAgentId }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, task.companyId), eq(issueRecoveryActions.sourceIssueId, task.id),
    inArray(issueRecoveryActions.status, ["active", "escalated"]), inArray(issueRecoveryActions.cause, [...STALL_HOLD_CAUSES]),
    movedOn ? undefined : sql`${issueRecoveryActions.returnOwnerAgentId} is distinct from ${nextAgentId}`)).limit(1);
  if (hold) {
    const resolutionNote = hold.agentId === nextAgentId ? "A person set the task going again." : "The task was given to another agent.";
    await issueRecoveryActionService(tx as unknown as Db).resolveActiveForIssue({ companyId: task.companyId, sourceIssueId: task.id, actionId: hold.id,
      status: "cancelled", outcome: "cancelled", resolutionNote }, tx);
    await logActivityAfterCommit(tx, { companyId: task.companyId, actorType: "system", actorId: "recovery", action: "issue.recovery_action_resolved",
      entityType: "issue", entityId: task.id, details: { recoveryActionId: hold.id, recoveryActionStatus: "cancelled", outcome: "cancelled", resolutionNote, source: "handover" } });
  }
  if (task.status === "blocked") await tx.update(issues).set({ unblockDescriptor: null }).where(and(eq(issues.companyId, task.companyId), eq(issues.id, task.id),
    sql`exists (select 1 from status_decisions held join heartbeat_runs stalled on stalled.company_id = held.company_id and stalled.id = held.run_id
      where held.company_id = ${task.companyId} and held.issue_id = ${task.id} and held.id = "issues"."last_status_decision_id"
        and held.reason_code = ${STALLED_CONVERSATION_KEPT} and stalled.agent_id is distinct from ${nextAgentId})`));
}

/**
 * The roads that write a task's assignee themselves (the headless routes) hand on a held task as the page does: through the common change
 * of the assignee (issues.ts), which ends the hold and takes back what waited for the first agent. True when a stall held the task.
 */
export async function handOnStalledTask(db: Db, tx: Tx, task: Task, next: { agentId: string | null; movedOn: boolean; actorUserId?: string | null }): Promise<boolean> {
  const [held] = await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, task.companyId),
    eq(issueRecoveryActions.sourceIssueId, task.id), inArray(issueRecoveryActions.status, ["active", "escalated"]),
    inArray(issueRecoveryActions.cause, [...STALL_HOLD_CAUSES]))).limit(1);
  const [stalledTwice] = held || task.status !== "blocked" || !task.lastStatusDecisionId ? [] : await tx.select({ id: statusDecisions.id }).from(statusDecisions)
    .where(and(eq(statusDecisions.companyId, task.companyId), eq(statusDecisions.issueId, task.id), eq(statusDecisions.id, task.lastStatusDecisionId),
      eq(statusDecisions.reasonCode, STALLED_CONVERSATION_KEPT))).limit(1);
  if (!held && !stalledTwice) return false;
  if (next.agentId !== task.assigneeAgentId) {
    const { executeIssuePostCommitActions, issueService } = await import("./issues.js");
    const publications: ActivityPublication[] = [], actions: IssuePostCommitAction[] = [];
    await issueService(db).update(task.id, { companyGuard: task.companyId, assigneeAgentId: next.agentId, ...(next.agentId ? { assigneeUserId: null } : {}),
      actorUserId: next.actorUserId ?? null }, tx, publications, actions);
    afterTransactionCommit(() => {
      publications.forEach(publishActivity);
      void executeIssuePostCommitActions(db, actions).catch((error: unknown) =>
        logger.warn({ issueId: task.id, errorName: stallErrorName(error) }, "stalled task: what follows its handover did not run"));
    });
  }
  if (next.movedOn) await endStallHoldAtHandover(tx, task, next.agentId, true);
  return true;
}

/** Whether the task has a run newer than the stalled one: then the work goes on already, and the owed run is not started. */
export async function hasRunAfterStalledRun(tx: Pick<Db, "select">, companyId: string, issueId: string, stalledRunId: string): Promise<boolean> {
  const [newer] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
    or(eq(heartbeatRuns.nativeIssueId, issueId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`),
    sql`(${heartbeatRuns.createdAt}, ${heartbeatRuns.id}) > (select stalled.created_at, stalled.id from heartbeat_runs stalled
      where stalled.company_id = ${companyId} and stalled.id = ${stalledRunId})`)).limit(1);
  return newer !== undefined;
}

/** How often this chain of automatic runs already went on after a stall. A person's message since the last one starts a new chain. */
async function stallsBefore(db: Pick<Db, "select">, run: Run, issueId: string): Promise<number> {
  const { stallContinuations, lastStallAt } = executionRetryAccounting(run);
  return stallContinuations && lastStallAt && !await personWroteSince(db, run.companyId, issueId, new Date(lastStallAt)) ? stallContinuations : 0;
}

/** The counts of this chain of automatic runs, for a start that the server makes by itself after `runId` fell or was cut off. A chain
 * without a stall in it hands nothing on here: those starts have their own limits. */
export async function chainCountsAfter(db: Pick<Db, "select">, companyId: string, runId: string): Promise<{ executionRetryAccounting?: ExecutionRetryAccounting }> {
  const [run] = await db.select().from(heartbeatRuns).where(runScope(companyId, runId));
  const counts = run ? executionRetryAccounting(run) : null;
  return counts?.stallContinuations ? { executionRetryAccounting: counts } : {};
}

/** The counts of this chain of automatic runs, for the run that a stalled one owes. */
export async function accountingAfterStall(db: Pick<Db, "select">, run: Run, issueId: string): Promise<ExecutionRetryAccounting> {
  return { ...executionRetryAccounting(run), stallContinuations: await stallsBefore(db, run, issueId) + 1,
    lastStallAt: readStallTurnStop(run.resultJson)?.requestedAt ?? new Date().toISOString() };
}

/**
 * Why no further run starts by itself after this stall; null when one more does. Without a person's message every chain of
 * automatic runs ends, in whatever order stalls, failures and tool-call limits come: here, or at a limit of the product's
 * own, whose counts go on with the stall's wake (accountingAfterStall).
 */
export async function stalledTurnHold(db: Pick<Db, "select">, run: Run, issueId: string, stop: StallTurnStop): Promise<string | null> {
  if (stop.secondInARow) return "The run before it stalled too";
  // A failed turn gets one automatic retry. When that fails too, the board has the task, and so it has when it stalls.
  if (await isFailedTurnContinuationRun(db, run, issueId) && !await personWroteSince(db, run.companyId, issueId, run.createdAt))
    return "The run was already the automatic retry of a failed turn";
  // The runs between two stalls can end in other ways that start the next one, as after an incomplete report. A point that
  // a turn saved resets only the rule of two in a row, not this count.
  const before = await stallsBefore(db, run, issueId);
  return before < MAX_STALL_CONTINUATIONS ? null : `The work has now stalled ${before + 1} times`;
}

/** The record of a run that ends as cancelled because of the watchdog's interrupt: we stopped it, on purpose. Without this
 * one it would read as an unexplained cancellation, and be reported as a failure. */
export function cancelledByInterrupt(stop: StallTurnStop): RunCancellation {
  return { ...requestedRunCancellation({}, `The active-run watchdog interrupted this run: its turn made no progress for ${quietFor(stop)}.`),
    recordedAt: stop.interrupt?.at ?? stop.requestedAt };
}

/** Whether that is the cancellation this run has on record. The mark alone says that an interrupt was sent, not that it ended the run. */
export function endedAsInterrupted(resultJson: Run["resultJson"]): boolean {
  const stop = readStallTurnStop(resultJson), recorded = readRunCancellation(resultJson);
  if (!stop?.interrupt || !recorded?.expected) return false;
  return recorded.source === "control_plane" && recorded.initiator.type === "system" && recorded.recordedAt === (stop.interrupt.at ?? stop.requestedAt);
}

/** What cleans up the run itself stays, whatever becomes of its task. */
export const ownCleanup = (decision: NativeStatusDecision) => decision.effects.filter(effect => effect.kind === "release_run_resources");

/**
 * The task's decision when a stall's interrupt ended the turn. The provider reports such a run as done, but its work is
 * not: a first stall keeps the task in progress and owes the next run with this decision, so a restart cannot lose it.
 * With a reason to hold it (stalledTurnHold) the task waits for the board, and no run follows.
 */
export function stalledTurnDecision(decision: NativeStatusDecision, stop: StallTurnStop, run: Pick<Run, "id" | "agentId">,
  person: { name: string } | null, hold: string | null): NativeStatusDecision {
  const quiet = `The turn made no progress for ${quietFor(stop)}, so Paperclip interrupted it.`;
  if (!hold) return { ...decision, statusAction: "in_progress", toStatus: "in_progress", reasonCode: "live_continuation_registered",
    unblockDescriptor: null, effects: [{ kind: "enqueue_continuation", continuationKind: "same_agent", agentId: run.agentId,
      idempotencyKey: `${CONTINUATION_KEY}${run.id}`, summary: `${quiet} Check what its last call did before you repeat it, then go on with the task.` },
      // The run is over: its own lock on the task must not make the next run wait behind it as one more saved wake.
      { kind: "release_checkout" }, ...ownCleanup(decision)] };
  const action = `${stoppedTurn(stop)} ${hold}, so no further run starts by itself. The conversation is saved. `
    + (person ? whoContinues(person.name) : "Send a message to go on.");
  return { ...decision, statusAction: "blocked", toStatus: "blocked", reasonCode: STALLED_CONVERSATION_KEPT,
    unblockDescriptor: { owner: "board", action }, effects: [{ kind: "bind_blocker", owner: "board", action }, { kind: "release_checkout" }, ...ownCleanup(decision)] };
}

export const stalledTurnEndKey = (eventId: string) => `stalled-turn-end:${eventId}`;

/** The result of an interrupted turn that ended without a reply: nothing is claimed as done, and the task's decision goes on from there. */
export function stalledTurnResult(terminalEvent: PrpEvent, contract: NativeExecutionInput["completionContract"]["contract"]): PrpStructuredRunResult {
  const ref = `run-event:${terminalEvent.sourceEventId}`, summary = "The turn made no progress, so Paperclip interrupted it.";
  return { schema: "paperclip.run_result.v1", reportedWorkDisposition: "yielded", summary,
    completionClaim: { contractRevision: contract.revision, objectiveSatisfied: false, remainingWork: [],
      criteria: contract.criteria.map(criterion => ({ criterionId: criterion.id, status: "unknown", evidenceRefs: [ref] })) },
    evidence: [{ ref }], verification: [], attentionRequests: [], artifacts: [],
    continuation: { kind: "response_wake", summary, idempotencyKey: stalledTurnEndKey(terminalEvent.sourceEventId) } };
}
