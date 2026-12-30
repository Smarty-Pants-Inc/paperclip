import { and, asc, desc, eq, exists, gt, inArray, isNotNull, isNull, or, sql, type SQL } from "drizzle-orm";
import { agents, agentWakeupRequests, environmentLeases, heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, nativeRunResults, type Db } from "@paperclipai/db";
import { parseObject } from "../adapters/utils.js";
import { AGENT_LIFECYCLE_STOP_REASON, AGENT_PAUSE_STOP_REASON } from "./governance-pause-stop.js";
import { nativeReviewRepairIntentSql, notifyDeferredExecutionWork } from "./deferred-execution-notifications.js";
import { personMessageWakeRequestSql } from "./person-own-wake.js";
import { deferredWorkIntentWait } from "./work-intent-outbox.js";
import { notStopHeldAnswer } from "../lib/person-stop-answer-hold.js";
import type { StopInvocationOptions } from "./heartbeat/run-control.js";
import { readActiveNativeTurn } from "./native-runtime/native-command-delivery.js";
import { getNativeSessionSteeringState, interruptNativeTurn } from "./native-runtime/native-session-executor.js";
import { lastRecoveryClaimResume } from "./native-runtime/native-restart-recovery.js";
import { settleNativeTerminalWake } from "./native-runtime/native-run-projection.js";
import { admitPersonStop, answerPersonStop } from "./native-runtime/native-person-stop-delivery.js";
import { crossProcessWorkEnabled } from "./cross-process-work.js";
import { processMayOwnRuns } from "./server-process-role.js";
import { INTERRUPTED_TURN_ENDS_WITHIN_MS, queueInterruptCancelOptions, queueInterruptMarks, runnerRefusedInterrupt, type QueueToSend } from "./operator-interrupt.js";
import { interruptKeys } from "./person-stop-result.js";
import { currentControllerBootId } from "./controller-process-identity.js";
import { PROCESS_START_REQUESTED } from "./native-process-start-events.js";
import { logger } from "../middleware/logger.js";

// The lifecycle worker revisits a nonterminal run. End this grace period before
// the finalizer's first retry.
const ACCEPTED_RESULT_FINISH_MS = 30_000;
const PAUSE_TURN_INTERRUPT_MS = 10_000;
/** How long an interrupted turn may take to end before its run is cancelled. A turn that is ending normally can save its history for more than 15 s. */
export const INTERRUPTED_TURN_END_MS = 30_000;
/** How long an Interrupt waits for a first turn that is with Pi and has not started here yet. */
const FIRST_TURN_START_MS = 10_000;
/** How long the end of a turn that no longer runs may take to be saved. */
const TURN_END_SAVED_MS = 5_000;
/** An event of the Runner saved this short a time ago: more of them can be on their way. */
const STILL_ARRIVING_MS = 5_000;

export async function deferManualPauseForAcceptedResult(db: Db, runId: string, reason: string): Promise<boolean> {
  if (reason !== AGENT_PAUSE_STOP_REASON && reason !== AGENT_LIFECYCLE_STOP_REASON) return false;
  const [row] = await db.select({ run: heartbeatRuns, agent: agents }).from(heartbeatRuns)
    .innerJoin(agents, and(eq(agents.id, heartbeatRuns.agentId), eq(agents.companyId, heartbeatRuns.companyId)))
    .where(eq(heartbeatRuns.id, runId));
  if (!row || !isLivePiRun(row.run) || row.agent.lifecycleState !== "pausing") return false;
  // pauseCause survives Resume removing the holds while the pause is stopping.
  // Current holds also fence a budget/company hold added after that snapshot.
  if (!manualOnly(row.agent)) return false;
  return stopPauseTurn(db, row.run);
}

const isPiRun = (run: typeof heartbeatRuns.$inferSelect) => run.runtimeMode === "native" &&
  parseObject(parseObject(run.runnerProfileJson?.nativeExecutionInput).provider).kind === "pi_rpc";
const isLivePiRun = (run: typeof heartbeatRuns.$inferSelect) => run.status === "running" && isPiRun(run);

/**
 * A person's task Pause of a live Pi turn ends that turn the way their Stop does: the run finishes
 * through its result and keeps its session, and the pause hold stops more work. The board route calls
 * this once, and no worker revisits the run, so on a process that cannot own runs the owning
 * controller takes the interrupt through the person-Stop delivery (and cancels the run itself if it
 * cannot confirm it). Both paths write the personStop mark, so Pi's handed-back messages are settled as
 * at a Stop. True means the turn stop was taken: the caller must not cancel the run.
 */
export async function stopTaskPauseTurn(db: Db, runId: string, userId: string | null, holdId: string): Promise<boolean> {
  const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
  if (!run || !isLivePiRun(run) || !await readActiveNativeTurn(db, run.companyId, run.id)) return false;
  // Resume restarts the work this pause interrupted (issue-tree-resume.ts). The run ends through its
  // result, not cancelled, so it names the hold that stopped its turn. A cancelled run ignores the mark.
  // The first pause to stop the turn owns its resume; an overlapping one keeps that hold.
  await db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) ||
    ${JSON.stringify({ treeHoldTurnStop: { holdId, stoppedAt: new Date().toISOString() } })}::jsonb` })
    .where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.status, "running"),
      sql`not (coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) ? 'treeHoldTurnStop')`));
  if (!crossProcessWorkEnabled()) return await stopTurnAsPersonStop(db, run, userId) === true;
  const admitted = await admitPersonStop(db, run, { pressedAt: new Date().toISOString(), userId, requestId: null });
  if (admitted.kind !== "turn") return false;
  const answer = await answerPersonStop(db, run.companyId, run.id, admitted);
  return answer === "pending" || (typeof answer === "object" && answer !== null);
}

type QueuePress = { issueId: string; userId: string; send: QueueToSend; pressedAt: string };

/** A failed Pi turn awaiting recovery has no live command to send. Record the click
 * without waiting for events under the queue locks. Neither a failed startup nor
 * a run with an accepted result owes this handoff. A turn that was with Pi counts, also when
 * its start was not heard. A sandbox refuses to take up a run whose Runner died in a turn, so nothing
 * waits for that try there: it is taken back, and the queue goes out at once. */
export async function recordFallenInterrupt(db: Db, run: typeof heartbeatRuns.$inferSelect, press: QueuePress,
  /** A caller that is in a transaction already works on in it. */ together: (work: (tx: Db) => Promise<void>) => Promise<void> = work => db.transaction(tx => work(tx as unknown as Db))) {
  if (run.status !== "failed" || !isPiRun(run)) return;
  const waiting = db.select({ id: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(and(
    eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.runId, run.id),
    eq(nativeRunFinalizations.issueId, press.issueId), eq(nativeRunFinalizations.phase, "retryable_failure"),
    isNull(nativeRunFinalizations.resultId),
  ));
  const started = db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.id), eq(heartbeatRunEvents.eventType, "turn.started"),
  ));
  const [marked] = await db.update(heartbeatRuns).set({ resultJson: withInterruptMarks(press) }).where(and(
    eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id),
    eq(heartbeatRuns.status, "failed"), exists(waiting),
    or(exists(started), sql`${heartbeatRuns.resultJson}->'firstTurnDispatchCommitted' = 'true'::jsonb`),
  )).returning({ id: heartbeatRuns.id });
  const inSandbox = run.runnerProfileJson?.nativeWorkspaceSync != null || run.runnerProfileJson?.remoteWorkspace != null;
  if (!marked || !inSandbox) return;
  await together(async tx => {
    const now = new Date();
    const [takenBack] = await tx.update(nativeRunFinalizations).set({ phase: "terminal_failure", failureCode: "native_retry_cancelled", recoveryState: "blocked",
      nextAttemptAt: null, controlDeadlineAt: null, updatedAt: now }).where(and(
      eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.runId, run.id),
      eq(nativeRunFinalizations.phase, "retryable_failure"), isNull(nativeRunFinalizations.resultId), isNull(nativeRunFinalizations.leaseOwner),
    )).returning({ runId: nativeRunFinalizations.runId });
    if (!takenBack) return;
    // The run has ended for good now, and with it the request that started it. Whoever closes such a request later waits for this phase on the run.
    const [ended] = await tx.update(heartbeatRuns).set({ nativePhase: "terminal_failure", nativePhaseUpdatedAt: now, updatedAt: now })
      .where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.status, "failed"))).returning();
    if (ended) await settleNativeTerminalWake(tx, ended);
  });
}

/**
 * A person interrupts a live Pi turn to send the queue behind it. The turn ends the way their Stop does: all its text stays, the run finishes through its
 * result and keeps its session, and its end sends the queue. Unlike a Stop, the press hands nothing back: the mark names the queue it sends.
 * True means the turn's end was taken, that the run ends without a cancel, or that the owning controller cancels it; the caller must not cancel it.
 */
export async function endTurnToSendQueue(db: Db, input: { companyId: string; issueId: string; runId: string; userId: string; send: QueueToSend; pressedAt?: string }): Promise<boolean> {
  const { companyId, issueId, runId, userId, send, pressedAt = new Date().toISOString() } = input;
  const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId)));
  // The Runner can also die between a live handoff and dispatch. Losing the
  // race to recovery here must not turn into a cancel on the next owner.
  if (run?.status === "failed" && isPiRun(run)) {
    await recordFallenInterrupt(db, run, { issueId, userId, send, pressedAt });
    return true;
  }
  if (!run || !isLivePiRun(run)) return false;
  const cancelInstead = (reason: string) => { logger.info({ runId, queueId: send.queueId, reason }, "an Interrupt could not end the turn as a Stop does; its run is cancelled"); return false; };
  // An earlier Stop or Interrupt has already had its time.
  if (await overdueInterrupt(db, { companyId, issueId, runId, queueId: send.queueId,
    interrupt: { targetRunId: runId, actorId: userId, requestedAt: pressedAt } })) return cancelInstead("turn_did_not_end");
  await waitForFirstTurn(db, companyId, runId);
  // One server asks its live session, as Stop does: the saved events can lag behind it.
  const asked = !crossProcessWorkEnabled() ? await stopTurnAsPersonStop(db, run, userId, { issueId, send, pressedAt }) : await askOwner();
  if (asked === true || asked === "no_turn" && await runEndsByItself(db, { companyId, issueId, runId, userId, send, pressedAt })) return true;
  // The Runner can die while the press waits for the turn. A cancel of the failed run would stop its retry, and nobody else sends the queue.
  const [now] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId)));
  if (now?.status === "failed") { await recordFallenInterrupt(db, now, { issueId, userId, send, pressedAt }); return true; }
  return cancelInstead(asked);

  async function askOwner() {
    if (!await readActiveNativeTurn(db, companyId, runId)) return "no_turn";
    const admitted = await admitPersonStop(db, run!, { pressedAt, userId, requestId: null, sendsQueue: send });
    // An unconfirmed interrupt answers once its owner has cancelled the run for it, or has left the run to end.
    return admitted.kind === "turn" && await answerPersonStop(db, companyId, runId, admitted) !== "no_turn" ? true : "no_turn";
  }
}

/**
 * A server can die between a person's Interrupt, saved on the queue, and its way to the Runner. The run's next owner presses again for them: a Runner that
 * knows already stops the turn only once, and within the time of the first. A Stop pressed since then stays the newer word. Attempts that several servers share have a delivery of their own.
 */
export async function passOnInterruptLeftOpen(db: Db, { companyId, issueId, runId }: { companyId: string; issueId: string; runId: string }) {
  const interrupt = sql`${agentWakeupRequests.payload}->'queuedCommentInterrupt'`;
  const [open] = await db.select({ queueId: agentWakeupRequests.id, userId: sql<string | null>`${interrupt}->>'actorId'`, pressedAt: sql<string>`${interrupt}->>'requestedAt'`, target: sql<QueueToSend["target"] | null>`${interrupt}->'target'` })
    .from(agentWakeupRequests).innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentWakeupRequests.agentId)))
    .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`, sql`${interrupt}->>'targetRunId' = ${runId}`, sql`${heartbeatRuns.resultJson}->'personStopAttempts' is null`)).limit(1);
  if (open?.userId) await endTurnToSendQueue(db, { companyId, issueId, runId, userId: open.userId, pressedAt: open.pressedAt, send: { queueId: open.queueId, ...(open.target ? { target: open.target } : {}) } });
}

/**
 * The press found no turn, but the run has had one: it is finishing, or its Runner fell and the server ends the run or takes it up again. Any of these ends
 * sends the queue. A cancel now could find nobody left to carry it out, and the queue would wait for good. The run keeps the press, so its queue counts as
 * the person's newest word. False for a run that never had a turn, and when the turn runs on after all.
 */
async function runEndsByItself(db: Db, input: { companyId: string; issueId: string; runId: string; userId: string; send: QueueToSend; pressedAt: string }): Promise<boolean> {
  const { companyId, runId } = input, scope = and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId));
  const [turn] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, companyId),
    eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, "turn.started"))).limit(1);
  if (!turn) return false;
  for (const until = Date.now() + TURN_END_SAVED_MS; await readActiveNativeTurn(db, companyId, runId); await new Promise(resolve => setTimeout(resolve, 100)))
    if (Date.now() >= until) return false;
  const [kept] = await db.update(heartbeatRuns).set({ resultJson: withInterruptMarks(input) })
    .where(and(scope, inArray(heartbeatRuns.status, ["running", "failed"]))).returning({ id: heartbeatRuns.id });
  return Boolean(kept);
}

/** The run's result with what this Interrupt says of it, unless a Stop was pressed after it: the last press decides, also when it is stored first. */
const withInterruptMarks = (input: QueuePress) => sql`(coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb)
  || case when (${heartbeatRuns.resultJson}#>>'{personStop,requestedAt}')::timestamptz > ${input.pressedAt}::timestamptz then '{}'::jsonb
    else ${JSON.stringify(queueInterruptMarks(input))}::jsonb end)`;

/**
 * The run's first turn can be with Pi before its start is known here. A Stop at that moment holds for the turn (`hold` in admitPersonStop), an Interrupt
 * waits for it a limited time. Returns at once for every other run: one that has not handed its turn over, and one whose turn is saved.
 */
async function waitForFirstTurn(db: Db, companyId: string, runId: string) {
  for (const until = Date.now() + FIRST_TURN_START_MS; Date.now() < until; await new Promise(resolve => setTimeout(resolve, 100))) {
    const [starting] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId),
      eq(heartbeatRuns.status, "running"), sql`${heartbeatRuns.resultJson}->'firstTurnDispatchCommitted' = 'true'::jsonb`,
      sql`not exists (select 1 from ${heartbeatRunEvents} where ${heartbeatRunEvents.companyId} = ${heartbeatRuns.companyId} and ${heartbeatRunEvents.runId} = ${heartbeatRuns.id}
        and ${heartbeatRunEvents.eventType} in ('turn.started', 'turn.accepted', 'turn.completed', 'turn.failed', 'turn.cancelled', 'turn.interrupted'))`));
    if (!starting || !crossProcessWorkEnabled() && (await getNativeSessionSteeringState(runId)).activeTurnId) return;
  }
}

/**
 * What cancels the run of an Interrupt whose turn has not ended in time. The Runner ends such a turn itself (INTERRUPTED_TURN_ENDS_WITHIN_MS), also while
 * no server is there; this is for one that did not. The press is saved on the queue that waits for the run, and the turn's stop on the run, whether this
 * press asked for it or an earlier Stop did. Every server's saved-queue pass asks 30 s after the press. While it is too early to say, the answer is when
 * to ask again: on a quiet server nothing else would. Null once the turn has ended (the run is finishing), and for a run whose result is accepted.
 *
 * A run that a server is taking up again is left alone: its Runner is gone or not heard yet, so nobody could carry out the cancel. The 30 s start again
 * with the first thing its new owner hears from the Runner.
 */
export async function checkInterrupt(db: Db, input: { companyId: string; issueId: string; runId: string; queueId: string; interrupt: unknown }):
  Promise<{ cancel: ReturnType<typeof queueInterruptCancelOptions> } | { again: number } | null> {
  const interrupt = parseObject(input.interrupt), { companyId, runId } = input;
  if (interrupt.targetRunId !== runId || typeof interrupt.actorId !== "string") return null;
  const [run] = await db.select({ stoppedAt: sql<string | null>`${heartbeatRuns.resultJson}#>>'{personStop,requestedAt}'`, resultId: nativeRunFinalizations.resultId,
    owned: sql<boolean>`coalesce(${nativeRunFinalizations.leaseExpiresAt} > clock_timestamp(), false)`, ownerBootId: nativeRunFinalizations.controllerBootId,
    history: nativeRunFinalizations.recoveryHistory })
    .from(heartbeatRuns).innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id),
      eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId)))
    .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.status, "running")));
  if (!run?.stoppedAt || run.resultId) return null;
  const later = { again: Date.now() + INTERRUPTED_TURN_END_MS };
  // Only the run's own server judges. Another one can't tell a server that was killed from one at work: on paper it holds the run until its lease ends.
  if (!run.owned || run.ownerBootId !== currentControllerBootId()) return later;
  // A server that takes the run over notes where the events stood, and each one that starts to drive it writes the event named here. What comes after both
  // of them and has a source event id, the Runner has reported to the run's present owner.
  const mine = and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId));
  const [heard] = await db.select({ at: heartbeatRunEvents.createdAt }).from(heartbeatRunEvents).where(and(mine, isNotNull(heartbeatRunEvents.sourceEventId),
    sql`${heartbeatRunEvents.seq} > coalesce((select max(taken.seq) from heartbeat_run_events taken where taken.company_id = ${companyId} and taken.run_id = ${runId}
      and taken.event_type = ${PROCESS_START_REQUESTED}), 0)`, gt(heartbeatRunEvents.seq, lastRecoveryClaimResume(run.history ?? [])?.watermark ?? 0))).orderBy(asc(heartbeatRunEvents.seq)).limit(1);
  if (!heard) return later;
  // A second press renews the queue's time, never the turn's.
  const asked = Math.max(heard.at.getTime(), Math.min(...[run.stoppedAt, interrupt.requestedAt].map(at => Date.parse(String(at))).filter(Number.isFinite)));
  if (!await readActiveNativeTurn(db, companyId, runId)) return null;
  if (Date.now() - asked < INTERRUPTED_TURN_END_MS) return { again: asked + INTERRUPTED_TURN_END_MS };
  // What the Runner wrote before the limit can still be on its way into the database, and the turn's end behind it.
  const [last] = await db.select({ at: heartbeatRunEvents.createdAt, written: sql<string | null>`${heartbeatRunEvents.payload}#>>'{prpEvent,emittedAt}'` })
    .from(heartbeatRunEvents).where(and(mine, isNotNull(heartbeatRunEvents.sourceEventId))).orderBy(desc(heartbeatRunEvents.seq)).limit(1);
  if (last && Date.now() - last.at.getTime() < STILL_ARRIVING_MS && Date.parse(String(last.written)) < asked + INTERRUPTED_TURN_END_MS) return { again: Date.now() + 1_000 };
  const target = parseObject(interrupt.target);
  return { cancel: queueInterruptCancelOptions({ issueId: input.issueId, actor: { actorType: "user", actorId: interrupt.actorId },
    send: { queueId: input.queueId, ...(typeof target.commentId === "string" ? { target: target as QueueToSend["target"] } : {}) } }) };
}

/** The answer now: what cancels the run, or null. */
export async function overdueInterrupt(...input: Parameters<typeof checkInterrupt>) {
  const now = await checkInterrupt(...input);
  return now && "cancel" in now ? now.cancel : null;
}

/**
 * One process: the person's Stop mark, then Stop's interrupt. Pi hands back the steered messages it had
 * not used, and only a personStop mark settles that hand-back (person-stop-before-turn.ts), as it does
 * for the routed Stop above. An interrupt that does not land removes the mark; the caller cancels the run.
 * An Interrupt keeps the mark when nobody answered: the Runner can be gone, and then the run ends without a cancel.
 */
async function stopTurnAsPersonStop(db: Db, run: typeof heartbeatRuns.$inferSelect, userId: string | null,
  interrupt?: { issueId: string; send: QueueToSend; pressedAt: string }): Promise<true | "no_turn" | "not_interrupted"> {
  const scope = and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId));
  const mark = JSON.stringify({ requestedAt: interrupt?.pressedAt ?? new Date().toISOString(), userId, ...(interrupt ? { sendsQueue: interrupt.send } : {}) });
  const result = interrupt && userId ? withInterruptMarks({ ...interrupt, userId }) : sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb)`;
  const [claimed] = await db.update(heartbeatRuns).set({
    resultJson: sql`${result} || jsonb_build_object('personStop', ${mark}::jsonb)`,
  }).where(and(scope, eq(heartbeatRuns.status, "running"), sql`${heartbeatRuns.resultJson}->'personStop' is null`))
    .returning({ id: heartbeatRuns.id });
  if (!claimed) {
    // A Stop (or an overlapping Pause) is already ending this turn: let it, rather than cancel the run. An Interrupt is the newer word, and says so.
    if (interrupt) await interruptNativeTurn({ runId: run.id, reason: "person_stop", timeoutMs: PAUSE_TURN_INTERRUPT_MS, endsWithinMs: INTERRUPTED_TURN_ENDS_WITHIN_MS }).catch(() => null);
    const [current] = await db.update(heartbeatRuns).set({ resultJson: result })
      .where(and(scope, eq(heartbeatRuns.status, "running"), sql`${heartbeatRuns.resultJson}->'personStop' is not null`)).returning({ id: heartbeatRuns.id });
    return current ? true : "no_turn";
  }
  const outcome = await interruptNativeTurn({ runId: run.id, reason: "person_stop", timeoutMs: PAUSE_TURN_INTERRUPT_MS,
    ...(interrupt ? { endsWithinMs: INTERRUPTED_TURN_ENDS_WITHIN_MS } : {}) })
    .catch(error => interrupt && !runnerRefusedInterrupt(error) ? "unanswered" as const : null);
  if (outcome && outcome !== "no_turn") return true;
  await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} - 'personStop' - ${interrupt ? interruptKeys : sql`array[]::text[]`}` })
    .where(and(scope, sql`${heartbeatRuns.resultJson}->'personStop' = ${mark}::jsonb`));
  return outcome ?? "not_interrupted";
}

async function stopPauseTurn(db: Db, run: typeof heartbeatRuns.$inferSelect): Promise<boolean> {
  const runId = run.id;
  const scope = and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, run.companyId));
  // Let a result accepted under 30 s ago finish, using its recorded acceptance time.
  const accepted = sql`coalesce(${nativeRunResults.createdAt}, (select min(${heartbeatRunEvents.createdAt})
    from ${heartbeatRunEvents} where ${heartbeatRunEvents.runId} = ${heartbeatRuns.id}
    and ${heartbeatRunEvents.companyId} = ${heartbeatRuns.companyId} and ${heartbeatRunEvents.eventType} = 'run.result.accepted'))`;
  const finishing = async () => {
    const [current] = await db.select({ status: heartbeatRuns.status, resultId: nativeRunFinalizations.resultId,
      phase: nativeRunFinalizations.phase,
      ageMs: sql<number | null>`(extract(epoch from (now() - ${accepted})) * 1000)::float8` }).from(heartbeatRuns)
      .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id),
        eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId)))
      .leftJoin(nativeRunResults, and(eq(nativeRunResults.id, nativeRunFinalizations.resultId),
        eq(nativeRunResults.companyId, heartbeatRuns.companyId))).where(scope);
    return current?.status === "running" && !!current.resultId && current.phase !== "committed" &&
      current.phase !== "terminal_failure" && current.ageMs !== null && current.ageMs < ACCEPTED_RESULT_FINISH_MS;
  };
  const mark = sql`${heartbeatRuns.resultJson}->'pauseTurnStop'`;
  const clearMark = (saved: unknown, onlyAfterGrace: boolean) => db.update(heartbeatRuns).set({
    resultJson: sql`${heartbeatRuns.resultJson} - 'pauseTurnStop'`,
  }).where(and(scope, eq(heartbeatRuns.status, "running"), sql`${mark} = ${JSON.stringify(saved)}::jsonb`, onlyAfterGrace
    ? sql`now() - (${mark}->>'requestedAt')::timestamptz >= ${`${PAUSE_TURN_INTERRUPT_MS} milliseconds`}::interval` : undefined))
    .returning({ id: heartbeatRuns.id });
  // The owning controller has already interrupted this turn. A different controller has no local
  // session to interrupt; falling through to cancel here would cut off the owner's settlement.
  const stop = parseObject(run.resultJson?.personStop);
  const interrupt = parseObject(stop.interrupt);
  if (interrupt.state === "acknowledged" && typeof interrupt.turnId === "string") {
    const active = await readActiveNativeTurn(db, run.companyId, runId);
    if (!active || active === interrupt.turnId) return true;
  }
  if (await finishing()) return true;
  const saved = run.resultJson?.pauseTurnStop;
  if (saved) return (await clearMark(saved, true)).length === 0;
  if (!processMayOwnRuns()) return Boolean(await readActiveNativeTurn(db, run.companyId, runId));
  const [claimed] = await db.update(heartbeatRuns).set({
    resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) ||
      jsonb_build_object('pauseTurnStop', jsonb_build_object('requestedAt', now()))`,
  }).where(and(scope, eq(heartbeatRuns.status, "running"), sql`${mark} is null`,
    sql`not exists (select 1 from ${nativeRunFinalizations} where ${nativeRunFinalizations.runId} = ${heartbeatRuns.id}
      and ${nativeRunFinalizations.companyId} = ${heartbeatRuns.companyId} and ${nativeRunFinalizations.resultId} is not null)`))
    .returning({ mark: sql<unknown>`${heartbeatRuns.resultJson}->'pauseTurnStop'` });
  if (!claimed) {
    const [current] = await db.select({ marked: sql<boolean>`${mark} is not null` }).from(heartbeatRuns).where(scope);
    return current?.marked === true;
  }
  const outcome = await interruptNativeTurn({ runId, reason: "person_stop", timeoutMs: PAUSE_TURN_INTERRUPT_MS }).catch(() => null);
  if (outcome && outcome !== "no_turn") return true;
  if ((await clearMark(claimed.mark, false)).length === 0) return true;
  return finishing();
}

/**
 * The wake's agent is stopping for an ordinary company pause: the cause saved when the pause
 * started is the company hold alone, with no budget reason, and no other hold has been added
 * since (a resume that already lifted it leaves none). Any other temporary pause saves a person's
 * messages under its own condition; an archive pause, a termination and a person's Stop keep upstream's
 * cancellation.
 */
const ordinaryCompanyPauseSql = sql`exists (select 1 from ${agents} where ${agents.id} = ${agentWakeupRequests.agentId}
  and ${agents.companyId} = ${agentWakeupRequests.companyId} and ${agents.lifecycleState} = 'pausing'
  and ${agents.lifecycleOperation}->'pauseCause'->'holds' = '["company_paused"]'::jsonb
  and ${agents.lifecycleOperation}->'pauseCause'->>'companyPauseReason' is null
  and coalesce(${agents.lifecycleHolds}, '[]'::jsonb) <@ '["company_paused"]'::jsonb)`;

/**
 * The wake's agent is stopping for any other temporary pause: a person's manual Pause (alone or with
 * other holds), a budget hold, a company paused for its budget. An archived company never resumes,
 * so its stop keeps upstream's cancellation.
 */
const otherTemporaryPauseSql = sql`exists (select 1 from ${agents} where ${agents.id} = ${agentWakeupRequests.agentId}
  and ${agents.companyId} = ${agentWakeupRequests.companyId} and ${agents.lifecycleState} = 'pausing'
  and not (coalesce(${agents.lifecycleOperation}->'pauseCause'->'holds', '[]'::jsonb) ? 'company_archived')
  and not (coalesce(${agents.lifecycleHolds}, '[]'::jsonb) ? 'company_archived'))
  and not ${ordinaryCompanyPauseSql}`;

/** A person's own wake still waiting for the agent: queued, or saved, with no run. */
const personWaitingWakeSql = and(
  inArray(agentWakeupRequests.status, ["queued", "deferred_issue_execution"]), isNull(agentWakeupRequests.runId),
  // The same "a person's message" the pausing keep uses (pausing-new-messages.ts).
  personMessageWakeRequestSql,
)!;

/** A person's own comment, without a run, that names its comment and the context its admission replays. */
const personCommentSql = (waiting: SQL) => and(waiting,
  // A chat's inbound receipt resumes through its own live authorization; an Interrupt's queue through its own resume.
  sql`coalesce(${agentWakeupRequests.idempotencyKey}, '') not like 'chat-inbound:%'`,
  sql`${agentWakeupRequests.payload}->'queuedCommentInterrupt' is null`,
  sql`jsonb_typeof(${agentWakeupRequests.payload}->'_paperclipWakeContext') = 'object'`,
  // A person's answer to the agent's own question is kept as a message is. Its wake can name no comment: it stays bound to the message its card took
  // up without presenting it again (question-response-delivery.ts).
  sql`(coalesce(${agentWakeupRequests.payload}->'_paperclipWakeContext'->>'wakeCommentId', ${agentWakeupRequests.payload}->>'commentId') is not null
    or coalesce(${agentWakeupRequests.idempotencyKey}, '') like 'question-response:%')`,
)!;
const personSavedCommentSql = personCommentSql(and(eq(agentWakeupRequests.status, "deferred_issue_execution"), personWaitingWakeSql)!);
/** The same comment while it is still queued, or already saved. */
const personWaitingCommentSql = personCommentSql(personWaitingWakeSql);

/**
 * A person's chat receipt, or an Interrupt's queue, still waiting when any temporary pause stops the
 * agent. Each resumes through its own path (the chat's live authorization, the Interrupt's own resume),
 * whose admission still refuses a paused agent, so the pause's stop keeps it as it is.
 */
export const keptPersonPauseMessageSql = sql`(${personWaitingWakeSql} and (${ordinaryCompanyPauseSql} or ${otherTemporaryPauseSql})
  and (coalesce(${agentWakeupRequests.idempotencyKey}, '') like 'chat-inbound:%'
    or ${agentWakeupRequests.payload}->'queuedCommentInterrupt' is not null))`;

/** The lifted pause sends only the task assignee's saved messages. */
const agentsOwnTaskSql = sql`exists (select 1 from issues saved_issue where saved_issue.company_id = ${agentWakeupRequests.companyId}
  and saved_issue.id::text = ${agentWakeupRequests.payload}->>'issueId'
  and saved_issue.assignee_agent_id = ${agentWakeupRequests.agentId})`;

/**
 * Every person's message a temporary pause keeps for its stopping agent: a chat receipt or an Interrupt's
 * queue (kept as it is), or a comment on the agent's own task, still queued (the pause's stop saves it,
 * `savePauseMessages`) or already saved for the lifted pause. A budget Stop that lands while the agent is
 * pausing (run-control.ts, `cancelPendingWakeupsForBudgetScope`) spares the same messages; the lifted
 * pause admits each once through normal admission, which refuses it while a budget hold stands.
 */
export const pauseKeepsPersonMessageSql = sql`(${keptPersonPauseMessageSql} or (${personWaitingCommentSql}
  and (${ordinaryCompanyPauseSql} or ${otherTemporaryPauseSql}) and ${agentsOwnTaskSql}))`;

/**
 * A pause of any cause but an archived company is temporary, and an accepted message is
 * not a terminal outcome (work-intent-outbox.ts). A person's comment saved behind the run this pause
 * stops, or behind a hold of its own, can lose its release to the pause: the release drain never
 * promotes work behind an acknowledged pause stop, and a hold's one release that fires while the
 * agent is paused is refused without a receipt. A manual Pause pressed as the message is sent, before
 * the run's first turn, otherwise cancels it here: the message never reached the run, so the run's
 * own input save does not carry it. A message still queued when the pause stops the agent, under any
 * temporary cause, is the same accepted work. In the stop's transaction the comment gets the receipt a message
 * refused by the paused company (or paused agent) gets, in place: same wake, actor and comments, with
 * the wait it had kept as `heldWait`. The stop keeps it, and the lifted pause admits it once through
 * normal admission (heartbeat/queue.ts, the pause-lifted pass), which applies any hold still in force.
 */
export async function savePauseMessages(tx: Db, agentIds: string[]) {
  if (agentIds.length === 0) return 0;
  const owedBy = (pause: SQL) => and(inArray(agentWakeupRequests.agentId, agentIds), personWaitingCommentSql, pause,
    sql`coalesce(${agentWakeupRequests.payload}->'executionWait'->>'trigger', '') <> 'pause_lifted'`,
    // A Stop-held answer keeps its own hold: the lifted pause never sends it, only its person's Send or Continue.
    notStopHeldAnswer,
    agentsOwnTaskSql);
  // A person's answer to the agent's own question whose own run, queued and never started, this pause's stop cancelled: nothing of it reached
  // the agent, so its wake waits again, as a person's message still queued at the pause does. Cancelled after this pause began, on a task the
  // agent is assigned, and its run never started. The Pause route stops the same runs beside this pass, and a run's stop commits before its
  // wake's: a wake still queued on its cancelled run is saved here too (the late half of that stop then leaves it: answerLeftItsRun, person-own-wake.ts).
  const answerStoppedBeforeItsRun = and(inArray(agentWakeupRequests.agentId, agentIds), inArray(agentWakeupRequests.status, ["queued", "cancelled"]),
    sql`coalesce(${agentWakeupRequests.idempotencyKey}, '') like 'question-response:%'`, eq(agentWakeupRequests.requestedByActorType, "user"),
    sql`exists (select 1 from heartbeat_runs stopped where stopped.company_id = ${agentWakeupRequests.companyId} and stopped.id = ${agentWakeupRequests.runId}
      and stopped.status = 'cancelled' and stopped.started_at is null
      and exists (select 1 from ${agents} where ${agents.id} = ${agentWakeupRequests.agentId} and ${agents.pausedAt} is not null
        and coalesce(${agentWakeupRequests.finishedAt}, stopped.finished_at) >= ${agents.pausedAt}))`,
    sql`exists (select 1 from issues saved_issue where saved_issue.company_id = ${agentWakeupRequests.companyId}
      and saved_issue.id::text = ${agentWakeupRequests.payload}->>'issueId'
      and saved_issue.assignee_agent_id = ${agentWakeupRequests.agentId})`);
  // Waiting again (queued, no run), it is saved below as a person's waiting message is.
  await tx.update(agentWakeupRequests).set({ status: "queued", runId: null, finishedAt: null, error: null, updatedAt: new Date(),
    // The wait of an earlier pause is over; kept, it would count as saved already and this pause would cancel the answer.
    payload: sql`${agentWakeupRequests.payload} - 'executionWait'` })
    .where(and(answerStoppedBeforeItsRun, or(ordinaryCompanyPauseSql, otherTemporaryPauseSql)));
  const rows = await tx.select({ id: agentWakeupRequests.id, companyId: agentWakeupRequests.companyId })
    .from(agentWakeupRequests).where(or(owedBy(ordinaryCompanyPauseSql), owedBy(otherTemporaryPauseSql)))
    .orderBy(asc(agentWakeupRequests.id)).for("update");
  // Its own path resumes a person's chat receipt or Interrupt queue; a queued one is saved as it is.
  const ownPath = await tx.update(agentWakeupRequests).set({ status: "deferred_issue_execution", updatedAt: new Date() })
    .where(and(inArray(agentWakeupRequests.agentId, agentIds), eq(agentWakeupRequests.status, "queued"), keptPersonPauseMessageSql))
    .returning({ id: agentWakeupRequests.id });
  if (rows.length === 0) return ownPath.length;
  for (const companyId of new Set(rows.map(row => row.companyId))) await notifyDeferredExecutionWork(tx, { companyId });
  const waits = [
    { pause: ordinaryCompanyPauseSql, wait: deferredWorkIntentWait("company.inactive", "Company is not active. Your message is saved.",
      { status: "paused", savedAtPauseStop: true }) },
    { pause: otherTemporaryPauseSql, wait: deferredWorkIntentWait("agent.not_invokable",
      "Agent is not invokable in its current state. Your message is saved.", { status: "paused", reason: "paused", savedAtPauseStop: true }) },
  ];
  let saved = 0;
  for (const { pause, wait } of waits) {
    saved += (await tx.update(agentWakeupRequests).set({
      status: "deferred_issue_execution",
      payload: sql`${agentWakeupRequests.payload} || jsonb_build_object('executionWait', ${JSON.stringify(wait)}::jsonb
        || case when ${agentWakeupRequests.payload} ? 'executionWait'
          then jsonb_build_object('heldWait', ${agentWakeupRequests.payload}->'executionWait') else '{}'::jsonb end)`, updatedAt: new Date(),
    }).where(and(inArray(agentWakeupRequests.id, rows.map(row => row.id)), owedBy(pause))).returning({ id: agentWakeupRequests.id })).length;
  }
  return saved;
}

type PausingAgent = Pick<typeof agents.$inferSelect, "lifecycleState" | "lifecycleHolds" | "lifecycleOperation">;
type QueuedRun = Pick<typeof heartbeatRuns.$inferSelect, "id" | "agentId" | "status" | "startedAt" | "controllerBootId"
  | "controllerLeaseExpiresAt" | "processPid" | "executionStage">;

/**
 * This stop is the agent's own ordinary company pause: the stop is a pause's (`preservePauseDeferred`), its trigger
 * is this agent's lifecycle operation, and that operation's cause is the company hold alone (as `ordinaryCompanyPauseSql`).
 * Any other stop that reaches a pausing agent, such as its manager's termination, keeps upstream's cancellation.
 */
function stopsForOrdinaryCompanyPause(agent: PausingAgent, stop: StopInvocationOptions) {
  const operation = agent.lifecycleOperation;
  const cause = operation?.pauseCause;
  return stop.preservePauseDeferred === true && !!operation?.id && stop.trigger === `lifecycle:${operation.id}`
    && agent.lifecycleState === "pausing" && cause?.holds.length === 1 && cause.holds[0] === "company_paused"
    && cause.companyPauseReason == null && (agent.lifecycleHolds ?? []).every(hold => hold === "company_paused");
}

export function manualOnly(agent: Pick<PausingAgent, "lifecycleOperation"> & { lifecycleHolds?: readonly string[] }) {
  const cause = agent.lifecycleOperation?.pauseCause;
  return cause?.holds.length === 1 && cause.holds[0] === "manual" && cause.companyPauseReason === null &&
    (agent.lifecycleHolds ?? []).every(hold => hold === "manual");
}

/** Queued and never started: no start, controller, process or execution stage. */
function neverStarted(run: QueuedRun) {
  return run.status === "queued" && !run.startedAt && !run.controllerBootId && !run.controllerLeaseExpiresAt
    && run.processPid == null && !run.executionStage;
}

/** The lifecycle stamp and the cancellation pass must agree: a kept comment is not
 * work stopped by this pause. Older promotions can prove the same link from the
 * stopped run's provider handback instead of the promotion's predecessor id. */
export const manualPauseKeepsComment = sql`heartbeat_runs.status = 'queued'
  and heartbeat_runs.started_at is null and heartbeat_runs.controller_boot_id is null
  and heartbeat_runs.controller_lease_expires_at is null and heartbeat_runs.process_pid is null
  and heartbeat_runs.execution_stage is null
  and not exists (select 1 from environment_leases l where l.company_id = heartbeat_runs.company_id and l.heartbeat_run_id = heartbeat_runs.id)
  and exists (select 1 from agent_wakeup_requests w
    join issues task on task.company_id = w.company_id and task.execution_run_id = w.run_id and task.assignee_agent_id = w.agent_id
    join issue_comments message on message.company_id = task.company_id and message.issue_id = task.id
    join heartbeat_runs prior on prior.company_id = task.company_id and prior.native_issue_id = task.id and prior.agent_id = w.agent_id
    where w.company_id = heartbeat_runs.company_id and w.agent_id = heartbeat_runs.agent_id
      and w.run_id = heartbeat_runs.id and w.id = heartbeat_runs.wakeup_request_id
      and w.status = 'queued' and w.reason = 'issue_execution_promoted' and w.requested_by_actor_type = 'user'
      and task.hidden_at is null and task.status not in ('done', 'cancelled')
      and message.id::text = heartbeat_runs.context_snapshot->>'wakeCommentId'
      and message.author_type = 'user' and message.author_user_id = w.requested_by_actor_id and message.deleted_at is null
      and prior.result_json#>>'{personStop,requestedAt}' is not null
      and prior.result_json#>>'{personStop,userId}' <> message.author_user_id
      and (prior.id::text = w.payload->>'promotedAfterPersonStopRunId'
        or prior.result_json->'personStopReadmitted'->>(message.id::text) = w.id::text))`;

/**
 * An ordinary company pause keeps unstarted runs. A manual pause keeps only another person's promoted
 * message after Stop. Neither takes a leased run. The ready step dispatches the same run on Resume.
 */
async function queuedRunsKeptForPause(db: Db, runs: QueuedRun[], stop: StopInvocationOptions, direct = false): Promise<Set<string>> {
  if (!direct && !stop.preservePauseDeferred) return new Set();
  const candidates = runs.filter(neverStarted);
  if (!candidates.length) return new Set();
  const pausing = await db.select({ id: agents.id, lifecycleState: agents.lifecycleState, lifecycleHolds: agents.lifecycleHolds,
    lifecycleOperation: agents.lifecycleOperation }).from(agents)
    .where(inArray(agents.id, [...new Set(candidates.map(run => run.agentId))]));
  const stopping = new Set(pausing.filter(agent => stopsForOrdinaryCompanyPause(agent, stop)).map(agent => agent.id));
  const manual = new Set(pausing.filter(agent => {
    // The worker can finish before the route begins its own sweep. The operation is gone then.
    if (direct && agent.lifecycleState === "paused") return agent.lifecycleHolds.length === 1 && agent.lifecycleHolds[0] === "manual";
    return agent.lifecycleState === "pausing" && manualOnly(agent) &&
      (direct || (agent.lifecycleOperation?.id && stop.trigger === `lifecycle:${agent.lifecycleOperation.id}`));
  }).map(agent => agent.id));
  const check = candidates.filter(run => manual.has(run.agentId));
  const promoted = check.length ? await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .where(and(inArray(heartbeatRuns.id, check.map(run => run.id)), manualPauseKeepsComment)) : [];
  const held = new Set(promoted.map(run => run.id));
  if (!stopping.size) return held; // The manual predicate already checked for a lease.
  const kept = candidates.filter(run => stopping.has(run.agentId) || held.has(run.id));
  if (!kept.length) return new Set();
  const leased = new Set((await db.select({ runId: environmentLeases.heartbeatRunId }).from(environmentLeases)
    .where(inArray(environmentLeases.heartbeatRunId, kept.map(run => run.id)))).map(row => row.runId));
  return new Set(kept.filter(run => !leased.has(run.id)).map(run => run.id));
}

/** The route and the lifecycle worker must agree on which queued runs to leave in place. */
export async function keepQueuedRunForPause(db: Db, runId: string, reason: string, stop: StopInvocationOptions = {}): Promise<boolean> {
  const direct = reason === AGENT_PAUSE_STOP_REASON;
  if (!direct && (reason !== AGENT_LIFECYCLE_STOP_REASON || !stop.preservePauseDeferred)) return false;
  const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
  return Boolean(run) && (await queuedRunsKeptForPause(db, [run!], stop, direct)).has(runId);
}

/** The runs a lifecycle stop waits for, without the queued runs this stop keeps. */
export async function withoutQueuedRunsKeptForCompanyPause<T extends QueuedRun>(db: Db, runs: T[], stop: StopInvocationOptions = {}): Promise<T[]> {
  const kept = await queuedRunsKeptForPause(db, runs, stop);
  return kept.size ? runs.filter(run => !kept.has(run.id)) : runs;
}

/**
 * Kept by an ordinary company pause's stop: the canonical native review repair, which stays
 * queued on its own outbox behind the company pause gate (#1002), and a person's saved comment
 * that already waits on its own hold, whose release admits it under the gates then current.
 */
export const notKeptByCompanyPauseSql = sql`not (${ordinaryCompanyPauseSql} and (${nativeReviewRepairIntentSql}
  or (${personSavedCommentSql} and ${agentWakeupRequests.payload}->'executionWait' is not null)))`;
