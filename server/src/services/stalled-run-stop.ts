import { and, eq, sql } from "drizzle-orm";
import { heartbeatRuns, withDedicatedDbConnection, type Db } from "@paperclipai/db";
import { nativeRunLastProgressAtSql, type StopStalledRun } from "../modules/active-run-watchdog/index.js";
import { logActivity } from "./activity-log.js";
import { readUnreadSteeredMessages } from "./native-runtime/unread-steered-messages.js";
import { releaseUnreadSteeredWakes } from "./steered-wake-release.js";
import type { CancelRunOptions } from "./heartbeat/run-control.js";
import { logger } from "../middleware/logger.js";

export const RUN_STALLED_CODE = "run_stalled";

function duration(ms: number) {
  const minutes = Math.max(1, Math.floor(ms / 60_000));
  const hours = Math.floor(minutes / 60);
  return hours > 0 ? `${hours} h ${minutes % 60} min` : `${minutes} min`;
}

export function stalledRunMessage(quietMs: number, stopThresholdMs: number) {
  return `Paperclip stopped this run: its turn made no progress for ${duration(quietMs)} (the limit is ${duration(stopThresholdMs)}). ` +
    "The task continues in a new run, which also gets the messages that were waiting for this one.";
}

/** Database errors can carry private input in SQL parameters or the driver cause: log only their kind. */
function boundedErrorFields(error: unknown) {
  const code = error instanceof Error ? (error as { code?: unknown }).code : undefined;
  return { errorName: error instanceof Error ? error.name : typeof error, errorCode: typeof code === "string" ? code : undefined };
}

/**
 * The silent active-run watchdog's stop for a stalled native run (a tool call that never returns keeps its turn open, so the
 * run stays `running` and the task's messages wait behind it). Every step is durable and safe to repeat; a step that fails
 * returns false, and the watchdog tries the whole stop again later.
 *
 * 1. Commit the stop decision on the run (`stalledRunStop`), rechecking in the same write that the run is still running and
 *    its provider made no progress since the scan read it. Keep the first decision and append each attempt. An attempt
 *    without an outcome is marked; only a handback failure reopens the turn to automatic steering.
 * 2. Give back the wakes of messages that were steered into the turn and never read: each goes back to
 *    `deferred_issue_execution` once, behind the run, where the run's end promotes it to a fresh run.
 * 3. End the run through the product's own system Stop, as a superseded GitHub review is ended (app.ts): the native session
 *    is cancelled, and the ordinary run end releases the task, promotes its waiting wakes and lets recovery continue it.
 *    Stop's terminal write also records which attempt stopped the run (`stalledRunStopCompleted`).
 */
export function createStalledRunStop(db: Db, cancelRun: (runId: string, reason: string, options: CancelRunOptions) =>
  Promise<{ status: string } | null | undefined>): StopStalledRun {
  const attempt: StopStalledRun = async (input) => {
    const { run } = input;
    const message = stalledRunMessage(input.quietMs, input.stopThresholdMs);
    const evidence = {
      lastProgressAt: input.lastProgressAt.toISOString(),
      quietMs: input.quietMs,
      stopThresholdMs: input.stopThresholdMs,
      stoppedAt: input.now.toISOString(),
    };
    const scope = and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId));
    const result = heartbeatRuns.resultJson;
    // Insert the outcome once, never replace the evidence or an existing outcome.
    const recordOutcome = (outcome: "handback_failed" | "stop_failed" | "stopped") => db.update(heartbeatRuns)
      .set({ resultJson: sql`jsonb_insert(${result}, '{stalledRunStop,attempts,-1,outcome}', to_jsonb(${outcome}::text))` })
      .where(and(scope, sql`${result} #>> '{stalledRunStop,attempts,-1,stoppedAt}' = ${evidence.stoppedAt}`))
      .catch((error: unknown) => logger.warn({ runId: run.id, ...boundedErrorFields(error) }, "Stalled run stop could not record its outcome"));
    try {
      // An older decision without an attempts array is itself the first attempt.
      const marked = await db.update(heartbeatRuns).set({
        resultJson: sql`case when ${result} ? 'stalledRunStop'
          then jsonb_set(${result}, '{stalledRunStop,attempts}',
            coalesce(${result} #> '{stalledRunStop,attempts}', jsonb_build_array(${result}->'stalledRunStop'))
            || jsonb_build_array(${JSON.stringify(evidence)}::jsonb))
          else jsonb_insert(coalesce(${result}, '{}'::jsonb), '{stalledRunStop}',
            ${JSON.stringify({ ...evidence, attempts: [evidence] })}::jsonb) end`,
      }).where(and(scope, sql`${heartbeatRuns.status} = 'running'`,
        // The stored progress time has microseconds; the scan's copy is rounded down to the millisecond.
        sql`${nativeRunLastProgressAtSql} < ${evidence.lastProgressAt}::timestamptz + interval '1 millisecond'`))
        .returning({ id: heartbeatRuns.id });
      if (marked.length === 0) return false;
    } catch (error) {
      logger.warn({ runId: run.id, ...boundedErrorFields(error) }, "Stalled run stop could not record its decision");
      return false;
    }
    const issueId = run.sourceIssueId;
    let released: string[] = [];
    if (issueId) {
      try {
        const unread = await readUnreadSteeredMessages(db, { companyId: run.companyId, runId: run.id, issueId });
        released = await releaseUnreadSteeredWakes(db, { companyId: run.companyId, runId: run.id,
          commentIds: unread.map(entry => entry.id), now: input.now });
      } catch (error) {
        // Nothing is stopped yet: the next attempt gives the messages back first.
        logger.warn({ runId: run.id, ...boundedErrorFields(error) }, "Stalled run stop could not give back its unread steered messages");
        await recordOutcome("handback_failed");
        return false;
      }
    }
    const stopped = await cancelRun(run.id, message, {
      errorCode: RUN_STALLED_CODE,
      expectedStatus: "running",
      // Keep any previously committed Stop fence. Never pass a replacement for stalledRunStop.
      finishRecordedStop: true,
      // Committed in the same write that sets `cancelled`, so the stop's record cannot miss its outcome. A run is
      // cancelled once, so nothing replaces it. Read it with stalledRunStop: the attempt whose `stoppedAt` equals
      // `attemptStoppedAt` stopped the run, whether or not that attempt's own `outcome` below was written.
      resultJson: { stalledRunStopCompleted: { attemptStoppedAt: evidence.stoppedAt, outcome: "stopped" } },
      onSettlementError: error => logger.warn({ runId: run.id, ...boundedErrorFields(error) }, "Stalled run stopped but cleanup failed"),
      eventMessage: message,
      eventPayload: { reason: RUN_STALLED_CODE, ...evidence, releasedSteeredCommentIds: released },
    }).catch((error: unknown) => {
      logger.warn({ runId: run.id, ...boundedErrorFields(error) }, "Stalled run stop did not settle");
      return null;
    });
    // After handback the messages must stay out of the stuck turn, even if Stop needs another attempt.
    if (stopped?.status !== "cancelled") {
      await recordOutcome("stop_failed");
      return false;
    }
    // Best effort, so a normal stop's attempts still end in `stopped`; stalledRunStopCompleted is the record that cannot be missing.
    await recordOutcome("stopped");
    await logActivity(db, {
      companyId: run.companyId,
      actorType: "system",
      actorId: "system",
      agentId: run.agentId,
      runId: run.id,
      action: "heartbeat.stalled_run_stopped",
      entityType: "heartbeat_run",
      entityId: run.id,
      details: { source: "recovery.scan_silent_active_runs", sourceIssueId: issueId, ...evidence, releasedSteeredCommentIds: released },
    }).catch((error: unknown) => logger.warn({ runId: run.id, ...boundedErrorFields(error) }, "Stalled run stop could not record its activity"));
    return true;
  };

  // Two controllers can discover the same unowned run. Stop carries a snapshot of the result into its terminal
  // write, so don't let a second attempt append under it. Only the advisory lock uses this connection: each
  // step commits independently on the ordinary pool, and a crash releases the lock without losing the decision.
  return input => withDedicatedDbConnection(db, lock => lock.transaction(async tx => {
    const key = `stalled-run-stop:${input.run.companyId}:${input.run.id}`;
    const [row] = await tx.execute(sql`select pg_try_advisory_xact_lock(hashtextextended(${key}, 0)) as acquired`);
    return row?.acquired ? attempt(input) : false;
  })).catch((error: unknown) => {
    logger.warn({ runId: input.run.id, ...boundedErrorFields(error) }, "Stalled run stop attempt failed");
    return false;
  });
}
