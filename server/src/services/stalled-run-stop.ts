import { and, eq, sql } from "drizzle-orm";
import { heartbeatRuns, type Db } from "@paperclipai/db";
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
 *    its provider made no progress since the scan read it. The mark also keeps automatic steering out of the turn, so a
 *    message given back in step 2 is not steered into the stuck turn again; it is cleared only when step 2 fails.
 * 2. Give back the wakes of messages that were steered into the turn and never read: each goes back to
 *    `deferred_issue_execution` once, behind the run, where the run's end promotes it to a fresh run.
 * 3. End the run through the product's own system Stop, as a superseded GitHub review is ended (app.ts): the native session
 *    is cancelled, and the ordinary run end releases the task, promotes its waiting wakes and lets recovery continue it.
 */
export function createStalledRunStop(db: Db, cancelRun: (runId: string, reason: string, options: CancelRunOptions) =>
  Promise<{ status: string } | null | undefined>): StopStalledRun {
  return async (input) => {
    const { run } = input;
    const message = stalledRunMessage(input.quietMs, input.stopThresholdMs);
    const evidence = {
      lastProgressAt: input.lastProgressAt.toISOString(),
      quietMs: input.quietMs,
      stopThresholdMs: input.stopThresholdMs,
      stoppedAt: input.now.toISOString(),
    };
    const scope = and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId));
    const clearMark = (reason: string) => db.update(heartbeatRuns)
      .set({ resultJson: sql`${heartbeatRuns.resultJson} - 'stalledRunStop'` })
      .where(and(scope, sql`${heartbeatRuns.status} = 'running'`,
        sql`${heartbeatRuns.resultJson} #>> '{stalledRunStop,stoppedAt}' = ${evidence.stoppedAt}`))
      .catch((error: unknown) => logger.warn({ runId: run.id, reason, ...boundedErrorFields(error) }, "Stalled run stop could not clear its mark"));
    try {
      const marked = await db.update(heartbeatRuns).set({
        resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || jsonb_build_object('stalledRunStop', ${JSON.stringify(evidence)}::jsonb)`,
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
        await clearMark("steered_release_failed");
        return false;
      }
    }
    const stopped = await cancelRun(run.id, message, {
      errorCode: RUN_STALLED_CODE,
      expectedStatus: "running",
      resultJson: { stalledRunStop: evidence },
      eventMessage: message,
      eventPayload: { reason: RUN_STALLED_CODE, ...evidence, releasedSteeredCommentIds: released },
    }).catch((error: unknown) => {
      logger.warn({ runId: run.id, ...boundedErrorFields(error) }, "Stalled run stop did not settle");
      return null;
    });
    // The mark stays: the released messages wait behind the run, and automatic steering must not put them back into the
    // stuck turn before the next attempt. A run that ended on its own meanwhile no longer reads the mark.
    if (stopped?.status !== "cancelled") return false;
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
}
