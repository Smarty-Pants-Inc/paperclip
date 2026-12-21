import type { Db } from "@paperclipai/db";
import type { StopStalledRun } from "../modules/active-run-watchdog/index.js";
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

/**
 * The silent active-run watchdog's stop for a stalled native run (a tool call that never returns keeps its turn open, so the
 * run stays `running` and the task's messages wait behind it). It ends the run through the product's own system Stop, as a
 * superseded GitHub review is ended (app.ts): the native session is cancelled, and the ordinary run end releases the task,
 * promotes its waiting wakes and lets recovery continue it. Messages steered into the stalled turn that its model never
 * read get their own wakes back, so a fresh run answers them too.
 */
export function createStalledRunStop(db: Db, cancelRun: (runId: string, reason: string, options: CancelRunOptions) =>
  Promise<{ status: string } | null | undefined>): StopStalledRun {
  return async (input) => {
    const message = stalledRunMessage(input.quietMs, input.stopThresholdMs);
    const evidence = {
      lastProgressAt: input.lastProgressAt.toISOString(),
      quietMs: input.quietMs,
      stopThresholdMs: input.stopThresholdMs,
      stoppedAt: input.now.toISOString(),
    };
    const stopped = await cancelRun(input.run.id, message, {
      errorCode: RUN_STALLED_CODE,
      expectedStatus: "running",
      resultJson: { stalledRunStop: evidence },
      eventMessage: message,
      eventPayload: { reason: RUN_STALLED_CODE, ...evidence },
    }).catch((error: unknown) => {
      logger.warn({ err: error, runId: input.run.id }, "Stalled run stop did not settle");
      return null;
    });
    if (stopped?.status !== "cancelled") return false;
    let released: string[] = [];
    const issueId = input.run.sourceIssueId;
    if (issueId) {
      try {
        const unread = await readUnreadSteeredMessages(db, { companyId: input.run.companyId, runId: input.run.id, issueId });
        released = await releaseUnreadSteeredWakes(db, { companyId: input.run.companyId, runId: input.run.id,
          commentIds: unread.map(entry => entry.id), now: input.now });
      } catch (error) {
        logger.warn({ err: error, runId: input.run.id }, "Stalled run stop could not give back its unread steered messages");
      }
    }
    await logActivity(db, {
      companyId: input.run.companyId,
      actorType: "system",
      actorId: "system",
      agentId: input.run.agentId,
      runId: input.run.id,
      action: "heartbeat.stalled_run_stopped",
      entityType: "heartbeat_run",
      entityId: input.run.id,
      details: { source: "recovery.scan_silent_active_runs", sourceIssueId: issueId, ...evidence, releasedSteeredCommentIds: released },
    }).catch((error: unknown) => logger.warn({ err: error, runId: input.run.id }, "Stalled run stop could not record its activity"));
    return true;
  };
}
