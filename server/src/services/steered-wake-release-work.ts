import { and, asc, gt, inArray, sql } from "drizzle-orm";
import { heartbeatRuns, type Db } from "@paperclipai/db";
import type { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "./delivery-work-notifications.js";
import { registerScopedDeadlineWork } from "./scoped-deadline-work.js";
import { logger } from "../middleware/logger.js";
import { recordSteeredWakeReleaseFailure, releaseUncoveredSteeredWakes } from "./steered-wake-release.js";

/**
 * The scheduler's owner of the steered-message release: a native run that ended with acknowledged steered messages and no recorded decision about them (`steeredWakeReviewed`) is decided
 * here. It covers a release that failed (the work framework retries a failing entry with its own backoff and never drops it), a restart between the run's status commit and its
 * presentation, and a succeeded run whose reply was never presented: such a run is decided when its presentation decision is recorded, or `PRESENTATION_GRACE_MS` after it finished
 * (the grace only waits for a reply still being written; no entry is ever dropped for age). The release is idempotent: its own markers keep it from releasing a message twice.
 */
export const PRESENTATION_GRACE_MS = 30 * 60_000;
const TERMINAL = ["succeeded", "failed", "cancelled", "timed_out", "interrupted"];

type Entry = { id: string; companyId: string; dueAt: number; immediate: boolean };

/** The work's own load and check, apart from its registration (the registration only hands them to the scheduler's work framework). */
export function steeredWakeReleaseWork(db: Db) {
  const cursors = new Map<string, string>();
  return {
    load: async (): Promise<{ rows: Entry[]; complete: boolean }> => {
      const cursor = cursors.get("*");
      const rows = await db.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, status: heartbeatRuns.status, finishedAt: heartbeatRuns.finishedAt,
        presented: sql<boolean>`${heartbeatRuns.resultJson} ? 'presentationDecision'` }).from(heartbeatRuns).where(and(
        sql`${heartbeatRuns.runtimeMode} = 'native'`, inArray(heartbeatRuns.status, TERMINAL),
        sql`${heartbeatRuns.resultJson} ? 'queuedSteeringAcknowledgements'`, sql`not (${heartbeatRuns.resultJson} ? 'steeredWakeReviewed')`,
        cursor ? gt(heartbeatRuns.id, cursor) : undefined)).orderBy(asc(heartbeatRuns.id)).limit(100);
      const complete = rows.length < 100;
      if (complete) cursors.delete("*"); else cursors.set("*", rows.at(-1)!.id);
      const now = Date.now();
      return { rows: rows.map(row => {
        const waits = row.status === "succeeded" && !row.presented;
        const dueAt = waits ? (row.finishedAt?.getTime() ?? now) + PRESENTATION_GRACE_MS : now;
        return { id: row.id, companyId: row.companyId, dueAt: Math.max(dueAt, 0), immediate: dueAt <= now };
      }), complete };
    },
    check: async (entry: Entry): Promise<Entry | null> => {
      const [run] = await db.select({ status: heartbeatRuns.status, finishedAt: heartbeatRuns.finishedAt, reviewed: sql<boolean>`${heartbeatRuns.resultJson} ? 'steeredWakeReviewed'`,
        presented: sql<boolean>`${heartbeatRuns.resultJson} ? 'presentationDecision'` }).from(heartbeatRuns)
        .where(and(sql`${heartbeatRuns.id} = ${entry.id}`, sql`${heartbeatRuns.companyId} = ${entry.companyId}`));
      if (!run || run.reviewed || !TERMINAL.includes(run.status)) return null;
      const graceEnds = (run.finishedAt?.getTime() ?? 0) + PRESENTATION_GRACE_MS;
      if (run.status === "succeeded" && !run.presented && graceEnds > Date.now()) return { ...entry, dueAt: graceEnds, immediate: false };
      try { await releaseUncoveredSteeredWakes(db, { companyId: entry.companyId, runId: entry.id, final: true }); }
      catch (error) {
        logger.error({ error, runId: entry.id }, "could not release uncovered steered wakes");
        await recordSteeredWakeReleaseFailure(db, { companyId: entry.companyId, runId: entry.id, error })
          .catch(markError => logger.error({ error: markError, runId: entry.id }, "could not record a steered wake release failure"));
        throw error;
      }
      return null;
    },
  };
}

export function registerSteeredWakeReleaseWork(db: Db, coordinator: ReturnType<typeof createDeliveryWorkCoordinator>, canRun: () => boolean) {
  const work = steeredWakeReleaseWork(db);
  return registerScopedDeadlineWork<Entry, undefined>(coordinator, {
    queue: DELIVERY_QUEUES.steeredWakeReleases,
    reconstructionIntervalMs: 30_000,
    decodeScope: () => undefined,
    matches: () => true,
    load: work.load,
    check: work.check,
  }, canRun);
}
