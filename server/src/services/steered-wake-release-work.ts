import { and, asc, eq, gt, inArray, sql } from "drizzle-orm";
import { companies, heartbeatRuns, type Db } from "@paperclipai/db";
import type { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "./delivery-work-notifications.js";
import { registerScopedDeadlineWork } from "./scoped-deadline-work.js";
import { logger } from "../middleware/logger.js";
import { recordSteeredWakeReleaseFailure, releaseUncoveredSteeredWakes, steeredWakeReleaseFailureCode, steeredWakeReleaseGaveUp,
  STEERED_WAKE_RELEASE_MAX_FAILURES, stopExhaustedSteeredWakeRelease } from "./steered-wake-release.js";
import { decodeSteeredWakeReleaseScope, type SteeredWakeReleaseScope } from "./steered-wake-release-notifications.js";

/**
 * The scheduler's owner of the steered-message release: a native run that ended with acknowledged steered messages and no recorded decision about them (`steeredWakeReviewed`) is decided
 * here. It covers a release that failed (the work framework retries a failing entry with its own backoff and never drops it), a restart between the run's status commit and its
 * presentation, and a succeeded run whose reply was never presented: such a run is decided when its presentation decision is recorded, or `PRESENTATION_GRACE_MS` after it finished
 * (the grace only waits for a reply still being written; no entry is ever dropped for age). The release is idempotent: its own markers keep it from releasing a message twice.
 * The work is told of a run when it becomes eligible (steered-wake-release-notifications.ts), not only at startup.
 */
export const PRESENTATION_GRACE_MS = 30 * 60_000;
const TERMINAL = ["succeeded", "failed", "cancelled", "timed_out", "interrupted"];

type Entry = { id: string; companyId: string; dueAt: number; immediate: boolean };

/** The work's own load and check, apart from its registration (the registration only hands them to the scheduler's work framework). */
export function steeredWakeReleaseWork(db: Db) {
  // The unscoped reload's place: the company it is reading and the last run it returned there.
  let cursor: { companyId: string; afterRunId: string | null } | null = null;
  /** A run the work still has to decide: a native run that ended with acknowledged steered messages and no decision, which the work has not given up on. */
  const undecided = and(sql`${heartbeatRuns.runtimeMode} = 'native'`, inArray(heartbeatRuns.status, TERMINAL),
    sql`${heartbeatRuns.resultJson} ? 'queuedSteeringAcknowledgements'`, sql`not (${heartbeatRuns.resultJson} ? 'steeredWakeReviewed')`,
    sql`(${heartbeatRuns.resultJson}#>>'{steeredWakeReleaseBudget,stoppedAt}') is null`,
    sql`not coalesce(${heartbeatRuns.resultJson}->'steeredWakeReleaseFailure' ? 'gaveUpAt'
      and not (${heartbeatRuns.resultJson}->'steeredWakeReleaseFailure' ? 'settledAt'), false)`);
  /** One company's undecided runs, after a run id: every query that reads runs names its company. */
  const companyRuns = (companyId: string, runId: string | null, afterRunId: string | null, limit: number) => db.select({ id: heartbeatRuns.id,
    companyId: heartbeatRuns.companyId, status: heartbeatRuns.status, finishedAt: heartbeatRuns.finishedAt,
    presented: sql<boolean>`${heartbeatRuns.resultJson} ? 'presentationDecision'` }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId), undecided,
    runId !== null ? eq(heartbeatRuns.id, runId) : undefined, afterRunId ? gt(heartbeatRuns.id, afterRunId) : undefined))
    .orderBy(asc(heartbeatRuns.id)).limit(limit);
  // Reconstruct from the company directory, never by asking the runs table who has private work.
  const nextCompany = (after: string | null) => db.select({ id: companies.id }).from(companies)
    .where(after ? gt(companies.id, after) : undefined).orderBy(asc(companies.id)).limit(1);
  return {
    /** With a scope, only that run (a signal from the write that made it eligible); without one, every run still undecided, one company's page at a time. */
    load: async (scope?: SteeredWakeReleaseScope): Promise<{ rows: Entry[]; complete: boolean }> => {
      let rows: Awaited<ReturnType<typeof companyRuns>> = [];
      let complete = true;
      if (scope) rows = await companyRuns(scope.companyId, scope.runId, null, 1);
      else {
        // Each page reads one company's runs only.
        for (;;) {
          const [company] = cursor?.afterRunId ? [{ id: cursor.companyId }] : await nextCompany(cursor?.companyId ?? null);
          if (!company) { cursor = null; complete = true; break; }
          rows = await companyRuns(company.id, null, cursor?.afterRunId ?? null, 100);
          cursor = rows.length === 100 ? { companyId: company.id, afterRunId: rows.at(-1)!.id } : { companyId: company.id, afterRunId: null };
          complete = false;
          if (rows.length > 0) break;
        }
      }
      const now = Date.now();
      return { rows: rows.map(row => {
        const waits = row.status === "succeeded" && !row.presented;
        const dueAt = waits ? (row.finishedAt?.getTime() ?? now) + PRESENTATION_GRACE_MS : now;
        return { id: row.id, companyId: row.companyId, dueAt: Math.max(dueAt, 0), immediate: dueAt <= now };
      }), complete };
    },
    check: async (entry: Entry): Promise<Entry | null> => {
      const [run] = await db.select({ status: heartbeatRuns.status, finishedAt: heartbeatRuns.finishedAt, reviewed: sql<boolean>`${heartbeatRuns.resultJson} ? 'steeredWakeReviewed'`,
        presented: sql<boolean>`${heartbeatRuns.resultJson} ? 'presentationDecision'`, resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns)
        .where(and(sql`${heartbeatRuns.id} = ${entry.id}`, sql`${heartbeatRuns.companyId} = ${entry.companyId}`));
      if (!run || run.reviewed || !TERMINAL.includes(run.status) || steeredWakeReleaseGaveUp(run.resultJson)) return null;
      const graceEnds = (run.finishedAt?.getTime() ?? 0) + PRESENTATION_GRACE_MS;
      if (run.status === "succeeded" && !run.presented && graceEnds > Date.now()) return { ...entry, dueAt: graceEnds, immediate: false };
      // Debit before dispatch, independently of the release and its failure record. A crash, a
      // second worker, or a rejected diagnostic write cannot reuse the same attempt.
      const scope = { companyId: entry.companyId, runId: entry.id };
      const used = sql`greatest(coalesce((${heartbeatRuns.resultJson}#>>'{steeredWakeReleaseBudget,count}')::int, 0),
        coalesce((${heartbeatRuns.resultJson}#>>'{steeredWakeReleaseFailure,count}')::int, 0))`;
      const [claim] = await db.update(heartbeatRuns).set({
        resultJson: sql`jsonb_set(${heartbeatRuns.resultJson}, '{steeredWakeReleaseBudget}', jsonb_build_object('count', ${used} + 1))`,
      }).where(and(eq(heartbeatRuns.id, scope.runId), eq(heartbeatRuns.companyId, scope.companyId), undecided,
        sql`${used} < ${STEERED_WAKE_RELEASE_MAX_FAILURES}`))
        .returning({ attempt: sql<number>`(${heartbeatRuns.resultJson}#>>'{steeredWakeReleaseBudget,count}')::int` });
      if (!claim) { await stopExhaustedSteeredWakeRelease(db, scope); return null; }
      try { await releaseUncoveredSteeredWakes(db, { ...scope, graceMs: PRESENTATION_GRACE_MS }); }
      catch (error) {
        const code = steeredWakeReleaseFailureCode(error);
        logger.error({ code, runId: entry.id }, "could not release uncovered steered wakes");
        const gaveUp = await recordSteeredWakeReleaseFailure(db, { ...scope, error, notify: false })
          .catch(async markError => {
            logger.error({ code: steeredWakeReleaseFailureCode(markError), runId: entry.id }, "could not record a steered wake release failure");
            if (claim.attempt < STEERED_WAKE_RELEASE_MAX_FAILURES) return false;
            await stopExhaustedSteeredWakeRelease(db, scope);
            return true;
          });
        // Bounded: after STEERED_WAKE_RELEASE_MAX_FAILURES the record says the work gave up, and the entry leaves the work.
        if (gaveUp) { logger.error({ code, runId: entry.id }, "gave up releasing steered wakes after repeated failures"); return null; }
        throw new Error(code);
      }
      // The release decides the grace under the run's lock: a run re-finished after this read is still waiting, so it keeps its entry until its own grace ends.
      const [after] = await db.select({ finishedAt: heartbeatRuns.finishedAt, reviewed: sql<boolean>`${heartbeatRuns.resultJson} ? 'steeredWakeReviewed'` }).from(heartbeatRuns)
        .where(and(sql`${heartbeatRuns.id} = ${entry.id}`, sql`${heartbeatRuns.companyId} = ${entry.companyId}`));
      if (after && !after.reviewed) {
        const dueAt = (after.finishedAt?.getTime() ?? Date.now()) + PRESENTATION_GRACE_MS;
        if (dueAt > Date.now()) return { ...entry, dueAt, immediate: false };
      }
      return null;
    },
  };
}

export function registerSteeredWakeReleaseWork(db: Db, coordinator: ReturnType<typeof createDeliveryWorkCoordinator>, canRun: () => boolean) {
  const work = steeredWakeReleaseWork(db);
  // Registration subscribes immediately. Leave directory reconstruction to the scheduler's first
  // deadline instead of walking companies inline during server startup. A run signal never needs it.
  let registering = true;
  return registerScopedDeadlineWork<Entry, SteeredWakeReleaseScope>(coordinator, {
    queue: DELIVERY_QUEUES.steeredWakeReleases,
    reconstructionIntervalMs: scope => scope ? 0 : 30_000,
    decodeScope: decodeSteeredWakeReleaseScope,
    matches: (entry, scope) => !scope || (entry.id === scope.runId && entry.companyId === scope.companyId),
    load: async scope => {
      if (!scope && registering) {
        registering = false;
        return { rows: [], complete: false };
      }
      return work.load(scope);
    },
    check: work.check,
  }, canRun);
}
