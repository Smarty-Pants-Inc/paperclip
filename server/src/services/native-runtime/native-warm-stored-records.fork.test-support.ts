// Fork-only test support: every stored record of one task, as a controller restart would read it back, and the
// difference a failed warm close may leave in it. A close that fails records its failure on the owner run; nothing
// else may change, and no stored record may be deleted.
import { and, eq, inArray } from "drizzle-orm";
import { environmentLeases, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations, nativeRunnerCheckpoints,
  nativeRunResults, type Db } from "@paperclipai/db";

export type StoredTaskRecords = Awaited<ReturnType<typeof readStoredTaskRecords>>;

const byKey = <T extends { id?: unknown; runId?: unknown; part?: unknown }>(rows: T[]) =>
  [...rows].sort((a, b) => String(a.id ?? `${a.runId}:${a.part}`).localeCompare(String(b.id ?? `${b.runId}:${b.part}`)));

export async function readStoredTaskRecords(db: Db, input: { companyId: string; issueId: string }) {
  const { companyId, issueId } = input;
  const runs = byKey(await db.select().from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.nativeIssueId, issueId))));
  return {
    runs,
    finalizations: byKey(await db.select().from(nativeRunFinalizations).where(and(
      eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.issueId, issueId)))),
    results: byKey(await db.select().from(nativeRunResults).where(and(
      eq(nativeRunResults.companyId, companyId), eq(nativeRunResults.issueId, issueId)))),
    checkpoints: byKey(await db.select().from(nativeRunnerCheckpoints).where(and(
      eq(nativeRunnerCheckpoints.companyId, companyId), eq(nativeRunnerCheckpoints.issueId, issueId)))),
    events: byKey(await db.select().from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, companyId), inArray(heartbeatRunEvents.runId, runs.map(run => run.id))))),
    leases: byKey(await db.select().from(environmentLeases).where(and(
      eq(environmentLeases.companyId, companyId), eq(environmentLeases.issueId, issueId)))),
    issue: await db.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))),
  };
}

export const WARM_CLOSE_FAILED_EVENT = "native.warm_session_close_failed";

/**
 * The records with the failed closes' own writes on the owner run taken out: their error events, the event
 * counter and update time those events move, and the owner's "provider state not saved" mark. What is left must
 * be equal before and after any number of failed closes and the owner's release.
 */
export function withoutWarmCloseFailureRecords(records: StoredTaskRecords, ownerRunId: string) {
  return {
    ...records,
    events: records.events.filter(event => !(event.runId === ownerRunId && event.eventType === WARM_CLOSE_FAILED_EVENT)),
    runs: records.runs.map(run => {
      if (run.id !== ownerRunId) return run;
      const { nextEventSeq: _seq, updatedAt: _updated, runnerProfileJson, ...rest } = run;
      const { nativeProviderStateUnsaved: _unsaved, ...profile } = (runnerProfileJson ?? {}) as Record<string, unknown>;
      return { ...rest, runnerProfileJson: profile };
    }),
  };
}

export function warmCloseFailureEvents(records: StoredTaskRecords, ownerRunId: string) {
  return records.events.filter(event => event.runId === ownerRunId && event.eventType === WARM_CLOSE_FAILED_EVENT);
}
