// Fork-only test support: every stored record of one task, as a controller restart would read it back, and the
// difference a failed warm close may leave in it. A close that fails records its failure on the owner run; nothing
// else may change, and no stored record may be deleted.
import { eq } from "drizzle-orm";
import { environmentLeases, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations, nativeRunnerCheckpoints,
  nativeRunResults, type Db } from "@paperclipai/db";

export type StoredTaskRecords = Awaited<ReturnType<typeof readStoredTaskRecords>>;

const byKey = <T extends { id?: unknown; runId?: unknown; part?: unknown }>(rows: T[]) =>
  [...rows].sort((a, b) => String(a.id ?? `${a.runId}:${a.part}`).localeCompare(String(b.id ?? `${b.runId}:${b.part}`)));

export async function readStoredTaskRecords(db: Db, input: { companyId: string; issueId: string }) {
  return {
    runs: byKey(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.nativeIssueId, input.issueId))),
    finalizations: byKey(await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.issueId, input.issueId))),
    results: byKey(await db.select().from(nativeRunResults).where(eq(nativeRunResults.issueId, input.issueId))),
    checkpoints: byKey(await db.select().from(nativeRunnerCheckpoints).where(eq(nativeRunnerCheckpoints.issueId, input.issueId))),
    events: byKey(await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.companyId, input.companyId))),
    leases: byKey(await db.select().from(environmentLeases).where(eq(environmentLeases.issueId, input.issueId))),
    issue: await db.select().from(issues).where(eq(issues.id, input.issueId)),
  };
}

export const WARM_CLOSE_FAILED_EVENT = "native.warm_session_close_failed";

/**
 * The records with the failed closes' own writes on the owner run taken out: their error events, the event
 * counter and update time those events move, and the owner's "provider state not saved" mark. With `closed`, also
 * the record of a close that succeeded. What is left must be equal before and after any number of failed closes
 * and the owner's release.
 */
export function withoutWarmCloseFailureRecords(records: StoredTaskRecords, ownerRunId: string, options: { closed?: boolean } = {}) {
  return {
    ...records,
    finalizations: records.finalizations.map(row => {
      if (!options.closed || row.runId !== ownerRunId) return row;
      const { warmSessionClosed: _closed, ...detail } = (row.failureDetail ?? {}) as Record<string, unknown>;
      return { ...row, failureDetail: Object.keys(detail).length ? detail : null, updatedAt: null };
    }),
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
