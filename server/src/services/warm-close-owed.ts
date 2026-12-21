import { and, eq, inArray, ne, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRuns, type Db } from "@paperclipai/db";
import { HEARTBEAT_RUN_TERMINAL_STATUSES } from "./heartbeat/run-terminal-statuses.js";

/**
 * Lease metadata, written once, before a release that stops and keeps a sandbox closes
 * a warm session held on it: the close is owed, since when, and how many tries failed.
 * It names its lease, so a copy that a provider echoes onto a later lease of the same
 * box owes nothing.
 */
export const WARM_CLOSE_OWED_KEY = "warmCloseOwed";
/** How long a release keeps a sandbox running for a busy or failing warm close, from the mark, before it stops and keeps it. */
export const WARM_CLOSE_HOLD_MS = 5 * 60_000;
export type WarmCloseOwed = { leaseId: string; since: string; failedCloses: number; borrowedCloseBootId?: string };

/** The close this lease owes, when its marker names this lease. */
export function readWarmCloseOwed(lease: { id: string; metadata: Record<string, unknown> | null }): WarmCloseOwed | null {
  const owed = lease.metadata?.[WARM_CLOSE_OWED_KEY];
  if (!owed || typeof owed !== "object" || Array.isArray(owed)) return null;
  const record = owed as Record<string, unknown>;
  if (record.leaseId !== lease.id || typeof record.since !== "string" || !Number.isFinite(Date.parse(record.since))) return null;
  return { leaseId: lease.id, since: record.since,
    ...(typeof record.borrowedCloseBootId === "string" && record.borrowedCloseBootId ? { borrowedCloseBootId: record.borrowedCloseBootId } : {}),
    failedCloses: typeof record.failedCloses === "number" ? record.failedCloses : 0 };
}

/** How long after the hold's end its stopping retry runs, so that retry reads the hold as over. */
const WARM_CLOSE_HOLD_END_MARGIN_MS = 1_000;

/**
 * The retry time for a deferred release of this lease: the backoff's own time, or the end of
 * the warm close hold the lease owes when that is still ahead and comes first. The release that finds the hold
 * over stops and keeps the sandbox, so the task's next run waits the hold and no longer.
 */
export function warmCloseHoldRetryAt(lease: { id: string; metadata: Record<string, unknown> | null }, retryAt: string,
  now = Date.now()): string {
  const owed = readWarmCloseOwed(lease);
  if (!owed) return retryAt;
  const holdEndsAt = Date.parse(owed.since) + WARM_CLOSE_HOLD_MS + WARM_CLOSE_HOLD_END_MARGIN_MS;
  const scheduled = Date.parse(retryAt);
  // Once the hold has ended, the release no longer waits for the close: its own backoff stands.
  if (!Number.isFinite(scheduled) || scheduled <= holdEndsAt || holdEndsAt <= now) return retryAt;
  return new Date(holdEndsAt).toISOString();
}

/**
 * A finished run of this agent on this task whose sandbox is still held for a warm
 * close it owes (running, busy or retried). The task's next run stays queued until that
 * release stops and keeps the sandbox, then resumes it with the saved session. The
 * release bounds the hold (WARM_CLOSE_HOLD_MS from the mark, never renewed).
 */
export async function runOwingWarmClose(db: Db, input: {
  companyId: string; agentId: string; issueId: string; runId: string;
}): Promise<string | null> {
  const [owing] = await db.select({ runId: heartbeatRuns.id }).from(environmentLeases)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, environmentLeases.heartbeatRunId),
      eq(heartbeatRuns.companyId, environmentLeases.companyId)))
    .where(and(
      eq(environmentLeases.companyId, input.companyId),
      eq(environmentLeases.issueId, input.issueId),
      eq(environmentLeases.status, "active"),
      eq(environmentLeases.leasePolicy, "reuse_by_environment"),
      sql`${environmentLeases.metadata}->>'agentId' = ${input.agentId}`,
      sql`${environmentLeases.metadata}->${WARM_CLOSE_OWED_KEY}->>'leaseId' = ${environmentLeases.id}::text`,
      ne(environmentLeases.heartbeatRunId, input.runId),
      inArray(heartbeatRuns.status, [...HEARTBEAT_RUN_TERMINAL_STATUSES]),
    )).limit(1);
  return owing?.runId ?? null;
}
