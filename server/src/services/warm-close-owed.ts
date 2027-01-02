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
/** While another run's session is the one to close, a held release looks this often whether that happened. */
export const BORROWED_CLOSE_RECHECK_MS = 30_000;
export type WarmCloseOwed = {
  leaseId: string; since: string; failedCloses: number;
  borrowedCloseBootId?: string;
  /** Older holds know only the boot. They cannot accept an empty-registry answer. */
  borrowedCloseRunId?: string;
  /** The owner's answer, in this very mark and by his own clock: that it is there counts, never when. */
  ownerAbsentAt?: string;
};

/** The close this lease owes, when its marker names this lease. */
export function readWarmCloseOwed(lease: { id: string; metadata: Record<string, unknown> | null }): WarmCloseOwed | null {
  const owed = lease.metadata?.[WARM_CLOSE_OWED_KEY];
  if (!owed || typeof owed !== "object" || Array.isArray(owed)) return null;
  const record = owed as Record<string, unknown>;
  if (record.leaseId !== lease.id || typeof record.since !== "string" || !Number.isFinite(Date.parse(record.since))) return null;
  return { leaseId: lease.id, since: record.since,
    ...(typeof record.borrowedCloseBootId === "string" && record.borrowedCloseBootId ? { borrowedCloseBootId: record.borrowedCloseBootId } : {}),
    ...(typeof record.borrowedCloseRunId === "string" ? { borrowedCloseRunId: record.borrowedCloseRunId } : {}),
    ...(typeof record.ownerAbsentAt === "string" && record.ownerAbsentAt ? { ownerAbsentAt: record.ownerAbsentAt } : {}),
    failedCloses: typeof record.failedCloses === "number" ? record.failedCloses : 0 };
}

/** Fork: when a deferred release is tried again: not later than the end of the hold, which ends the wait of the task's next run. */
export function retryWithinWarmCloseHold(retryAt: string, lease: Parameters<typeof readWarmCloseOwed>[0], now = Date.now()): string {
  const owed = readWarmCloseOwed(lease);
  const holdEnds = owed ? Date.parse(owed.since) + WARM_CLOSE_HOLD_MS : 0;
  return holdEnds > now && holdEnds < Date.parse(retryAt) ? new Date(holdEnds).toISOString() : retryAt;
}

/**
 * When a deferred release looks at its lease again. A wait for another run's session is not a failed release: it does not
 * lengthen the backoff. No retry skips past the end of the hold, so the sandbox stops then and not at a later backoff step.
 */
export function heldReleaseRetry(lease: { id: string; metadata: Record<string, unknown> | null }, previousAttempts: number,
  retryAt: (attempts: number) => string, now = Date.now()): { attempts: number; retryAt: string } {
  const owed = readWarmCloseOwed(lease), holdEnds = owed ? Date.parse(owed.since) + WARM_CLOSE_HOLD_MS : 0;
  const borrowed = holdEnds > now && Boolean(owed?.borrowedCloseBootId);
  const attempts = borrowed ? Math.max(1, previousAttempts) : previousAttempts + 1, next = retryAt(attempts);
  if (holdEnds <= now) return { attempts, retryAt: next };
  return { attempts, retryAt: new Date(Math.min(Date.parse(next), holdEnds, borrowed ? now + BORROWED_CLOSE_RECHECK_MS : holdEnds)).toISOString() };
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
