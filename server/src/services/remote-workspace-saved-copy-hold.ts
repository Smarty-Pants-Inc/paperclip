import { sql, type SQL, type SQLWrapper } from "drizzle-orm";
import { logger } from "../middleware/logger.js";

/** The name of a refusal to give something up, whether the save is gone or can't be checked now. */
export const SAVED_COPY_UNAVAILABLE = "remote_workspace_saved_copy_unavailable";
export const SAVED_COPY_HOLD_KEY = "savedCopyHold";
/** When a sandbox was stopped, kept for a cleanup that takes its stop receipt off the lease. */
export const STOPPED_BEFORE_CLEANUP_KEY = "stoppedBeforeCleanupAt";

const RECHECK_MS = { gone: 24 * 60 * 60_000, unknown: 15 * 60_000 } as const;
const DECIDE_MS = 7 * 24 * 60 * 60_000;

/**
 * Why a stopped sandbox is still there: the workspace's current save can't be read back, or the store can't answer.
 * The store is asked again at `nextCheckAt` only, and a save that reads back ends the hold. The hold releases nothing
 * by itself. `stoppedAt` is the first stop on record.
 */
export interface SavedCopyHold { state: "gone" | "unknown"; since: string; nextCheckAt: string; stoppedAt?: string }
type Metadata = Record<string, unknown> | null | undefined;

const time = (value: unknown) => typeof value === "string" && Number.isFinite(Date.parse(value)) ? value : undefined;

export function readSavedCopyHold(metadata: Metadata): SavedCopyHold | null {
  const value = metadata?.[SAVED_COPY_HOLD_KEY] as Partial<SavedCopyHold> | undefined;
  return value && (value.state === "gone" || value.state === "unknown") && time(value.since) && time(value.nextCheckAt)
    ? value as SavedCopyHold : null;
}

/** The first stop that the lease has on record. A later receipt can confirm a sandbox that had stopped long before. */
export function recordedStopAt(metadata: Metadata): string | undefined {
  const queued = metadata?.workspaceRecoveryCleanup as { stopReceipt?: unknown } | undefined;
  const receipts = [metadata?.remoteExecutionTermination, queued?.stopReceipt] as Array<{ state?: unknown; confirmedAt?: unknown } | undefined>;
  return [readSavedCopyHold(metadata)?.stoppedAt, metadata?.[STOPPED_BEFORE_CLEANUP_KEY],
    ...receipts.map(receipt => receipt?.state === "stopped" ? receipt.confirmedAt : undefined)]
    .flatMap(value => time(value) ?? []).sort((a, b) => Date.parse(a) - Date.parse(b))[0];
}

/** The hold to record now. One that is already there keeps its start and its stop. */
export function savedCopyHold(state: SavedCopyHold["state"], now: Date, metadata: Metadata): SavedCopyHold {
  const prior = readSavedCopyHold(metadata), stoppedAt = recordedStopAt(metadata);
  return { state, since: prior?.since ?? now.toISOString(), nextCheckAt: new Date(now.getTime() + RECHECK_MS[state]).toISOString(),
    ...(stoppedAt ? { stoppedAt } : {}) };
}

/**
 * When the operator has to decide. It counts from the stop, because a provider keeps a stopped sandbox's disk for a
 * limited time only. A hold that is still there then is reported.
 */
export function savedCopyDecideBy(metadata: Metadata): Date | null {
  const hold = readSavedCopyHold(metadata);
  return hold && new Date(Date.parse(recordedStopAt(metadata) ?? hold.since) + DECIDE_MS);
}

/** One line each time a sandbox's hold begins or changes its state. `state: gone` is the one that needs a person. */
export function logSavedCopyHold(lease: { id: string; companyId: string; heartbeatRunId: string | null; executionWorkspaceId: string | null },
  hold: SavedCopyHold, prior: SavedCopyHold | null, failureReason?: string) {
  if (prior?.state === hold.state) return;
  logger[hold.state === "gone" ? "error" : "warn"]({ code: SAVED_COPY_UNAVAILABLE, state: hold.state, companyId: lease.companyId, leaseId: lease.id,
    runId: lease.heartbeatRunId, workspaceId: lease.executionWorkspaceId, since: hold.since, ...(failureReason ? { failureReason } : {}) },
  "kept a sandbox instead of destroying it, because its workspace's save can't be read back");
}

/** No hold, or the time has come to ask the store again. */
export const savedCopyHoldDueSql = (metadata: SQLWrapper, now: SQL = sql`now()`): SQL =>
  sql`coalesce((${metadata}->${sql.raw(`'${SAVED_COPY_HOLD_KEY}'`)}->>'nextCheckAt')::timestamptz <= ${now}, true)`;

/** For a release that takes a stop receipt off the lease and leaves the sandbox to a later cleanup: keeps the receipt's time. */
export const keepStopTimeSql = (metadata: SQLWrapper): SQL => sql`case when ${metadata}#>>'{remoteExecutionTermination,state}' = 'stopped'
  and not (${metadata} ? ${STOPPED_BEFORE_CLEANUP_KEY}::text) then jsonb_build_object(${STOPPED_BEFORE_CLEANUP_KEY}::text, ${metadata}#>'{remoteExecutionTermination,confirmedAt}')
  else '{}'::jsonb end`;
