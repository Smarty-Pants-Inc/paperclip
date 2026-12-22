import { sql, type SQL, type SQLWrapper } from "drizzle-orm";

/** The name of a refusal to give something up, whether the save is gone or can't be checked now. */
export const SAVED_COPY_UNAVAILABLE = "remote_workspace_saved_copy_unavailable";
export const SAVED_COPY_HOLD_KEY = "savedCopyHold";

const RECHECK_MS = { gone: 24 * 60 * 60_000, unknown: 15 * 60_000 } as const;
const DECIDE_MS = 7 * 24 * 60 * 60_000;

/**
 * Why a stopped sandbox is still there: the workspace's current save can't be read back. It bounds
 * the cost of keeping it. The store is asked again at `nextCheckAt` only, and a save that reads back ends the hold. A
 * hold that is still there at `decideBy` is reported to the operator. The date releases nothing by itself.
 */
export interface SavedCopyHold { state: "gone" | "unknown"; since: string; decideBy: string; nextCheckAt: string }

export function readSavedCopyHold(metadata: Record<string, unknown> | null | undefined): SavedCopyHold | null {
  const value = metadata?.[SAVED_COPY_HOLD_KEY] as Partial<SavedCopyHold> | undefined;
  return value && (value.state === "gone" || value.state === "unknown")
    && [value.since, value.decideBy, value.nextCheckAt].every(at => typeof at === "string" && Number.isFinite(Date.parse(at)))
    ? value as SavedCopyHold : null;
}

/** The hold to record now. One that is already there keeps its start and its date. */
export function savedCopyHold(state: SavedCopyHold["state"], now: Date, metadata: Record<string, unknown> | null | undefined): SavedCopyHold {
  const prior = readSavedCopyHold(metadata), at = (ms: number) => new Date(now.getTime() + ms).toISOString();
  return { state, since: prior?.since ?? at(0), decideBy: prior?.decideBy ?? at(DECIDE_MS), nextCheckAt: at(RECHECK_MS[state]) };
}

export const savedCopyHoldTimeSql = (metadata: SQLWrapper, field: "decideBy" | "nextCheckAt"): SQL =>
  sql`(${metadata}->${sql.raw(`'${SAVED_COPY_HOLD_KEY}'`)}->>${sql.raw(`'${field}'`)})::timestamptz`;
