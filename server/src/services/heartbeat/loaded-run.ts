import { heartbeatRuns, type Db } from "@paperclipai/db";
import { getTableColumns, sql, type SQL } from "drizzle-orm";

type HeartbeatRun = typeof heartbeatRuns.$inferSelect;
type Executor = Pick<Db, "select">;

// The transaction that wrote the stored row. Every write of the row, in any process, changes it; a lock does not.
const rowVersion = sql<string>`${heartbeatRuns}.xmin::text`;

/** Selects a whole run together with its stored version, for toLoadedRun. */
export const loadedRunColumns = { ...getTableColumns(heartbeatRuns), rowVersion };

/** A run as one committed read returned it. Its nested values are shared with every run handed out from it. */
export type LoadedRun = { readonly run: HeartbeatRun; readonly rowVersion: string };

/** The same run with JSON columns of its own, as another read would give it: a claim adds keys to the context it holds. */
function ownCopy(run: HeartbeatRun): HeartbeatRun {
  return Object.fromEntries(Object.entries(run).map(([key, value]) => [key,
    Array.isArray(value) ? [...value] : value && typeof value === "object" && !(value instanceof Date) ? { ...value } : value,
  ])) as HeartbeatRun;
}

export function toLoadedRun({ rowVersion, ...run }: HeartbeatRun & { rowVersion: string }): LoadedRun {
  return { run: ownCopy(run), rowVersion };
}

/**
 * A claim locks the same waiting run several times, and a run at a limit is tried again and again. Its row is wide (the
 * context alone can be hundreds of kilobytes), so these two steps receive it again only when it changed since `loaded`.
 *
 * Step 1, the lock: a lazy query, so that a caller that sends several locks together keeps their order. Do not await it
 * inside a helper: that would send this lock before the ones listed ahead of it.
 */
export function lockRunRow(tx: Executor, where: SQL | undefined, loaded: LoadedRun | null | undefined, lock?: { noWait: true }) {
  return loaded
    ? tx.select({ id: heartbeatRuns.id, rowVersion }).from(heartbeatRuns).where(where).for("update", lock)
    : tx.select().from(heartbeatRuns).where(where).for("update", lock);
}

/**
 * Step 2: the run as it is under that lock: a copy of `loaded.run` while its stored version is unchanged, else a whole read.
 * That read sees the locked row only in a READ COMMITTED transaction, which every caller uses.
 */
export async function lockedRun(tx: Executor, where: SQL | undefined, rows: Awaited<ReturnType<typeof lockRunRow>>,
  loaded: LoadedRun | null | undefined): Promise<HeartbeatRun | null> {
  const [row] = rows;
  if (!row) return null;
  if (!("rowVersion" in row)) return row;
  if (loaded && row.id === loaded.run.id && row.rowVersion === loaded.rowVersion) return ownCopy(loaded.run);
  const [run] = await tx.select().from(heartbeatRuns).where(where);
  return run ?? null;
}
