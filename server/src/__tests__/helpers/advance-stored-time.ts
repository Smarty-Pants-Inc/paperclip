import { and, eq, ne, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRuns, issueRecoveryActions, type Db } from "@paperclipai/db";
import { automaticRunBrake } from "../../services/recovery/automatic-run-brake.js";

function earlier(value: unknown, ms: number): unknown {
  if (typeof value === "number") return value > 1_500_000_000_000 && value < 4_000_000_000_000 ? value - ms : value;
  if (typeof value === "string") return /^\d{4}-\d\d-\d\dT[\d:.]+Z$/.test(value) ? new Date(Date.parse(value) - ms).toISOString() : value;
  if (Array.isArray(value)) return value.map(entry => earlier(entry, ms));
  if (value && typeof value === "object") return Object.fromEntries(Object.entries(value).map(([key, entry]) => [key, earlier(entry, ms)]));
  return value;
}

class AtWork extends Error {}
/** The database refused a lock in time, or a save or a start is running. */
const gaveWay = (error: unknown): boolean => error instanceof AtWork || Boolean(error && typeof error === "object"
  && ((error as { code?: unknown }).code === "55P03" || gaveWay((error as { cause?: unknown }).cause)));

/** Moves the clock between two transactions of the product, never into one: it gives way after a moment and tries again. If it waited,
 * the database would find a deadlock after a second and could end the product's transaction, which no real clock ever does. Nor while the
 * server saves an ended run's files, which takes seconds: that step compares what it wrote about the box with the row, times included. With
 * other times in it, it can't confirm that the box has stopped, and tries again minutes later. `betweenStarts`: nor while a start is running,
 * whose right to run a jump of minutes would end. `betweenPreparations`: the same, but only for starts that no Runner has yet: a turn whose files
 * are still being saved counts as running too, and can need the time to pass. */
export async function advanceStoredTime(db: Db, ms: number, options: { betweenStarts?: boolean; betweenPreparations?: boolean } = {}) {
  for (const now = Date.now(), until = now + 60_000; ;) {
    try {
      // Asked without a lock first: a save under way needs those rows itself.
      const saves = await savesUnderWay(db);
      if (saves.length && Date.now() < now + 15_000) throw new AtWork("the server is saving a run's files");
      for (const attempt of saves) withoutServer.add(attempt);
      return await moveStoredTime(db, ms, options.betweenStarts ? "any" : options.betweenPreparations ? "prepared" : null);
    } catch (error) {
      if (!gaveWay(error) || Date.now() > until) throw error;
      await new Promise(resolve => setTimeout(resolve, 100));
    }
  }
}

/** Saves on record that no server is making any more, for example of an earlier case that ended meanwhile. Only the clock frees them, so
 * each is waited for once. */
const withoutServer = new Set<string>();
const savesUnderWay = async (db: Pick<Db, "select">) => (await db.select({ attempt: sql<string>`${issueRecoveryActions.evidence}#>>'{systemRecovery,attemptId}'` })
  .from(issueRecoveryActions).where(sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,state}' = 'running'`)).map(row => row.attempt).filter(attempt => !withoutServer.has(attempt));

async function moveStoredTime(db: Db, ms: number, between: "any" | "prepared" | null) {
  const columns = [...await db.execute<{ table: string; column: string }>(sql`select c.table_name as table, c.column_name as column
    from information_schema.columns c join information_schema.tables t on t.table_name = c.table_name and t.table_schema = c.table_schema
    where c.table_schema = 'public' and t.table_type = 'BASE TABLE' and c.data_type = 'timestamp with time zone' and c.is_generated = 'NEVER'`)];
  const tables = new Map<string, string[]>();
  // An environment keeps its times: a start takes another updated_at there for a change of the settings, which nobody made.
  for (const { table, column } of columns) if (table !== "environments") tables.set(table, [...tables.get(table) ?? [], column]);
  await db.transaction(async tx => {
    await tx.execute(sql`set local session_replication_role = replica`);
    await tx.execute(sql`set local lock_timeout = '150ms'`);
    for (const [table, names] of tables) await tx.execute(sql.raw(`update "${table}" set ${names.map(column =>
      `"${column}" = "${column}" - interval '${ms} milliseconds'`).join(", ")}`));
    for (const row of await tx.select().from(environmentLeases))
      await tx.update(environmentLeases).set({ metadata: earlier(row.metadata, ms) as typeof row.metadata, updatedAt: row.updatedAt }).where(eq(environmentLeases.id, row.id));
    // Asked after the rows are locked: a save that is only due, or a start that is only queued, cannot begin before this move is over.
    if ((await savesUnderWay(tx)).length) throw new AtWork("the server is saving a run's files");
    if (between && (await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.status, "running"), between === "any" ? undefined : ne(heartbeatRuns.runtimeMode, "native"))).limit(1)).length) throw new AtWork("a start is running");
    for (const row of await tx.select().from(issueRecoveryActions))
      await tx.update(issueRecoveryActions).set({ evidence: earlier(row.evidence, ms) as typeof row.evidence, updatedAt: row.updatedAt }).where(eq(issueRecoveryActions.id, row.id));
  });
  // The probe guard uses real time; reload its deadlines after advancing stored time.
  automaticRunBrake.reset();
}
