// Fork: with room to spare, a save of an API response does not add up every saved response under the company's lock.
//
// Each server takes the full sum in the background, outside the lock, and remembers it with its snapshot: PostgreSQL's
// own record of the transactions that this sum could see. A save, under the lock, adds only the reservations of the other
// transactions. The result can be above the true total but not below it:
// - The database writes the number of the transaction into every reservation, whichever server or release inserts it, and
//   no statement can set these numbers back.
// - A counted reservation or file can only shrink or go away: a reservation starts at the largest size of a response.
// No clock decides this. A file that is stored without a reservation is missed until the next full sum, which logs it. For
// that case only, a sum older than two intervals is not used.
import { sql } from "drizzle-orm";
import { outsideDatabaseRequestFence, type Db } from "@paperclipai/db";
import { logger } from "../../middleware/logger.js";
import { runnerApiCaptureUsageSql } from "./runner-api-capture-retention.js";

const DEFAULT_REMEASURE_SECONDS = 600;
/** Newer reservations that start the next full sum, however short the time since the last one. */
const REMEASURE_ROWS = 2_000;
/**
 * When a full sum failed or is used up, the next one starts after this part of the interval: 60 s of the 10 minutes. Near
 * the limit every sum is soon used up.
 */
const PAUSE = 1 / 10;
/** A save stops at this many newer reservations. The distance to REMEASURE_ROWS is the time a full sum has. */
const READ_ROWS_MAX = 5_000;
const MAX_COMPANIES = 10_000;

type Measure = { bytes: number; snapshot: string; database: string; at: number; newerRows: number; usedUp?: boolean };
type CompanyState = { measure?: Measure; measuring: boolean; startedAt: number };
const companies = new Map<string, CompanyState>();

// A remembered snapshot is worth nothing after a break in the life of the database. A restart, a failover and a copy on
// another machine have another start time. A copy that takes the place of this database has another id. A restore in place
// writes new table files. After a crash the last numbers can be given out again: then PostgreSQL has reset its
// statistics, also when only one of its processes died and the start time is the same.
const databaseSql = sql`concat_ws('/', extract(epoch from pg_postmaster_start_time()), extract(epoch from pg_stat_get_bgwriter_stat_reset_time()),
  (select oid from pg_database where datname = current_database()), pg_relation_filenode('assets'), pg_relation_filenode('runner_api_response_reservations'))`;

/**
 * The reservations that the full sum of `measure` could not see. A snapshot is written `first:next:open,open`: it cannot
 * see the transactions that were open, nor those from `next` on. A number that this database has not reached yet came
 * with a restore from another one, before the sum.
 */
function newerReservationsSql(companyId: string, { snapshot }: Pick<Measure, "snapshot">) {
  const [, next, open] = snapshot.split(":");
  return sql`select reserved_bytes from runner_api_response_reservations where company_id = ${companyId} and inserted_xact is not null
      and inserted_xact >= ${next}::bigint and inserted_xact < pg_snapshot_xmax(pg_current_snapshot())::text::bigint
    union all select reserved_bytes from runner_api_response_reservations where company_id = ${companyId} and inserted_xact is not null
      and inserted_xact = any(${`{${open}}`}::bigint[])`;
}

/** Zero when the operator turned this off. Then every save adds up the full sum, as it did before. */
function remeasureMs(): number {
  const value = process.env.PAPERCLIP_RUNNER_API_CAPTURE_REMEASURE_SECONDS?.trim().toLowerCase();
  if (value === "off") return 0;
  return (value && /^\d{1,4}$/.test(value) ? Number(value) : DEFAULT_REMEASURE_SECONDS) * 1_000;
}

/** The last sixteenth of the limit is left to the full sum. */
function fits(bytes: number, neededBytes: number, maxBytes: number): boolean {
  return bytes + neededBytes <= maxBytes - maxBytes / 16;
}

/** True only when there is certainly room. False says nothing: run the full sum. The caller holds the company's lock. */
export async function runnerApiCaptureCertainlyFits(tx: Db, companyId: string, neededBytes: number, maxBytes: number): Promise<boolean> {
  const state = companies.get(companyId);
  const measure = state?.measure;
  if (!measure || measure.usedUp || performance.now() - measure.at >= 2 * remeasureMs() || !fits(measure.bytes, neededBytes, maxBytes)) return false;
  const [newer] = await tx.execute<{ bytes: string; rows: number; same: boolean }>(sql`select
    coalesce(sum(reserved_bytes), 0)::text as bytes, count(*)::int as rows, ${databaseSql} = ${measure.database} as same
    from (${newerReservationsSql(companyId, measure)} limit ${READ_ROWS_MAX}) newer`);
  if (!newer?.same) {
    if (state!.measure === measure) state!.measure = undefined;
    return false;
  }
  measure.newerRows = newer.rows;
  if (newer.rows < READ_ROWS_MAX && fits(measure.bytes + Number(newer.bytes), neededBytes, maxBytes)) return true;
  measure.usedUp = true; // Until the next full sum, saves do not read the newer reservations for nothing.
  return false;
}

/**
 * Call after a save has its reservation, outside the transaction. Starts the next full sum in the background when the
 * remembered one is missing, used up, older than the interval or behind by REMEASURE_ROWS. Never throws.
 */
export function remeasureRunnerApiCaptures(db: Db, companyId: string): void {
  const interval = remeasureMs();
  if (!interval) return;
  const now = performance.now();
  const state = companies.get(companyId) ?? { measuring: false, startedAt: -Infinity };
  const { measure } = state;
  if (measure && !measure.usedUp && now - measure.at < interval && measure.newerRows < REMEASURE_ROWS) return;
  if (state.measuring) return;
  const good = measure?.at === state.startedAt && !measure.usedUp;
  if (!good && now - state.startedAt < interval * PAUSE) return;
  companies.delete(companyId); // Set again below, so the company that was measured longest ago comes first.
  companies.set(companyId, state);
  if (companies.size > MAX_COMPANIES) companies.delete(companies.keys().next().value!);
  state.measuring = true;
  state.startedAt = now;
  // This work belongs to no single tool call: it must not end, or lose its connection, with the call that started it.
  void outsideDatabaseRequestFence(() => takeMeasure(db, companyId, now, measure)).then(next => { state.measure = next; }, error => {
    logger.warn({ companyId, err: error }, "Could not add up the saved API responses in the background; saves use the last sum or add them up themselves");
  }).finally(() => { state.measuring = false; });
}

async function takeMeasure(db: Db, companyId: string, at: number, last: Measure | undefined): Promise<Measure> {
  // One statement has one snapshot, so the sum and the snapshot that is returned with it belong together.
  const [row] = await db.execute<{ bytes: string; snapshot: string; database: string; newer: string | null }>(sql`select
    (${runnerApiCaptureUsageSql(companyId)})::text as bytes, pg_current_snapshot()::text as snapshot, ${databaseSql} as database,
    ${last ? sql`coalesce((select sum(reserved_bytes) from (${newerReservationsSql(companyId, last)}) newer), 0)::text` : sql`null::text`} as newer`);
  const bytes = Number(row!.bytes);
  if (!Number.isSafeInteger(bytes) || bytes < 0) throw new Error("The sum of the saved API responses is not a valid number");
  if (last && last.database === row!.database && last.bytes + Number(row!.newer) < bytes) {
    logger.error({ companyId, remembered: last.bytes + Number(row!.newer), stored: bytes },
      "Saved API responses take more storage than their reservations say: a file was stored without a reservation");
  }
  return { bytes, snapshot: row!.snapshot, database: row!.database, at, newerRows: 0 };
}
