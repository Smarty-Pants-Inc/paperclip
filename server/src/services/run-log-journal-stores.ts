import { sql, eq, type SQL } from "drizzle-orm";
import { heartbeatRuns } from "@paperclipai/db";

type RunPatch = Partial<typeof heartbeatRuns.$inferInsert>;
type Seal = "logBytes" | "logSha256" | "lastOutputBytes";
export type RunStatusPatch = Omit<RunPatch, Seal> & { [K in Seal]?: RunPatch[K] | SQL };
export type PieceStore = `s3_logs_v2:${string}`;
export type JournaledRunLogStoreType = "s3_segments" | PieceStore;
export const storeName = /^[a-z0-9][a-z0-9-]{0,30}$/;
const prefix = "s3_logs_v2:";
const pieceWord = new RegExp("^" + prefix + storeName.source.slice(1));
export const pieceStoreWord = (name: string): PieceStore => `${prefix}${name}`;
export function isPieceStore(value: unknown): value is PieceStore {
  return typeof value === "string" && pieceWord.test(value);
}
export function isJournaledRunLogStore(value: unknown): value is JournaledRunLogStoreType {
  return value === "s3_segments" || isPieceStore(value);
}
// Match a specific binding when known. Discovery (including cleanup) must include every named store.
const pieceStoreSql = sql`${heartbeatRuns.logStore} ~ ${sql.raw("'" + pieceWord.source + "'")}`;
/**
 * A log that no server deletes: this form under any store's name, also one that this server does not know, and the word without a name.
 * Wider than `isPieceStore`, which says what this server can open.
 */
const keptWord = "^s3_logs_v2(:|$)";
export const isKeptRunLog = (value: unknown) => typeof value === "string" && new RegExp(keptWord).test(value);
export const keptRunLogSql = sql`${heartbeatRuns.logStore} ~ ${sql.raw(`'${keptWord}'`)}`;
export const journalStoreSql = sql`(${heartbeatRuns.logStore} = 's3_segments' or ${pieceStoreSql})`;
export function matchesLogStore(word: string): SQL;
export function matchesLogStore(word: string, actual: string | null): boolean;
export function matchesLogStore(word: string, actual?: string | null) {
  return actual === undefined ? eq(heartbeatRuns.logStore, word) : actual === word;
}
export function recordedFloor(row: { logStore?: unknown; logBytes?: unknown; lastOutputBytes?: unknown }) {
  const bytes = typeof row.logBytes === "number" ? row.logBytes : undefined;
  return isPieceStore(row.logStore) ? Math.max(bytes ?? 0, Number(row.lastOutputBytes ?? 0)) : bytes;
}
export const knownBytes = sql`greatest(0, ${heartbeatRuns.logBytes}, ${heartbeatRuns.lastOutputBytes})`;
