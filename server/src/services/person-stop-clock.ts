import { heartbeatRuns, type Db } from "@paperclipai/db";
import { sql } from "drizzle-orm";

// Board messages use the database clock. Keep its six digits until the comparison:
// a Date rounds both sides down to the start of the same millisecond.
export async function readPressTime(db: Db) {
  const [row] = await db.execute<{ at: string }>(sql`select to_char(clock_timestamp() at time zone 'UTC',
    'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') as at`);
  return row!.at;
}

export function micros(at: string) {
  return Date.parse(at) * 1000 + Number((at.match(/\.(\d+)/)?.[1] ?? "").padEnd(6, "0").slice(3, 6));
}

export function latestPress(...times: (string | null | undefined)[]) {
  let last: string | undefined;
  for (const at of times) if (at && Number.isFinite(micros(at)) && (!last || micros(at) > micros(last))) last = at;
  return last;
}

export function stopPress(result: Record<string, unknown> | null | undefined, first = true) {
  const stop = result?.personStop as { lastPressedAt?: unknown; requestedAt?: unknown } | undefined;
  return typeof stop?.lastPressedAt === "string" ? stop.lastPressedAt
    : first && typeof stop?.requestedAt === "string" ? stop.requestedAt : undefined;
}

// Merge inside the same guarded write, never a stale read followed by a second update.
export function advancePress(at: string, userId: string | null) {
  const last = sql`${heartbeatRuns.resultJson}#>>'{personStop,lastPressedAt}'`;
  return sql`case when (${last})::timestamptz >= ${at}::timestamptz then '{}'::jsonb
    else ${JSON.stringify({ lastPressedAt: at, lastUserId: userId })}::jsonb end`;
}
