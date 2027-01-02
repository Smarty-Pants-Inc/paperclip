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

/** Undefined keeps the legacy cutoff. Null means the author did not press Stop.
 * The global last press is not authority to withdraw another person's input. */
export function authorStopPress(result: Record<string, unknown> | null | undefined, author: string) {
  const stop = result?.personStop as { lastUserId?: unknown; byUser?: Record<string,string> } | undefined;
  if (!stop || !stopPress(result, false) || typeof stop.lastUserId !== "string") return undefined;
  if (stop.byUser && Object.hasOwn(stop.byUser, author)) return stop.byUser[author];
  return stop.lastUserId === author ? stopPress(result, false) : null;
}

/** When a person's Stop ended the turn itself: what it hadn't taken in is the Stop's then, and goes back to its sender. A run that was
 * cancelled as a whole keeps the time of the press only (`byCancel`). Nobody gave its messages back, so the run's end does. */
export const turnStoppedAtSql = sql<string | null>`case when ${heartbeatRuns.resultJson}#>'{personStop,byCancel}' = 'true'::jsonb then null
  else ${heartbeatRuns.resultJson}#>>'{personStop,requestedAt}' end`;
export function turnStopped(result: Record<string, unknown> | null | undefined) {
  const stop = result?.personStop as { requestedAt?: unknown; byCancel?: unknown } | null | undefined;
  return typeof stop?.requestedAt === "string" && stop.byCancel !== true;
}

/** When a manual Pause's interrupt went to the turn. The run is not marked as paused if the agent had reported its result before,
 * but what Pi had not read by then comes back all the same. */
export function pauseSentAt(result: Record<string, unknown> | null | undefined) {
  const at = (result?.pauseTurnStop as { requestedAt?: unknown } | undefined)?.requestedAt
    ?? (result?.pauseTurnRequest as { dispatchedAt?: unknown } | undefined)?.dispatchedAt;
  return typeof at === "string" ? at : null;
}

// Merge inside the same guarded write, never a stale read followed by a second update.
export function advancePress(at: string, userId: string | null) {
  const last = sql`${heartbeatRuns.resultJson}#>>'{personStop,lastPressedAt}'`;
  const times = sql`coalesce(${heartbeatRuns.resultJson}#>'{personStop,byUser}', '{}'::jsonb)`;
  const own = userId ? sql`jsonb_build_object('byUser', ${times} || case
    when (${times}->>${userId}::text)::timestamptz >= ${at}::timestamptz then '{}'::jsonb
    else ${JSON.stringify({ [userId]: at })}::jsonb end)` : sql`'{}'::jsonb`;
  return sql`(${own} || case when (${last})::timestamptz >= ${at}::timestamptz then '{}'::jsonb
    else ${JSON.stringify({ lastPressedAt: at, lastUserId: userId })}::jsonb end)`;
}
