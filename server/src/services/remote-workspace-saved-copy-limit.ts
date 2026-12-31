import { sql } from "drizzle-orm";
import { toolGatewayRateLimitCounters, type Db } from "@paperclipai/db";
import { logger } from "../middleware/logger.js";

const REQUESTS_PER_HOUR = 12_000;
const BYTES_PER_HOUR = 64 * 1024 ** 3;
const MAX_BACKGROUND = 4;
const MAX_CLOSES = 4;
const MAX_STARTS = 4;
const MAX_WAITING = 200;
const HOUR_MS = 3_600_000;
const KIB = 1024;

export class SavedCopyLimit extends Error {
  constructor(companyId: string, limit: "requests" | "bytes" | "waiting" | "close") {
    super("remote_workspace_saved_copy_limit");
    logger.warn({ companyId, limit, code: this.message }, "workspace save check limit reached; deferring verification");
  }
}

let background = 0, closes = 0, starts = 0;
const waiting: Array<() => void> = [];
const waitingStarts = new Set<() => void>();

/** A burst of replacements must not turn into a burst of failed restores. Each waiter
 * has the acquisition's deadline. Hand off a slot directly, in order, or return it. */
async function withStartSlot<T>(signal: AbortSignal, work: (waited: boolean) => Promise<T>): Promise<T> {
  signal.throwIfAborted();
  const waited = starts >= MAX_STARTS;
  if (waited) {
    await new Promise<void>((resolve, reject) => {
      const cancel = () => {
        waitingStarts.delete(enter);
        reject(signal.reason);
      };
      const enter = () => {
        signal.removeEventListener("abort", cancel);
        resolve();
      };
      waitingStarts.add(enter);
      signal.addEventListener("abort", cancel, { once: true });
    });
  } else starts++;
  try {
    signal.throwIfAborted();
    return await work(waited);
  } finally {
    const next = waitingStarts.values().next().value;
    if (next) { waitingStarts.delete(next); next(); }
    else starts--;
  }
}

/** Starts and closes stay independent of one another and of background teardown.
 * All three use the same hourly counters. */
export async function withSavedCopySlot<T>(companyId: string, slot: "close" | "background" | AbortSignal,
  work: (waited: boolean) => Promise<T>): Promise<T> {
  if (typeof slot !== "string") return withStartSlot(slot, work);
  if (slot === "close") {
    if (closes >= MAX_CLOSES) throw new SavedCopyLimit(companyId, "close");
    closes++;
    try { return await work(false); }
    finally { closes--; }
  }
  if (waiting.length >= MAX_WAITING) throw new SavedCopyLimit(companyId, "waiting");
  const waited = background >= MAX_BACKGROUND;
  if (waited) await new Promise<void>(resolve => { waiting.push(resolve); });
  else background++;
  try { return await work(waited); }
  finally {
    const next = waiting.shift();
    if (next) next();
    else background--;
  }
}

/**
 * Reserve a single, non-retrying object request before sending it. Use the shared fixed-window counters
 * with our own keys, never a process clock. Their counts are int4, so round *up* to KiB for each GET.
 * Commit before I/O, even on a timeout or crash. A refused GET rolls both counters back together.
 */
export async function reserveSavedCopyRead(db: Db, companyId: string, bytes = 0): Promise<void> {
  if (!Number.isSafeInteger(bytes) || bytes < 0 || bytes > BYTES_PER_HOUR) throw new SavedCopyLimit(companyId, "bytes");
  const cost = sql`('workspace_save:requests', 1, ${REQUESTS_PER_HOUR}::int)`;
  if (bytes) cost.append(sql`, ('workspace_save:kib', ${Math.ceil(bytes / KIB)}::int, ${BYTES_PER_HOUR / KIB}::int)`);
  const reserve = async (conn: Pick<Db, "execute">) => {
    const rows = await conn.execute<{ counter_key: string }>(sql`
      insert into ${toolGatewayRateLimitCounters} as used
        (company_id, counter_key, window_start_at, window_ms, "limit", count, reset_at)
      select ${companyId}, k, hr, ${HOUR_MS}, allowance, charge, hr + interval '1 hour'
      from (values ${cost}) as costs(k, charge, allowance)
      cross join (select date_trunc('hour', statement_timestamp(), 'UTC') as hr) as period
      on conflict (company_id, counter_key, window_start_at) do update
      set count = used.count + excluded.count, "limit" = excluded."limit", updated_at = statement_timestamp()
      where used.count <= excluded."limit" - excluded.count
      returning counter_key`);
    if (rows.length !== (bytes ? 2 : 1)) {
      throw new SavedCopyLimit(companyId, rows.some(row => row.counter_key === "workspace_save:requests") ? "bytes" : "requests");
    }
  };
  if (bytes) await db.transaction(reserve);
  else await reserve(db);
}
