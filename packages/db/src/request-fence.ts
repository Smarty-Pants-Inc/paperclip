import { AsyncLocalStorage } from "node:async_hooks";
import type postgres from "postgres";

/** One request's authority. The check locks its durable owner until the enclosing transaction commits.
 * Fork: with `hold` false it is the same check without the lock, for a statement that only reads. */
export type DatabaseRequestFence = {
  signal: AbortSignal;
  active(): boolean;
  checkOwner(tx: postgres.TransactionSql, hold: boolean): Promise<void>;
};
const current = new AsyncLocalStorage<DatabaseRequestFence>();

// Opt-in only. A disconnected reader stops dispatching even inside a nested
// service. It doesn't revoke a run or interrupt an outstanding transaction.
const reader = new AsyncLocalStorage<AbortSignal>();
export function withDatabaseReadSignal<T>(signal: AbortSignal, work: () => T): T {
  signal.throwIfAborted();
  return reader.run(signal, work);
}
// A timer or worker started by a completed request can inherit its async context. Only live handlers and
// unfinished, fenced work belong to the request; independent work must not inherit a settled run's lease.
function requestFence() {
  const fence = current.getStore();
  return fence?.active() ? fence : undefined;
}

/** Fenced standalone queries actually run inside a request transaction. */
export function hasDatabaseRequestFence(): boolean {
  return requestFence() !== undefined;
}

type Control = () => postgres.Sql;

// Fork: work that serves no single request (a shared publisher's timer, and every retry it schedules) must start outside
// the request that happened to wake it. A timer keeps the async context it was created in, so a timer made inside a
// fenced call would run every later flush under that call's fence, and lose them all once that call's lease is gone.
export function outsideDatabaseRequestFence<T>(action: () => T): T {
  return reader.exit(() => current.exit(action));
}

export function withDatabaseRequestFence<T>(fence: DatabaseRequestFence, action: () => T): T {
  return current.run(fence, action);
}

/** A handler can be waiting outside SQL when it is fenced, or inside an open transaction holding locks needed
 * by its successor. Refuse new work and release only that transaction's backend. Keep it reserved until the
 * interrupt has returned: a late interrupt must never hit the next borrower of a pooled connection. */
async function fenced<T>(tx: postgres.TransactionSql, fence: DatabaseRequestFence,
  control: Control, work: () => T): Promise<Awaited<T>> {
  const { signal } = fence;
  signal.throwIfAborted();
  // Bound a lock wait even if a full database cannot accept the interrupt. Keep any shorter lock timeout.
  const [backend] = await tx`select pg_backend_pid() as pid, current_setting('paperclip.backend_start', true) as started,
    current_setting('transaction_read_only') = 'on' as read_only,
    case when current_setting('lock_timeout')::interval = interval '0'
      or current_setting('lock_timeout')::interval > interval '30s' then set_config('lock_timeout', '30s', true) end`;
  // Fork: pg_stat_activity copies the state of every connection, so each asks it only once. The answer is kept in the
  // backend's own session: it ends with the backend, and a rollback only means asking again. Never keep it here by pid.
  // As seconds, to the microsecond: a date's text depends on the session's date style and zone, which can change since.
  const started = backend.started || (await tx`select set_config('paperclip.backend_start', extract(epoch from backend_start)::text, false)
    as started from pg_stat_activity where pid = pg_backend_pid()`)[0]?.started;
  if (!started) throw new Error("request_transaction_backend_missing");
  signal.throwIfAborted();
  let interrupt: Promise<void> | undefined;
  const abort = () => {
    interrupt = current.exit(async () => {
      const sql = control();
      try {
        await sql`select pg_terminate_backend(pid) from pg_stat_activity where datname = current_database()
          and usename = current_user and pid = ${backend.pid} and extract(epoch from backend_start)::text = ${started}`;
      } finally { await sql.end({ timeout: 1 }); }
    }).catch(() => process.emitWarning("Could not interrupt a fenced request transaction"));
  };
  signal.addEventListener("abort", abort, { once: true });
  try {
    // The authority row is first in the lock order (also used by Stop and takeover), held through COMMIT.
    // Fork: a READ ONLY transaction has nothing to commit, so it is checked but holds no lock: a slow one would keep the
    // owner's own lease from being renewed.
    await fence.checkOwner(tx, !backend.read_only);
    signal.throwIfAborted();
    const result = await work();
    signal.throwIfAborted();
    return result;
  } finally {
    signal.removeEventListener("abort", abort);
    await interrupt;
  }
}

// Let Drizzle run SET TRANSACTION before our first SELECT. Re-enter the request on the transaction client,
// after setup, rather than wrapping the driver's begin twice. The outer transaction covers all savepoints.
export function runRequestTransaction<T extends { _: { session: unknown } }>(control: Control,
  start: (callback: (tx: T) => unknown) => unknown, work: (tx: T) => unknown) {
  reader.getStore()?.throwIfAborted();
  const fence = requestFence();
  if (!fence) return start(work);
  fence.signal.throwIfAborted();
  return current.exit(() => start(tx => current.run(fence, () => {
    const { client } = tx._.session as { client: postgres.TransactionSql };
    return fenced(client, fence, control, () => work(tx));
  })));
}

// Fork: whether a standalone statement may run without the owner's lock. The text only proposes; the server decides, by
// refusing a write in the READ ONLY transaction (25006). So the text has to name what the server would let through:
// several commands in one text, and built-in functions that act outside the rows (notices, advisory locks, settings,
// signals to other sessions), all named pg_*, lo_* or set_config. A text that starts in any other way keeps the lock too.
// The writing words only save a refused first try. Two pg_* functions have no effect: pg_input_is_valid only says whether
// a text would convert to a type, and pg_sleep only waits.
const READS = /^[\s(]*(?:select|with)\b/i;
const KEEPS_LOCK = /;|\b(?:pg_(?!(?:catalog|input_is_valid|sleep)\b)\w+|lo_\w+|set_config|insert|update|delete|merge|for\s+(?:no\s+key|key|share))\b/i;
// Prose in a line comment is no SQL. Only this copy loses its comments; the server gets the text as it is. A string and a
// quoted name are passed over whole, so a mark inside one hides nothing. With a backslash, a dollar quote or a block
// comment the scan could be wrong about where a string ends: such a text is judged with its comments.
const UNSURE = /\\|\$\w*\$|\/\*/;
const STRING_NAME_OR_COMMENT = /'[^']*'|"[^"]*"|--[^\r\n]*/g;
function readsOnly(text: string): boolean {
  const judged = !text.includes("--") || UNSURE.test(text) ? text
    : text.replace(STRING_NAME_OR_COMMENT, piece => piece.startsWith("--") ? "" : piece);
  return READS.test(judged) && !KEEPS_LOCK.test(judged);
}

// Drizzle uses postgres.js unsafe for every standalone statement. Give it its own transaction, not a
// transaction around the whole request: an upload must not hold the pool while awaiting storage. As in
// prepared-queries.ts, defer dispatch until consumption, after Drizzle has chosen values() or object rows.
type Pending = {
  handler(): void; isRaw?: boolean | "values"; resolve(value: unknown): void; reject(error: unknown): void;
};
function standalone(pending: Pending, client: postgres.Sql, fence: DatabaseRequestFence,
  control: Control, statement: (tx: postgres.TransactionSql) => postgres.PendingQuery<postgres.Row[]>, reads = false) {
  const run = (readsAlone: boolean) => client.begin(readsAlone ? "read only" : "", tx => fenced(tx, fence, control, () => {
    const query = statement(tx);
    return pending.isRaw === "values" ? query.values() : pending.isRaw ? query.raw() : query;
  }));
  pending.handler = () => {
    // Fork: the refused statement wrote nothing (the server refuses before the first write, and its transaction is
    // rolled back), so it runs once more, under the lock like any write.
    const result = reads ? run(true).catch((error: { code?: unknown } | undefined) => {
      if (error?.code !== "25006") throw error;
      return run(false);
    }) : run(false);
    void result.then(pending.resolve, pending.reject);
  };
}

export function requestFencedClient(client: postgres.Sql, control: Control): postgres.Sql {
  const begin = ((options: string | ((tx: postgres.TransactionSql) => Promise<unknown>),
    callback?: (tx: postgres.TransactionSql) => Promise<unknown>) => {
    reader.getStore()?.throwIfAborted();
    const fence = requestFence();
    const work = typeof options === "string" ? callback! : options;
    const config = typeof options === "string" ? options : "";
    if (!fence) return client.begin(config, work);
    fence.signal.throwIfAborted();
    return client.begin(config, tx => fenced(tx, fence, control, () => work(tx)));
  }) as postgres.Sql["begin"];
  const unsafe = ((...args: Parameters<postgres.Sql["unsafe"]>) => {
    reader.getStore()?.throwIfAborted();
    const fence = requestFence();
    if (!fence) return client.unsafe(...args);
    fence.signal.throwIfAborted();
    const pending = client.unsafe(args[0], args[1], { ...args[2], prepare: false });
    standalone(pending as unknown as Pending, client, fence, control, tx => tx.unsafe(...args), readsOnly(args[0]));
    return pending;
  }) as postgres.Sql["unsafe"];
  return new Proxy(Object.assign(client.bind(null), client, { begin, unsafe }), {
    apply(target, self, args) {
      reader.getStore()?.throwIfAborted();
      const result = Reflect.apply(target, self, args);
      const fence = requestFence();
      if (fence && Array.isArray(args[0]?.raw) && result instanceof Promise) {
        fence.signal.throwIfAborted();
        // Fork: always under the lock. A value of a tagged statement can itself be a piece of SQL, unseen in its text.
        standalone(result as unknown as Pending, client, fence, control, tx => Reflect.apply(tx, self, args));
      }
      return result;
    },
  });
}
