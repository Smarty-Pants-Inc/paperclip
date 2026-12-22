import { AsyncLocalStorage } from "node:async_hooks";
import type postgres from "postgres";

/** One request's authority. The check locks its durable owner until the enclosing transaction commits. */
export type DatabaseRequestFence = {
  signal: AbortSignal;
  active(): boolean;
  lockOwner(tx: postgres.TransactionSql): Promise<void>;
};
const current = new AsyncLocalStorage<DatabaseRequestFence>();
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
  return current.exit(action);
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
  const [backend] = await tx`select pg_backend_pid() as pid, backend_start::text as started,
    current_setting('transaction_read_only') = 'on' as read_only,
    case when current_setting('lock_timeout')::interval = interval '0'
      or current_setting('lock_timeout')::interval > interval '30s' then set_config('lock_timeout', '30s', true) end
    from pg_stat_activity where pid = pg_backend_pid()`;
  if (!backend) throw new Error("request_transaction_backend_missing");
  signal.throwIfAborted();
  let interrupt: Promise<void> | undefined;
  const abort = () => {
    interrupt = current.exit(async () => {
      const sql = control();
      try {
        // Keep the timestamp as text on the wire: a JS Date loses PostgreSQL's microseconds.
        await sql`select pg_terminate_backend(pid) from pg_stat_activity where datname = current_database()
          and usename = current_user and pid = ${backend.pid} and backend_start = ${backend.started}::text::timestamptz`;
      } finally { await sql.end({ timeout: 1 }); }
    }).catch(() => process.emitWarning("Could not interrupt a fenced request transaction"));
  };
  signal.addEventListener("abort", abort, { once: true });
  try {
    // The authority row is first in the lock order (also used by Stop and takeover), held through COMMIT.
    if (!backend.read_only) await fence.lockOwner(tx);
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
  const fence = requestFence();
  if (!fence) return start(work);
  fence.signal.throwIfAborted();
  return current.exit(() => start(tx => current.run(fence, () => {
    const { client } = tx._.session as { client: postgres.TransactionSql };
    return fenced(client, fence, control, () => work(tx));
  })));
}

// Drizzle uses postgres.js unsafe for every standalone statement. Give it its own transaction, not a
// transaction around the whole request: an upload must not hold the pool while awaiting storage. As in
// prepared-queries.ts, defer dispatch until consumption, after Drizzle has chosen values() or object rows.
type Pending = {
  handler(): void; isRaw?: boolean | "values"; resolve(value: unknown): void; reject(error: unknown): void;
};
function standalone(pending: Pending, client: postgres.Sql, fence: DatabaseRequestFence,
  control: Control, statement: (tx: postgres.TransactionSql) => postgres.PendingQuery<postgres.Row[]>) {
  pending.handler = () => {
    void client.begin(tx => fenced(tx, fence, control, () => {
      const query = statement(tx);
      return pending.isRaw === "values" ? query.values() : pending.isRaw ? query.raw() : query;
    })).then(pending.resolve, pending.reject);
  };
}

export function requestFencedClient(client: postgres.Sql, control: Control): postgres.Sql {
  const begin = ((options: string | ((tx: postgres.TransactionSql) => Promise<unknown>),
    callback?: (tx: postgres.TransactionSql) => Promise<unknown>) => {
    const fence = requestFence();
    const work = typeof options === "string" ? callback! : options;
    const config = typeof options === "string" ? options : "";
    if (!fence) return client.begin(config, work);
    fence.signal.throwIfAborted();
    return client.begin(config, tx => fenced(tx, fence, control, () => work(tx)));
  }) as postgres.Sql["begin"];
  const unsafe = ((...args: Parameters<postgres.Sql["unsafe"]>) => {
    const fence = requestFence();
    if (!fence) return client.unsafe(...args);
    fence.signal.throwIfAborted();
    const pending = client.unsafe(args[0], args[1], { ...args[2], prepare: false });
    standalone(pending as unknown as Pending, client, fence, control, tx => tx.unsafe(...args));
    return pending;
  }) as postgres.Sql["unsafe"];
  return new Proxy(Object.assign(client.bind(null), client, { begin, unsafe }), {
    apply(target, self, args) {
      const result = Reflect.apply(target, self, args);
      const fence = requestFence();
      if (fence && Array.isArray(args[0]?.raw) && result instanceof Promise) {
        fence.signal.throwIfAborted();
        standalone(result as unknown as Pending, client, fence, control, tx => Reflect.apply(tx, self, args));
      }
      return result;
    },
  });
}
