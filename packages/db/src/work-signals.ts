import { sql } from "drizzle-orm";
import postgres from "postgres";
import { randomUUID } from "node:crypto";
import { workSignalDebug } from "./work-signal-debug.js";
import { outsideDatabaseRequestFence } from "./request-fence.js";

// Hints about existing durable queues; process-local by default, with optional
// commit-bound PostgreSQL notifications during controller replacement. No SQL
// triggers, tables, timers, or query replay. Only registered work fetches an XID.
type Listener = (event: "intent" | "settled", hints?: ReadonlySet<string>) => void;
type Transaction = {
  topics: Set<string>; hints: Map<string, Set<string>>; unscoped: Set<string>;
  xid?: Promise<string>; statementPid?: number; uncertain: boolean;
};
type Scope = { key: object; listeners: Map<string, Set<Listener>>; transactions: Set<Transaction>; root: Connection; notificationOrigin: string; notify: boolean;
  reconnectHints?: Map<string, string>; topics?: Map<string, RegisteredTopic>; receiver?: () => string; commitBoundProducer?: boolean;
  notificationDefaults?: NotificationDefaults; outbox?: Outbox };
type Outbox = { active(): boolean; add(payloads: Iterable<string>): void };
type NotificationDefaults = { publishes: (topic: string) => boolean; accepts: (topic: string, role: string) => boolean };
type RegisteredTopic = { payload?: "batch"; selfDelivery?: boolean; accepts: (receiver: string) => boolean };
type Batch = { chunks: string[][]; lastBytes: number; baseBytes: number };
type PendingNotification = { hints: Set<string>; unscoped: boolean; batch?: Batch };
type Context = { scope: Scope; transaction?: Transaction; pending?: Map<string, PendingNotification>; settled?: Array<[string, string | undefined]>; ended?: boolean };
type Connection = { transaction: (...args: any[]) => Promise<any>; execute: (...args: any[]) => Promise<any> };
const contexts = new WeakMap<object, Context>();

function publish(scope: Scope, topic: string, event: "intent" | "settled" = "settled", hints?: ReadonlySet<string>) {
  for (const listener of scope.listeners.get(topic) ?? []) {
    try { listener(event, hints); }
    catch (error) { process.emitWarning(`Database work listener failed: ${String(error)}`); }
  }
}

/** Installed once by createDb; dedicated child pools share their owner's scope. */
export function installDatabaseWorkSignals<T extends Connection>(db: T, owner?: object): T {
  const scope = (owner && contexts.get(owner)?.scope) || { key: {}, listeners: new Map(), transactions: new Set(), root: db, notificationOrigin: randomUUID(), notify: false };
  install(db, { scope });
  return db;
}

function install(connection: Connection, context: Context) {
  contexts.set(connection, context);
  const transaction = connection.transaction;
  connection.transaction = async function (callback, ...options) {
    // Nested savepoints belong to the outermost transaction. Even a released
    // savepoint must not wake a consumer before its parent commits.
    let afterCommit: { outbox: Outbox; payloads: string[] } | undefined, committing = false;
    const state = context.transaction ?? { topics: new Set<string>(), hints: new Map<string, Set<string>>(), unscoped: new Set<string>(), uncertain: false };
    try {
      let level: Context | undefined;
      const result = await transaction.call(this, async (tx: Connection) => {
        const current: Context = { scope: context.scope, transaction: state, pending: new Map(), settled: [] };
        level = current;
        install(tx, current);
        try {
          const value = await callback(tx);
          current.ended = true;
          if (!context.transaction) {
            afterCommit = await flushNotifications(tx, context.scope, current.pending!);
            committing = true;
          }
          return value;
        } finally { current.ended = true; }
      }, ...options);
      if (context.pending && level?.pending) {
        for (const [topic, notification] of level.pending) mergeNotification(context.scope, context.pending, topic, notification);
      }
      if (context.transaction) context.settled?.push(...level?.settled ?? []);
      else for (const [topic, hint] of level?.settled ?? []) publish(context.scope, topic, "settled", hint === undefined ? undefined : new Set([hint]));
      if (!context.transaction) context.scope.transactions.delete(state);
      afterCommit?.outbox.add(afterCommit.payloads);
      return result;
    } catch (error) {
      // The answer to COMMIT can be lost although it went through. A hint too many only makes somebody look.
      if (committing) afterCommit?.outbox.add(afterCommit.payloads);
      if (!context.transaction) {
        // An XID is known before the first opted-in write can execute. If
        // acquisition itself failed there cannot be a corresponding write.
        if (state.xid) state.uncertain = true;
        else context.scope.transactions.delete(state);
      }
      throw error;
    } finally {
      if (!context.transaction) for (const topic of state.topics) publish(context.scope, topic, "settled", state.hints.get(topic));
    }
  };
}

/** Await BEFORE the queue write, on its transaction. Nested transactions work. */
export async function signalDatabaseWork(connection: object, topic: string, hint?: string): Promise<void> {
  const context = contexts.get(connection);
  if (!context) return; // Lightweight service test doubles have no DB lifecycle.
  const state = context.transaction;
  if (!state) throw new Error("Database work must be registered inside a transaction");
  if (workSignalDebug.enabled) workSignalDebug.signal(topic, hint, signalDatabaseWork);
  if (context.scope.commitBoundProducer) {
    publishDatabaseWorkSettled(connection, topic, hint);
    return;
  }
  registerIntent(context.scope, state, topic, hint);
  if (!state.xid) {
    state.xid = (connection as Connection).execute(sql`select pg_current_xact_id()::text as xid`)
      .then((rows: { xid: string }[]) => rows[0]!.xid);
  }
  // Keep a failed acquisition distinguishable from an uncertain queue write.
  try { await state.xid; }
  catch (error) { state.xid = undefined; throw error; }
  if (notifies(context.scope, topic)) notifyAtCommit(context, topic, hint);
}

function registerIntent(scope: Scope, state: Transaction, topic: string, hint?: string) {
  state.topics.add(topic);
  // Broad invalidation dominates scoped hints, regardless of their order or
  // nested savepoint. Settlement and uncertain-outcome reconciliation use the
  // same aggregate; a sampled consumer must not hide overflow consumers.
  if (hint === undefined) {
    state.unscoped.add(topic);
    state.hints.delete(topic);
  } else if (!state.unscoped.has(topic)) {
    let hints = state.hints.get(topic);
    if (!hints) state.hints.set(topic, hints = new Set());
    hints.add(hint);
  }
  scope.transactions.add(state);
  publish(scope, topic, "intent", state.hints.get(topic));
}

/** For hints about existing work, not queue inserts. The caller must include the
 * payloads in the guarded write itself. Return the driver's pending query
 * directly, without an async wrapper or a prepared retry. Bind backendPid
 * as text and require a matching pg_backend_pid() before writing. A pooler
 * may give the driver a synthetic PID; that must take the XID path instead. */
export async function withDatabaseWorkStatement<T extends postgres.Row[]>(
  owner: object, hints: readonly (readonly [string, string])[],
  execute: (payloads: string[], backendPid: { toString(): string }) => postgres.PendingQuery<T>,
): Promise<postgres.RowList<T>> {
  const context = contexts.get(owner);
  if (!context) return execute([], { toString: () => "0" });
  if (context.transaction) throw new Error("Expected an autocommit work statement");
  const { scope } = context;
  const state: Transaction = { topics: new Set(), hints: new Map(), unscoped: new Set(), uncertain: false };
  const pending = new Map<string, PendingNotification>();
  try {
    for (const [topic, hint] of hints) {
      if (!scope.commitBoundProducer) registerIntent(scope, state, topic, hint);
      if (notifies(scope, topic)) notifyAtCommit({ scope, pending }, topic, hint);
    }
    // In postgres.js 3.4.9 Connection.execute sets Query.state before Bind
    // serializes text parameters. Capture just that PID, never the query or
    // the rest of the connection state. Missing identity fails closed in SQL.
    const outbox = activeOutbox(scope);
    const payloads = notificationPayloads(scope, pending);
    let query: postgres.PendingQuery<T>;
    const pidOfQuery = () => {
      const pid = (query as { state?: { pid: number } | null })?.state?.pid;
      return pid && Number.isSafeInteger(pid) && pid > 0 && pid <= 0x7fffffff ? pid : undefined;
    };
    let boundPid: number | undefined;
    query = execute(outbox ? [] : payloads, {
      toString() {
        boundPid ??= pidOfQuery();
        return String(boundPid ?? 0);
      },
    });
    try {
      const rows = await query;
      outbox?.add(payloads);
      return rows;
    } catch (error) {
      if (!(error instanceof postgres.PostgresError)) outbox?.add(payloads);
      // A server error aborts the statement. Losing the socket does not.
      const pid = boundPid ?? pidOfQuery();
      if (pid && !(error instanceof postgres.PostgresError)) {
        state.statementPid = pid;
        state.uncertain = true;
      }
      throw error;
    }
  } finally {
    // As with an explicit transaction, wake now so consumers reconcile.
    // Pending remains true across that wake until the final invalidation.
    if (!state.uncertain) scope.transactions.delete(state);
    for (const [topic, hint] of hints) publish(scope, topic, "settled", new Set([hint]));
  }
}

export function useCommitBoundDatabaseWorkSignals(owner: object): void {
  const scope = contexts.get(owner)?.scope;
  if (!scope) throw new Error("Commit-bound work signals require createDb");
  scope.commitBoundProducer = true;
}

export function primeDatabaseWorkTransactionId(connection: object, xid: string): void {
  const state = contexts.get(connection)?.transaction;
  if (state && !state.xid) state.xid = Promise.resolve(xid);
}

function pendingNotification(context: Context, topic: string): PendingNotification {
  if (!validTopic(topic)) throw new Error("Invalid database work topic");
  if (context.ended) throw new Error("Database work was signalled after its transaction or savepoint ended");
  let pending = context.pending!.get(topic);
  if (!pending) context.pending!.set(topic, pending = { hints: new Set(), unscoped: false });
  return pending;
}

function markUnscoped(pending: PendingNotification): void {
  pending.unscoped = true;
  pending.hints.clear();
  pending.batch = undefined;
}

function notifyAtCommit(context: Context, topic: string, hint: string | null | undefined): void {
  const pending = pendingNotification(context, topic);
  if (hint === undefined || context.scope.receiver && context.scope.topics?.get(topic)?.payload === "batch") markUnscoped(pending);
  else if (hint !== null && !pending.unscoped) pending.hints.add(hint);
}

function appendBatch(scope: Scope, topic: string, pending: PendingNotification, items: Iterable<string>): void {
  if (pending.unscoped) return;
  const baseBytes = Buffer.byteLength(hintedNotification(scope, topic, []));
  const batch = pending.batch ??= { chunks: [[]], lastBytes: baseBytes, baseBytes };
  for (const item of items) {
    if (pending.hints.has(item)) continue;
    const bytes = Buffer.byteLength(JSON.stringify(item));
    if (bytes > 7000) { markUnscoped(pending); return; }
    let chunk = batch.chunks.at(-1)!;
    if (batch.lastBytes + bytes + (chunk.length ? 1 : 0) >= MAX_RECEIVED_NOTIFICATION_LENGTH) {
      if (batch.chunks.length >= 32) { markUnscoped(pending); return; }
      batch.chunks.push(chunk = []);
      batch.lastBytes = batch.baseBytes;
    }
    batch.lastBytes += bytes + (chunk.length ? 1 : 0);
    chunk.push(item);
    pending.hints.add(item);
  }
}

function mergeNotification(scope: Scope, pending: Map<string, PendingNotification>, topic: string, notification: PendingNotification) {
  const existing = pending.get(topic);
  if (!existing) { pending.set(topic, notification); return; }
  if (notification.unscoped) markUnscoped(existing);
  if (existing.unscoped) return;
  if (notification.batch) appendBatch(scope, topic, existing, notification.hints);
  else for (const hint of notification.hints) existing.hints.add(hint);
}

function notificationPayloads(scope: Scope, pending: Map<string, PendingNotification>) {
  return [...pending].flatMap(([topic, { hints, unscoped, batch }]) =>
    unscoped || hints.size === 0 ? [notification(scope, topic)]
      : batch ? batch.chunks.map(chunk => hintedNotification(scope, topic, chunk)) : hintedNotifications(scope, topic, hints));
}

/** Sends what belongs into this commit, and returns the hints that go out after it. */
async function flushNotifications(connection: Connection, scope: Scope, pending: Map<string, PendingNotification>) {
  if (pending.size === 0) return;
  const outbox = activeOutbox(scope);
  // A batch carries data, not only "look here". It stays in the commit.
  const data = outbox ? new Map([...pending].filter(([, { batch }]) => batch)) : pending;
  if (data.size > 0) await connection.execute(sql`select pg_notify(${DATABASE_WORK_CHANNEL}, payload)
    from jsonb_array_elements_text(${JSON.stringify(notificationPayloads(scope, data))}::jsonb) as notification(payload)`);
  return outbox && data.size < pending.size
    ? { outbox, payloads: notificationPayloads(scope, new Map([...pending].filter(([, { batch }]) => !batch))) } : undefined;
}

const activeOutbox = (scope: Scope) => scope.outbox?.active() ? scope.outbox : undefined;
const OUTBOX_INTERVAL_MS = 10, OUTBOX_STATEMENT_PAYLOADS = 1_000, OUTBOX_MAX_PAYLOADS = 20_000;

/**
 * Fork: send hints after their commit, not in it. A transaction that notifies takes one lock of the whole
 * database cluster at its commit and holds it until the WAL is on disk, so all such commits go one after the
 * other and none shares a flush: about one commit per flush, however many write. Here a server collects the
 * hints of its finished transactions and sends them at most every 10 ms in one statement that writes nothing
 * else, so the lock is held for microseconds.
 *
 * A server that dies between a commit and its hint loses that hint, never the row. So `active` must be true only
 * while other servers would notice this server's end and then reconcile (reconcileDatabaseWorkNotifications).
 * Otherwise, and without this call, hints stay in the commit.
 */
export function sendDatabaseWorkHintsAfterCommit(owner: object, options: {
  active: () => boolean;
  send: (payloads: string[]) => Promise<unknown>;
  onError?: (error: unknown) => void;
}): { flush(): Promise<void>; stop(): Promise<void> } {
  const scope = contexts.get(owner)?.scope;
  if (!scope) throw new Error("Database work notifications require createDb");
  if (scope.outbox) throw new Error("Database work hints already go out after the commit");
  // The same words said twice within 10 ms are one hint. The order is kept.
  let queued = new Set<string>(), sending: Promise<void> | undefined, timer: ReturnType<typeof setTimeout> | undefined;
  let lastAt = 0, failures = 0, stopped = false;
  function schedule() {
    if (stopped || timer || sending || queued.size === 0) return;
    const wait = failures > 0 ? Math.min(1_000, 25 * 2 ** failures) : Math.max(0, lastAt + OUTBOX_INTERVAL_MS - Date.now());
    // A timer keeps the context it was made in. This one serves no single request.
    timer = outsideDatabaseRequestFence(() => setTimeout(() => { timer = undefined; void flush(); }, wait));
  }
  function flush(): Promise<void> {
    if (sending) return sending;
    if (queued.size === 0) return Promise.resolve();
    clearTimeout(timer); timer = undefined;
    const batch = [...queued].slice(0, OUTBOX_STATEMENT_PAYLOADS);
    for (const payload of batch) queued.delete(payload);
    lastAt = Date.now();
    sending = Promise.resolve().then(() => outsideDatabaseRequestFence(() => options.send(batch))).then(() => { failures = 0; }, error => {
      failures++;
      queued = new Set([...batch, ...queued]);
      try { options.onError?.(error); } catch { /* diagnostics cannot stop the hints */ }
    }).finally(() => { sending = undefined; schedule(); });
    return sending;
  }
  const outbox: Outbox = {
    active: () => !stopped && options.active(),
    add(payloads) {
      for (const payload of payloads) queued.add(payload);
      // A commit that was on its way when this server stopped: send at once, as well as it still can.
      if (stopped) { void flush(); return; }
      // The database has been away for long: "look at everything of this queue" says it all.
      if (queued.size > OUTBOX_MAX_PAYLOADS) queued = new Set([...new Set([...queued].map(payload => JSON.parse(payload).topic as string))]
        .map(topic => notification(scope, topic)));
      schedule();
    },
  };
  scope.outbox = outbox;
  return {
    flush,
    async stop() {
      stopped = true;
      // From here on hints go into their commit again. What is still queued goes out now.
      if (scope.outbox === outbox) scope.outbox = undefined;
      clearTimeout(timer); timer = undefined;
      for (let round = 0; round < 25 && (sending || queued.size > 0) && failures < 3; round++) await (sending ?? flush());
    },
  };
}

/** After a statement that has committed by itself, when databaseWorkCommitNotification gave it nothing to send. */
export function sendCommittedDatabaseWorkHint(owner: object, topic: string, hint?: string): void {
  const scope = contexts.get(owner)?.scope;
  if (!scope || !notifies(scope, topic)) return;
  const payload = hint === undefined ? notification(scope, topic) : hintedNotification(scope, topic, [hint]);
  // Not `active` again: it may have changed since the statement was told to send nothing.
  if (scope.outbox) scope.outbox.add([payload]);
  else void Promise.resolve(scope.root.execute(sql`select pg_notify(${DATABASE_WORK_CHANNEL}, ${payload})`)).catch(() => undefined);
}

export const DATABASE_WORK_NOTIFICATION_MAX_BYTES = 1024;
export const DATABASE_WORK_TOPIC_NOTIFICATIONS_MAX_BYTES = 7000;
const MAX_RECEIVED_NOTIFICATION_LENGTH = 8000;

function hintedNotifications(scope: Scope, topic: string, hints: ReadonlySet<string>): string[] {
  const base = Buffer.byteLength(hintedNotification(scope, topic, []));
  const chunks: string[][] = [];
  let chunk: string[] = [], chunkBytes = base, totalBytes = 0;
  for (const hint of hints) {
    const bytes = Buffer.byteLength(JSON.stringify(hint));
    if (chunk.length > 0 && chunkBytes + 1 + bytes > DATABASE_WORK_NOTIFICATION_MAX_BYTES) {
      chunks.push(chunk); totalBytes += chunkBytes;
      chunk = []; chunkBytes = base;
    }
    chunkBytes += chunk.length > 0 ? bytes + 1 : bytes;
    chunk.push(hint);
    if (chunkBytes > DATABASE_WORK_NOTIFICATION_MAX_BYTES || totalBytes + chunkBytes > DATABASE_WORK_TOPIC_NOTIFICATIONS_MAX_BYTES) {
      return [notification(scope, topic)];
    }
  }
  chunks.push(chunk);
  return chunks.map(list => hintedNotification(scope, topic, list));
}

function hintedNotification(scope: Scope, topic: string, hints: readonly string[]): string {
  return JSON.stringify({ version: 1, origin: scope.notificationOrigin, topic, hints });
}

export const DATABASE_WORK_CHANNEL = "paperclip_work_v1";
const validTopic = (topic: string) => /^[a-zA-Z0-9:_-]{1,200}$/.test(topic);
function notification(scope: Scope, topic: string) {
  if (!validTopic(topic)) throw new Error("Invalid database work topic");
  return JSON.stringify({ version: 1, origin: scope.notificationOrigin, topic });
}
/**
 * A second pool for the same database (for example a privileged migration role)
 * signals through its owner's scope, so work registered on its transactions
 * reaches the owner's consumers and registered notifications at commit.
 */
export function shareDatabaseWorkSignals(connection: object, owner: object): void {
  const context = contexts.get(connection);
  const scope = contexts.get(owner)?.scope;
  if (!context || !scope) throw new Error("Shared database work signals require createDb");
  context.scope = scope;
}

export function enableDatabaseWorkNotifications(owner: object): void {
  const scope = contexts.get(owner)?.scope;
  if (!scope) throw new Error("Database work notifications require createDb");
  scope.notify = true;
}

export function registerDatabaseWorkNotificationTopic(owner: object, topic: string, options: RegisteredTopic): () => void {
  const scope = contexts.get(owner)?.scope;
  if (!scope) throw new Error("Database work topics require createDb");
  if (!validTopic(topic)) throw new Error("Invalid database work topic");
  const topics = scope.topics ??= new Map();
  if (topics.has(topic)) throw new Error(`Database work topic already registered: ${topic}`);
  topics.set(topic, options);
  return () => { if (topics.get(topic) === options) topics.delete(topic); };
}

export function enableRegisteredDatabaseWorkNotifications(owner: object, receiver: () => string): () => void {
  const scope = contexts.get(owner)?.scope;
  if (!scope) throw new Error("Database work notifications require createDb");
  if (scope.receiver) throw new Error("Registered database work notifications already enabled");
  scope.receiver = receiver;
  return () => { if (scope.receiver === receiver) scope.receiver = undefined; };
}

export function registerDatabaseWorkNotificationDefaults(owner: object, defaults: NotificationDefaults): () => void {
  const scope = contexts.get(owner)?.scope;
  if (!scope) throw new Error("Database work notifications require createDb");
  if (scope.notificationDefaults) throw new Error("Database work notification defaults already registered");
  scope.notificationDefaults = defaults;
  return () => { if (scope.notificationDefaults === defaults) scope.notificationDefaults = undefined; };
}

function notifies(scope: Scope, topic: string): boolean {
  if (!scope.receiver) return scope.notify;
  return scope.topics?.has(topic) === true || scope.notificationDefaults?.publishes(topic) === true;
}

function accepts(scope: Scope, topic: string): boolean {
  if (!scope.receiver) return true;
  const explicit = scope.topics?.get(topic);
  const role = scope.receiver();
  return explicit ? explicit.accepts(role) : scope.notificationDefaults?.accepts(topic, role) === true;
}

export async function batchDatabaseWorkOnCommit(connection: object, topic: string, items: readonly string[]): Promise<void> {
  const context = contexts.get(connection);
  if (!context?.scope.receiver || items.length === 0 || context.scope.topics?.get(topic)?.payload !== "batch") return;
  if (!context.transaction) throw new Error("Database work must be registered inside a transaction");
  appendBatch(context.scope, topic, pendingNotification(context, topic), items);
}
// Fork: a batch whose publisher writes nothing else goes out as one autocommit statement, not BEGIN, pg_notify, COMMIT.
// One statement is one implicit transaction, so every notification it sends (a batch can split into several)
// commits together, in the same order, from the same payload code as batchDatabaseWorkOnCommit. Inside a transaction
// it still waits for that transaction's commit.
export async function publishDatabaseWorkBatch(connection: object, topic: string, items: readonly string[]): Promise<void> {
  const context = contexts.get(connection);
  if (!context?.scope.receiver || items.length === 0 || context.scope.topics?.get(topic)?.payload !== "batch") return;
  if (context.transaction) {
    appendBatch(context.scope, topic, pendingNotification(context, topic), items);
    return;
  }
  const pending = new Map<string, PendingNotification>();
  appendBatch(context.scope, topic, pendingNotification({ scope: context.scope, pending }, topic), items);
  await flushNotifications(connection as Connection, context.scope, pending);
}
/**
 * A commit-bound hint to other server processes, sent on the transaction's own connection. Unlike
 * signalDatabaseWork it registers no local intent, so a failed transaction leaves nothing to reconcile
 * on another pool. For writers whose correctness never depends on this hint (best-effort wakes).
 */
export async function notifyDatabaseWorkOnCommit(connection: object, topic: string): Promise<void> {
  const context = contexts.get(connection);
  if (!context || !notifies(context.scope, topic)) return;
  if (!context.transaction) throw new Error("Database work must be registered inside a transaction");
  notifyAtCommit(context, topic, undefined);
}

/** The hint a single statement sends in its own commit. Null when nobody listens, or when hints go out after the commit:
 * then call sendCommittedDatabaseWorkHint once the statement is through. */
export function databaseWorkCommitNotification(owner: object, topic: string): string | null {
  const scope = contexts.get(owner)?.scope;
  return scope && notifies(scope, topic) && !activeOutbox(scope) ? notification(scope, topic) : null;
}

export function publishDatabaseWorkSettled(owner: object, topic: string, hint?: string): void {
  const context = contexts.get(owner);
  if (!context) return;
  if (workSignalDebug.enabled) workSignalDebug.event(topic, "settled_publish", { hint }, "sampled", publishDatabaseWorkSettled);
  if (!context.transaction) {
    publish(context.scope, topic, "settled", hint === undefined ? undefined : new Set([hint]));
    return;
  }
  if (context.ended) throw new Error("Database work was signalled after its transaction or savepoint ended");
  context.settled!.push([topic, hint]);
  if (notifies(context.scope, topic)) notifyAtCommit(context, topic, hint);
}

/** A post-commit invalidation hint, for already-persisted live UI state. */
export async function publishDatabaseWorkHint(owner: object, topic: string): Promise<void> {
  const scope = contexts.get(owner)?.scope;
  if (scope && notifies(scope, topic)) await scope.root.execute(sql`select pg_notify(${DATABASE_WORK_CHANNEL}, ${notification(scope, topic)})`);
}
export function receiveDatabaseWorkNotification(owner: object, payload: string): void {
  const scope = contexts.get(owner)?.scope;
  if (!scope || typeof payload !== "string" || payload.length > MAX_RECEIVED_NOTIFICATION_LENGTH) return;
  let value: { version?: unknown; origin?: unknown; topic?: unknown; hints?: unknown };
  try { value = JSON.parse(payload); } catch { return; }
  if (!value || typeof value !== "object" || typeof value.version !== "number" || !Number.isInteger(value.version)
    || value.version < 1 || typeof value.origin !== "string"
    || typeof value.topic !== "string" || !validTopic(value.topic) || !accepts(scope, value.topic)) return;
  if (value.origin === scope.notificationOrigin && !(scope.receiver && scope.topics?.get(value.topic)?.selfDelivery)) return;
  const hints = value.version === 1 ? receivedHints(value.hints) : undefined;
  if (workSignalDebug.enabled) {
    // Batch items are message content, not queue identifiers: describe only their size.
    workSignalDebug.event(value.topic, "remote_notification", hints && scope.topics?.get(value.topic)?.payload === "batch"
      ? { items: hints.size, bytes: Buffer.byteLength(payload) }
      : { hints: hints ? JSON.stringify([...hints]) : null });
  }
  publish(scope, value.topic, "settled", hints);
}
function receivedHints(value: unknown): ReadonlySet<string> | undefined {
  if (!Array.isArray(value) || value.length === 0 || !value.every(hint => typeof hint === "string")) return undefined;
  return new Set(value);
}
/** Reconnect can lose hints. Reconstruct existing durable queues once; no poll. `everything`: a reconnect hint lets a queue
 * look only for rows that changed. A hint can also be about another row (a finished task frees the one that waits for it), so
 * after a server took unsent hints with it, each queue is read whole. */
export function reconcileDatabaseWorkNotifications(owner: object, { everything = false } = {}): void {
  const scope = contexts.get(owner)?.scope;
  if (scope) for (const topic of scope.listeners.keys()) {
    if (!accepts(scope, topic)) continue;
    if (workSignalDebug.enabled) workSignalDebug.event(topic, "notification_reconnect");
    const hint = everything ? undefined : scope.reconnectHints?.get(topic);
    publish(scope, topic, "settled", hint === undefined ? undefined : new Set([hint]));
  }
}

/**
 * The hint a topic receives when the notification connection opens or
 * reconnects, instead of an unscoped reload. Only a hint lost from another
 * server is missing, so a queue that can find those writes from its own rows
 * declares how to look. Process-local; never sent to another server.
 */
export function setDatabaseWorkReconnectHint(owner: object, topic: string, hint: string): void {
  const scope = contexts.get(owner)?.scope;
  if (!scope) return;
  (scope.reconnectHints ??= new Map()).set(topic, hint);
}

export function databaseWorkPending(owner: object, topic: string): boolean {
  return [...(contexts.get(owner)?.scope.transactions ?? [])].some(state => state.topics.has(topic));
}

/** Resolve only failed transactions, on a fresh root-pool statement. Call
 * BEFORE the queue scan so rows from a newly confirmed commit are visible.
 * NULL means the XID aged out; it can no longer be in progress, so scanning
 * the durable queue is sufficient even though its outcome is unavailable.
 */
export async function reconcileDatabaseWork(owner: object, topic: string): Promise<void> {
  const scope = contexts.get(owner)?.scope;
  if (!scope) return;
  for (const state of [...scope.transactions]) {
    if (!state.uncertain || !state.topics.has(topic)) continue;
    let status: string | null;
    if (state.statementPid !== undefined) {
      // A direct PostgreSQL backend can commit after its client has gone.
      // Wait for exit, not an idle sample: a queued write may not yet have
      // reached the lock. PID reuse can only delay this check.
      const [row] = await scope.root.execute(sql`select exists (
        select from pg_catalog.pg_stat_activity where pid = ${state.statementPid}::int
      ) as present`);
      if (row?.present !== false) continue;
      status = "backend exited";
    } else {
      if (!state.xid) continue;
      const xid = await state.xid;
      const rows = await scope.root.execute(sql`select pg_xact_status(${xid}::xid8) as status`);
      if (rows[0]?.status === "in progress") continue;
      if (!rows.length || ![null, "committed", "aborted"].includes(rows[0].status)) {
        throw new Error("Unexpected database transaction status");
      }
      status = rows[0].status;
    }
    // Several topics can race to reconcile the same write.
    if (!scope.transactions.delete(state)) continue;
    for (const affected of state.topics) {
      if (workSignalDebug.enabled) workSignalDebug.event(affected, "uncertain_settled", { status });
      publish(scope, affected, "settled", state.hints.get(affected));
    }
  }
}

/** Includes intent, outer settlement, and uncertainty-resolution changes. */
export function subscribeDatabaseWork(owner: object, topic: string, listener: Listener): () => void {
  const context = contexts.get(owner);
  if (!context) throw new Error("Database work subscriptions require createDb");
  let listeners = context.scope.listeners.get(topic);
  if (!listeners) context.scope.listeners.set(topic, listeners = new Set());
  listeners.add(listener);
  if (databaseWorkPending(owner, topic)) {
    try { listener("intent"); } catch (error) { process.emitWarning(`Database work listener failed: ${String(error)}`); }
  }
  return () => { listeners.delete(listener); };
}

export function databaseWorkScopeKey(connection: object): object {
  return contexts.get(connection)?.scope.key ?? connection;
}
