import { afterTransactionCommit } from "@paperclipai/db/after-transaction-commit";
import { is } from "drizzle-orm";
import { PgTransaction } from "drizzle-orm/pg-core";
import { publishDatabaseWorkHint, publishDatabaseWorkSettled, subscribeDatabaseWork } from "@paperclipai/db/work-signals";

export const INSTANCE_SETTINGS_CACHE_TTL_MS = 2_000;
export const INSTANCE_SETTINGS_CHANGED_TOPIC = "instance-settings-changed";

type Entry = { generation: number; at: number; value?: unknown; pending?: Promise<unknown> };

let generation = 0;
const entries = new WeakMap<object, Entry>();
const subscribed = new WeakSet<object>();

export function invalidateInstanceSettingsCache() {
  generation += 1;
}

export async function announceInstanceSettingsChange(connection: object) {
  invalidateInstanceSettingsCache();
  publishDatabaseWorkSettled(connection, INSTANCE_SETTINGS_CHANGED_TOPIC);
  if (!is(connection, PgTransaction)) {
    await publishDatabaseWorkHint(connection, INSTANCE_SETTINGS_CHANGED_TOPIC).catch(() => undefined);
  }
}

function subscribeToChanges(db: object) {
  if (subscribed.has(db)) return;
  subscribed.add(db);
  try {
    subscribeDatabaseWork(db, INSTANCE_SETTINGS_CHANGED_TOPIC, invalidateInstanceSettingsCache);
  } catch {
    return;
  }
}

/** What a read would answer from memory right now, or undefined. Never starts or awaits a load. */
export function peekInstanceSettings<T>(db: object): T | undefined {
  const current = entries.get(db);
  if (!current || current.generation !== generation || !("value" in current)) return undefined;
  return Date.now() - current.at < INSTANCE_SETTINGS_CACHE_TTL_MS ? (current.value as T) : undefined;
}

/** A child needs a fresh read on its transaction. Let its post-commit work
 * reuse that row, without exposing it before commit or extending its lifetime. */
export async function readChildInstanceSettings<T>(db: object, load: () => Promise<T>): Promise<T> {
  if (is(db, PgTransaction)) return load();
  subscribeToChanges(db);
  const previous = entries.get(db);
  const startedGeneration = generation;
  const at = Date.now();
  const value = await load();
  afterTransactionCommit(() => {
    if (generation !== startedGeneration || entries.get(db) !== previous || previous?.pending) return;
    entries.set(db, { generation, at, value });
  });
  return value;
}

export async function readThroughInstanceSettings<T>(
  db: object,
  load: () => Promise<T>,
  options?: { clone?: boolean },
): Promise<T> {
  const shouldClone = options?.clone !== false;
  if (is(db, PgTransaction)) return load();
  subscribeToChanges(db);
  const current = entries.get(db);
  if (current && current.generation === generation) {
    if ("value" in current && Date.now() - current.at < INSTANCE_SETTINGS_CACHE_TTL_MS) {
      return shouldClone ? structuredClone(current.value as T) : (current.value as T);
    }
    if (current.pending) {
      const resolved = await (current.pending as Promise<T>);
      return shouldClone ? structuredClone(resolved) : resolved;
    }
  }
  const startedAt = Date.now();
  const startedGeneration = generation;
  const entry: Entry = { generation: startedGeneration, at: startedAt };
  const pending = load();
  entry.pending = pending;
  entries.set(db, entry);
  try {
    const value = await pending;
    if (entries.get(db) === entry) {
      if (generation === startedGeneration) entries.set(db, { generation: startedGeneration, at: startedAt, value });
      else entries.delete(db);
    }
    return shouldClone ? structuredClone(value) : value;
  } catch (error) {
    if (entries.get(db) === entry) entries.delete(db);
    throw error;
  }
}
