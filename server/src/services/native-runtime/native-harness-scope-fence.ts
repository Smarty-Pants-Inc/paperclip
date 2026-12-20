import { AsyncLocalStorage } from "node:async_hooks";
import { sql } from "drizzle-orm";
import { withDedicatedDbConnection, type Db } from "@paperclipai/db";
import { withWorkspaceLockKeepalive } from "./native-workspace-lock-keepalive.js";

type Transaction = Pick<Db, "execute">;
type LockFrame = { db: Db; key: string };
const held = new AsyncLocalStorage<LockFrame[]>();

export class NativeHarnessScopeBusy extends Error {
  constructor() {
    super("native_harness_scope_busy");
    this.name = "NativeHarnessScopeBusy";
  }
}

/** The same key used by durable backup publication for one company and session scope. */
export function nativeHarnessScopeLockKey(companyId: string, scopeDigest: string): string {
  return `${companyId}:${scopeDigest}`;
}

export async function lockNativeHarnessScope(
  tx: Transaction,
  input: { companyId: string; scopeDigest: string },
): Promise<void> {
  await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${nativeHarnessScopeLockKey(input.companyId, input.scopeDigest)}, 0))`);
}

export function nativeHarnessScopeFenceCapable(db: unknown): db is Db {
  return Boolean(db && typeof db === "object" && "transaction" in db
    && typeof (db as { transaction?: unknown }).transaction === "function"
    && "$client" in db);
}

/**
 * Exclusive per-session-scope fence shared by local backup publication, restore
 * and local-cache eviction. Re-entrant within one async context for the same db
 * and scope so a restore may publish while holding the outer fence.
 */
export async function withNativeHarnessScopeFence<T>(
  db: Db,
  input: { companyId: string; scopeDigest: string; tryOnly?: boolean },
  action: () => Promise<T>,
): Promise<T> {
  const key = nativeHarnessScopeLockKey(input.companyId, input.scopeDigest);
  const current = held.getStore() ?? [];
  if (current.some(frame => frame.db === db && frame.key === key)) return action();
  return withDedicatedDbConnection(db, connection => connection.transaction(async tx => {
    if (input.tryOnly) {
      const rows = await tx.execute<{ acquired: boolean }>(sql`select pg_try_advisory_xact_lock(hashtextextended(${key}, 0)) as acquired`);
      if (rows[0]?.acquired !== true) throw new NativeHarnessScopeBusy();
    } else {
      await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${key}, 0))`);
    }
    const settings = await tx.execute<{ idle_timeout_ms: string }>(
      sql`select setting::bigint as idle_timeout_ms from pg_settings where name = 'idle_in_transaction_session_timeout'`,
    );
    return withWorkspaceLockKeepalive(tx, Number(settings[0]?.idle_timeout_ms),
      () => held.run([...current, { db, key }], action));
  }));
}
