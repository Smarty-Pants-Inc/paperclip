import type { Db } from "@paperclipai/db";
import { sql } from "drizzle-orm";

// Row locks protect the data, but another compatible row lock can pass a waiting writer.
// PostgreSQL queues conflicting advisory requests, including a writer not yet granted its lock.
// Use the two-int space, separate from the bigint server admission lock. A collision only
// means an extra wait or retry: never use this key to identify a row or replace a row lock.
const namespace = sql`hashtext('paperclip:agent-start')`;
const key = (id: string) => sql`hashtext(${id}::uuid::text)`;
type Transaction = Pick<Db, "execute">;

// Call at the outer transaction boundary, before ANY agent rows (including interaction
// checks). A savepoint can already own the row: never take the gate in reverse order.
export async function lockAgentChange(tx: Transaction, id: string | string[]) {
  if ("nestedIndex" in tx && tx.nestedIndex !== 0) return;
  if (typeof id === "string") {
    await tx.execute(sql`select pg_advisory_xact_lock(${namespace}, ${key(id)})`);
  } else if (id.length) {
    // Sort actual keys, not UUIDs: even colliding batches must agree on the order.
    await tx.execute(sql`select pg_advisory_xact_lock(${namespace}, k)
      from (select distinct unnest(array[${sql.join(id.map(key), sql`, `)}]) as k) keys order by k`);
  }
}

export async function shareAgentForCopy(tx: Transaction, id: string) {
  if ("nestedIndex" in tx && tx.nestedIndex !== 0) return;
  await tx.execute(sql`select pg_advisory_xact_lock_shared(${namespace}, ${key(id)})`);
}

// Claims already hold other locks. A miss must unwind the claim, never wait.
export const tryAgentStartSql = (id: string) => sql<boolean>`pg_try_advisory_xact_lock_shared(${namespace}, ${key(id)})`;
