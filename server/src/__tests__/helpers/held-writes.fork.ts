// Fork: stops the server in the middle of a transaction of its own. Each write that matches waits in the database until the test lets it go on.
import { sql } from "drizzle-orm";
import { expect } from "vitest";
import type { Db } from "@paperclipai/db";

/** `write` is the head of a trigger for each row, such as "before insert on issues ... when (...)". `waits` says when such a write stands there. */
export async function heldWrites(db: Db, write: string, meanwhile: (waits: () => Promise<void>) => Promise<void>) {
  await db.execute(sql.raw(`create or replace function wait_for_test() returns trigger language plpgsql as $$
    begin perform pg_advisory_xact_lock(78442); return new; end $$; create trigger wait_for_test ${write} execute function wait_for_test()`));
  try {
    await db.transaction(async gate => {
      await gate.execute(sql`select pg_advisory_xact_lock(78442)`);
      await meanwhile(() => expect.poll(async () => (await gate.execute(sql`select 1 from pg_locks where locktype = 'advisory'
        and objid = 78442 and not granted`)).length, { timeout: 60_000, interval: 50 }).toBeGreaterThan(0));
    });
  } finally { await db.execute(sql.raw(`drop trigger wait_for_test on ${/ on (\w+)/.exec(write)![1]}`)); }
}
