import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createDb } from "@paperclipai/db";
import { sql } from "drizzle-orm";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// Keeps one writer of this file's own database waiting for two minutes, as other test files do for moments.
const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("a writer of another database waits", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => { database = await startEmbeddedPostgresTestDatabase("lock-holder-"); }, 120_000);
  afterAll(async () => { await database?.cleanup(); });
  it("for two minutes", async () => {
    const a = createDb(database.connectionString), b = createDb(database.connectionString);
    await a.execute(sql`create table held (id int primary key, n int)`); await a.execute(sql`insert into held values (1, 0)`);
    let waiting: Promise<unknown> | undefined;
    await a.transaction(async tx => {
      await tx.execute(sql`update held set n = 1 where id = 1`);
      waiting = b.transaction(async other => { await other.execute(sql`update held set n = 2 where id = 1`); });
      await new Promise(resolve => setTimeout(resolve, 150_000));
    });
    await waiting; expect(true).toBe(true);
  }, 200_000);
});
