// test-budget:allow-standalone-db: keep the fork's restart cases out of the upstream file of the prepared queries.
import { eq, sql } from "drizzle-orm";
import { integer, pgTable, text } from "drizzle-orm/pg-core";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { createDb, preparedStatementStats, type Db } from "./client.js";
import { EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, startEmbeddedPostgresTestDatabase } from "./test-embedded-postgres.js";

// Fork: a transaction whose first prepared statement fails begins again. The API's main pool (requestPool) sends one
// statement at a time on each connection, so there the restart must not leave the connection idle on its way.
const rows = pgTable("restart_fixture", { id: text("id").primaryKey(), value: integer("value").notNull() });

describe("a transaction that begins again after its first prepared statement failed", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let setup: Db;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("prepared-restart-");
    setup = createDb(database.connectionString, { prepare: false, maxConnections: 1 });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  beforeEach(async () => {
    await setup.execute(sql.raw("drop table if exists restart_fixture"));
    await setup.execute(sql.raw("create table restart_fixture (id text primary key, value integer not null)"));
  });
  afterAll(async () => { await database?.cleanup(); });

  async function loseStatement(db: Db) {
    const [statement] = await db.$client.unsafe("select name from pg_prepared_statements where statement like $1", ['insert into "restart_fixture"%'], { prepare: false });
    await db.$client.unsafe(`deallocate "${String(statement!.name)}"`);
  }
  const changeColumn = () => setup.execute(sql.raw("alter table restart_fixture alter column value type bigint"));

  it.each([
    { requestPool: true, cause: "the database lost the statement", spoil: loseStatement },
    { requestPool: true, cause: "a returned column changed", spoil: changeColumn },
    { requestPool: false, cause: "the database lost the statement", spoil: loseStatement },
    { requestPool: false, cause: "a returned column changed", spoil: changeColumn },
  ])("writes once and keeps its isolation level: $cause, requestPool $requestPool", async ({ requestPool, spoil }) => {
    const db = createDb(database.connectionString, { prepare: true, requestPool, maxConnections: 1 });
    const add = (id: string) => db.transaction(async tx => {
      const [row] = await tx.insert(rows).values({ id, value: 1 }).returning();
      const [settings] = await tx.execute(sql`select current_setting('transaction_isolation') as isolation`);
      await tx.update(rows).set({ value: 2 }).where(eq(rows.id, id));
      return { id: row!.id, isolation: settings!.isolation };
    }, { isolationLevel: "repeatable read" });

    await add("first");
    await spoil(db);
    expect(await add("second")).toEqual({ id: "second", isolation: "repeatable read" });
    expect(preparedStatementStats(db)).toMatchObject({ restartedTransactions: 1, demoted: 1 });
    const stored = await setup.select().from(rows).orderBy(rows.id);
    expect(stored.map(row => [row.id, Number(row.value)])).toEqual([["first", 2], ["second", 2]]);
  }, 20_000);
});
