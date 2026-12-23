import postgres from "postgres";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createDb, type Db } from "./client.js";
import { sql } from "drizzle-orm";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./test-embedded-postgres.js";

// Fork: a pool connection that is lost inside a transaction, with a statement or the rollback written before the client
// knew of it, must serve again after it connected anew. The client kept such a statement in its list of sent ones, so the
// new connection waited for an answer that no server would send, and every later statement on it waited behind that.
const support = await getEmbeddedPostgresTestSupport();
const within = <T>(work: Promise<T>, ms = 8_000) => Promise.race([work.then(() => "answered" as const, () => "refused" as const),
  new Promise<"no answer">(resolve => setTimeout(() => resolve("no answer"), ms))]);

describe.skipIf(!support.supported)("a pool connection lost inside a transaction", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let other: ReturnType<typeof postgres>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("lost-connection-");
    other = postgres(temporary.connectionString, { max: 1, prepare: false, onnotice: () => {} });
  }, 90_000);
  afterAll(async () => { await other?.end({ timeout: 1 }); await temporary?.cleanup(); });

  async function loseInTransaction(raw: ReturnType<typeof postgres>, prepared: boolean) {
    // Known to the client beforehand, so that inside the transaction the statement goes out whole, at once.
    for (let n = 0; n < 3; n++) await raw.unsafe("select $1::int as value", [n], { prepare: prepared });
    const [{ pid }] = await raw.unsafe("select pg_backend_pid() as pid") as unknown as [{ pid: number }];
    return within(raw.begin(async tx => {
      await tx.unsafe("select $1::int as value", [1], { prepare: prepared });
      await other.unsafe(`select pg_terminate_backend(${pid})`);
      await tx.unsafe("select $1::int as value", [2], { prepare: prepared });
    }) as unknown as Promise<unknown>);
  }

  it.each([[true, "prepared"], [false, "unprepared"]])("answers the statements after it (%s: %s)", async (prepared) => {
    const raw = postgres(temporary.connectionString, { max: 1, prepare: true, onnotice: () => {} });
    try {
      for (let round = 1; round <= 3; round++) {
        expect(await loseInTransaction(raw, prepared), `round ${round}: the caller hears of the loss`).toBe("refused");
        for (let n = 0; n < 4; n++) {
          expect(await within(raw.unsafe("select $1::int as value", [n], { prepare: prepared })), `round ${round}, statement ${n + 1} after it`).toBe("answered");
        }
      }
    } finally { await raw.end({ timeout: 1 }); }
  }, 120_000);

  it("answers through the server's own database client", async () => {
    const db: Db = createDb(temporary.connectionString, { prepare: true, maxConnections: 1 });
    try {
      for (let n = 0; n < 3; n++) await db.execute(sql`select ${n}::int as value`);
      const [{ pid }] = await db.execute(sql`select pg_backend_pid() as pid`) as unknown as [{ pid: number }];
      expect(await within(db.transaction(async tx => {
        await tx.execute(sql`select ${1}::int as value`);
        await other.unsafe(`select pg_terminate_backend(${pid})`);
        await tx.execute(sql`select ${2}::int as value`);
      }))).toBe("refused");
      for (let n = 0; n < 4; n++) expect(await within(db.execute(sql`select ${n}::int as value`)), `statement ${n + 1} after it`).toBe("answered");
    } finally { await db.$client.end({ timeout: 1 }); }
  }, 60_000);
});
