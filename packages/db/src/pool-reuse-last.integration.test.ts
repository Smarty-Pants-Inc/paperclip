import { afterAll, beforeAll, describe, expect, it } from "vitest";
import postgres from "postgres";
import { databaseClientOptionsFromEnv, postgresJsOptions } from "./client.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./test-embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();

(support.supported ? describe : describe.skip)("the pool takes the connection used last", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => { database = await startEmbeddedPostgresTestDatabase("paperclip-pool-reuse-last-"); }, 60_000);
  afterAll(async () => { await database?.cleanup(); });

  /** Opens six connections at once, then sends thirty short queries one after the other. */
  async function trickle(env: NodeJS.ProcessEnv) {
    const name = `pool-${Math.random().toString(36).slice(2)}`;
    const client = postgres(database.connectionString, { ...postgresJsOptions({ ...databaseClientOptionsFromEnv(env),
      maxConnections: 6, applicationName: name }), onnotice: () => {} });
    const watcher = postgres(database.connectionString, { max: 1, onnotice: () => {} });
    const open = async () => (await watcher<{ n: number }[]>`select count(*)::int as n from pg_stat_activity where application_name = ${name}`)[0]!.n;
    const query = async () => (await client<{ pid: number }[]>`select pg_backend_pid() as pid`)[0]!.pid;
    try {
      await Promise.all(Array.from({ length: 6 }, () => client`select pg_sleep(0.3)`));
      expect(await open()).toBe(6);
      const used = new Set<number>();
      const until = Date.now() + 2_500;
      while (Date.now() < until) { used.add(await query()); await new Promise(done => setTimeout(done, 40)); }
      const rested = await open();
      // A burst after the rest still gets every connection the pool may have, and an answer for each.
      const burst = await Promise.all(Array.from({ length: 12 }, () => client<{ ok: number }[]>`select 1 as ok, pg_sleep(0.05)`));
      return { used: used.size, rested, answers: burst.filter(rows => rows[0]?.ok === 1).length, afterBurst: await open() };
    } finally { await client.end(); await watcher.end(); }
  }

  it("lets the others rest until they close, and opens them again for a burst", async () => {
    expect(await trickle({ DATABASE_POOL_REUSE_LAST: "true", DATABASE_IDLE_TIMEOUT_SECONDS: "1" }))
      .toEqual({ used: 1, rested: 1, answers: 12, afterBurst: 6 });
  }, 30_000);

  it("keeps the turn of all connections without the setting", async () => {
    expect(await trickle({ DATABASE_IDLE_TIMEOUT_SECONDS: "1" })).toEqual({ used: 6, rested: 6, answers: 12, afterBurst: 6 });
  }, 30_000);
});
