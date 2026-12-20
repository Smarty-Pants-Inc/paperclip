// test-budget:allow-standalone-db: isolate the fork's pool scheduling regression from upstream client tests.
import { expect, it } from "vitest";
import { createDb, livenessDb, type Db } from "./client.js";
import { EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, startEmbeddedPostgresTestDatabase } from "./test-embedded-postgres.js";

async function burst(db: Db) {
  const sql = db.$client;
  const read = () => sql`select pg_backend_pid() as pid`;
  const warm = await Promise.all([read(), read()]);
  expect(new Set(warm.map(rows => rows[0]!.pid)).size).toBe(2);

  // Submit together, before either backend can return to the pool. Any read
  // on the sleeper's PID had to wait for it, regardless of the host's speed.
  const [slow, ...quick] = await Promise.all([
    sql`select pg_backend_pid() as pid, pg_sleep(0.5)`,
    ...Array.from({ length: 8 }, read),
  ]);
  return quick.filter(rows => rows[0]!.pid === slow[0]!.pid).length;
}

it("keeps a request burst off the busy backend without changing the private pool", async () => {
  const fixture = await startEmbeddedPostgresTestDatabase("request-pool-");
  try {
    const options = { maxConnections: 2, requestPool: true };
    const db = createDb(fixture.connectionString, options);
    const queuedBehindSlow = await burst(db);
    const controllerOptions = { ...options, requestPool: false };
    const controller = createDb(fixture.connectionString, controllerOptions);
    const driverLimit = Number(process.env.PGMAX_PIPELINE || 100);
    for (const other of [controller, livenessDb(db)]) {
      expect(other.$client.options).toMatchObject({ max: 2, max_pipeline: driverLimit });
      if (driverLimit > 0) expect(await burst(other)).toBeGreaterThan(0);
    }
    await db.$client.begin(async tx => {
      const [a, b] = await Promise.all([tx`select pg_backend_pid() as pid`, tx`select pg_backend_pid() as pid`]);
      expect(a[0]!.pid).toBe(b[0]!.pid);
    });
    expect(queuedBehindSlow).toBe(0);
  } finally {
    await fixture.cleanup();
  }
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
