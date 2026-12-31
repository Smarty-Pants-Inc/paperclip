import { sql } from "drizzle-orm";
import postgres from "postgres";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { createDb, type Db } from "./client.js";
import { requestFencedClient, withDatabaseRequestFence } from "./request-fence.js";
import { EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./test-embedded-postgres.js";

// Fork: a Stop ends the backend whose number and start its transaction read. PostgreSQL copies the state of every
// connection to tell that start, so a connection may ask for it once, and must still never name another's.
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("the backend that a stopped run's statement is on", { timeout: EMBEDDED_POSTGRES_TEST_TIMEOUT_MS }, () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let outside: Db;
  const clients: Db[] = [];
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("request-fence-");
    outside = createDb(temporary.connectionString, { maxConnections: 2 });
    await outside.execute(sql`create table fence_probe (n int)`);
  }, 90_000);
  afterEach(async () => { for (const db of clients.splice(0)) await db.$client.end({ timeout: 1 }); });
  afterAll(async () => { await outside?.$client.end({ timeout: 1 }); await temporary?.cleanup(); });

  /** A server with one connection, and how often that one asked for the list of all connections. */
  function server() {
    const db = createDb(temporary.connectionString, { maxConnections: 1 });
    clients.push(db);
    const asked = { times: 0 };
    db.$client.options.debug = (_connection, text) => { if (text.includes("pg_stat_activity")) asked.times++; };
    return { db, asked };
  }
  const run = <T>(work: () => Promise<T>, signal = new AbortController().signal) =>
    withDatabaseRequestFence({ signal, active: () => true, checkOwner: async tx => { await tx`select 1`; } },
      // Drizzle sends a statement when it is awaited: that has to happen inside the fence.
      async () => await work());
  const backend = async (db: Pick<Db, "execute">) =>
    Number((await db.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`))[0]!.pid);
  const alive = async (pid: number) => (await outside.execute(sql`select 1 from pg_stat_activity where pid = ${pid}`)).length === 1;

  /** Stops a run while its statement waits for a row, and tells whose backend that ended. */
  async function stopWhileItWaits(db: Db) {
    const stop = new AbortController();
    const pid = await backend(db);
    await outside.transaction(async holder => {
      await holder.execute(sql`lock table fence_probe in access exclusive mode`);
      const waiting = run(() => db.execute(sql`insert into fence_probe values (-1)`), stop.signal).then(() => "written", () => "ended");
      await expect.poll(async () => (await outside.execute(sql`select 1 from pg_locks where pid = ${pid} and not granted`)).length, { timeout: 20_000 }).toBe(1);
      stop.abort();
      // The lock is still held, so only the interrupt can end the statement; its own limit would take 30 seconds.
      expect(await Promise.race([waiting, new Promise(resolve => setTimeout(resolve, 15_000, "still waiting"))])).toBe("ended");
    });
    await expect.poll(() => alive(pid)).toBe(false);
    expect(await outside.execute(sql`select 1 from fence_probe where n = -1`)).toHaveLength(0);
  }

  it("is asked for once in twenty reads and writes on one connection", async () => {
    const { db, asked } = server();
    const pids = new Set<number>();
    for (let n = 0; n < 10; n++) {
      pids.add(await run(() => backend(db)));
      await run(() => db.transaction(tx => tx.execute(sql`insert into fence_probe values (${n})`)));
    }
    expect(pids.size).toBe(1);
    expect(asked.times).toBe(1);
  });

  it("is ended by a Stop, and no other, after earlier transactions under another date style and zone", async () => {
    const { db } = server(), neighbour = server().db;
    await db.execute(sql`set datestyle = 'SQL, DMY'`);
    await db.execute(sql`set time zone 'Asia/Kolkata'`);
    const other = await run(() => backend(neighbour));
    await run(() => backend(db));
    await db.execute(sql`set datestyle = 'ISO, MDY'`);
    await db.execute(sql`set time zone 'America/New_York'`);
    await stopWhileItWaits(db);
    expect(await run(() => backend(neighbour))).toBe(other);
  });

  it("is a new one after a reconnect, which the old one's late Stop leaves alone", async () => {
    const client = postgres(temporary.connectionString, { max: 1, onnotice: () => {} }), stop = new AbortController();
    let asked = 0;
    client.options.debug = (_connection, text) => { if (text.includes("pg_stat_activity")) asked++; };
    let interrupted!: () => void;
    const interrupt = new Promise<void>(resolve => { interrupted = resolve; });
    const fenced = requestFencedClient(client, () => {
      const control = postgres(temporary.connectionString, { max: 1 }), end = control.end;
      return Object.assign(control, { end: (options?: { timeout?: number }) => end(options).finally(interrupted) });
    });
    const pid = () => run(async () => Number((await fenced.unsafe("select pg_backend_pid() as pid"))[0]!.pid));
    try {
      const old = await pid();
      let stopped!: () => void;
      const lost = new Promise<void>(resolve => { stopped = resolve; });
      // The run is outside SQL, its transaction open, when the connection is lost. The Stop comes after the client has another.
      const work = run(() => fenced.begin(async () => {
        await outside.execute(sql`select pg_terminate_backend(${old})`);
        await lost;
      }), stop.signal).catch(() => "lost");
      expect(await work).toBe("lost");
      asked = 0;
      const next = await pid();
      expect(next).not.toBe(old);
      expect(asked).toBe(1);
      stop.abort();
      stopped();
      await interrupt;
      expect(await pid()).toBe(next);
      expect(await alive(next)).toBe(true);
    } finally { await client.end({ timeout: 1 }); }
  });

  it("is still the right one after a transaction, or a part of one, was rolled back", async () => {
    const { db, asked } = server();
    // The connection's first: what it learned goes with it.
    await expect(run(() => db.transaction(async () => { throw new Error("rolled back"); }))).rejects.toThrow("rolled back");
    await run(() => db.transaction(async tx => {
      await tx.transaction(async () => { throw new Error("only this part"); }).catch(() => undefined);
      await tx.execute(sql`select 1`);
    }));
    asked.times = 0;
    await run(() => backend(db));
    expect(asked.times).toBeLessThanOrEqual(1);
    await stopWhileItWaits(db);
  });
});
