import { spawn, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { cpSync, readFileSync, rmSync } from "node:fs";
import { join } from "node:path";
import { createDb, runDatabaseBackup, runDatabaseRestore, startEmbeddedPostgresTestDatabase } from "@paperclipai/db";
import { afterAll, afterEach, beforeAll, beforeEach, expect, it, vi } from "vitest";
import { meterDatabaseStatements } from "../../__tests__/helpers/database-statement-meter.js";
import { startRunnerApiTestServer } from "../../__tests__/helpers/runner-api-server.js";

// A save of an API response used to add up every saved response of the company under one lock, so each save made the next
// one slower. The sum now runs beside the saves. It still decides, under the lock, as soon as room is not certain.
const GIB = 1024 ** 3;
const FULL = "api_response_company_storage_limit";
type Fixture = Awaited<ReturnType<Awaited<ReturnType<typeof startRunnerApiTestServer>>["fixture"]>>;

// test-budget:allow-standalone-db: Restarts, crashes, copies and restores the database under a running server.
let cluster: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
let meter: ReturnType<typeof meterDatabaseStatements>;
let admin: ReturnType<typeof createDb>["$client"];
let restarted: ChildProcess | undefined, files: string;
beforeAll(async () => {
  vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
  cluster = await startEmbeddedPostgresTestDatabase("capture-room-", { localOnly: true });
  server = await startRunnerApiTestServer({ databaseUrl: cluster.connectionString });
  meter = meterDatabaseStatements(server.db, server.databaseUrl);
  admin = createDb(Object.assign(new URL(cluster.connectionString), { pathname: "/postgres" }).toString()).$client;
  [{ files }] = await admin`select setting as files from pg_settings where name = 'data_directory'` as unknown as [{ files: string }];
  await admin`alter system set max_locks_per_transaction = 2048`; // For the restore of a script backup, from the first restart on.
}, 120_000);
afterAll(async () => {
  try {
    meter?.uninstall();
    await server?.close();
    await admin?.end();
    if (restarted) await stopDatabase();
    await cluster?.cleanup();
  } finally { vi.unstubAllEnvs(); }
}, 60_000);

type Sum = ReturnType<typeof meter.stopLog>[number];
let sums: Sum[], seen: number;
beforeEach(() => {
  vi.stubEnv("PAPERCLIP_RUNNER_API_CAPTURE_EVICTION", "off"); // A refusal then shows at once that there is no room.
  [sums, seen] = [[], 0];
  meter.startLog();
});
afterEach(() => {
  meter.stopLog();
  for (const name of ["COMPANY_CAPTURE_MAX_BYTES", "CAPTURE_REMEASURE_SECONDS"]) vi.stubEnv(`PAPERCLIP_RUNNER_API_${name}`, undefined);
});

const isFull = (entry: Sum) => /sum\("assets"\."byte_size"\)/.test(entry.sql);
function readLog() {
  sums.push(...meter.stopLog().filter(entry => isFull(entry) || /inserted_xact >=/.test(entry.sql)));
  meter.startLog();
}
/** What ran since the last call: short reads of the newer reservations and full sums under the lock, and full sums beside the saves. */
function checks() {
  readLog();
  const started = sums.slice(seen);
  seen = sums.length;
  return { short: started.filter(entry => !isFull(entry)).length, full: started.filter(entry => isFull(entry) && entry.inTransaction).length,
    beside: started.filter(entry => isFull(entry) && !entry.inTransaction).length };
}
/** Waits until every full sum beside the saves has its answer. */
const besideFinished = () => vi.waitFor(() => { readLog(); expect(sums.filter(entry => !entry.inTransaction && !entry.ms)).toEqual([]); }, 30_000);
const sql = () => server.db.$client;
const answers = () => vi.waitFor(() => sql()`select 1`, { timeout: 30_000, interval: 100 });
const limit = (bytes: number) => vi.stubEnv("PAPERCLIP_RUNNER_API_COMPANY_CAPTURE_MAX_BYTES", String(bytes));
const interval = (seconds: string | undefined) => vi.stubEnv("PAPERCLIP_RUNNER_API_CAPTURE_REMEASURE_SECONDS", seconds);
const stored = ({ companyId }: Fixture, bytes: number) => sql()`with file as (
  insert into assets (company_id, provider, object_key, content_type, byte_size, sha256)
  values (${companyId}, 'local_disk', ${`${companyId}/runner-api/keep/${randomUUID()}`}, 'application/json', ${bytes}, 'x') returning id)
  insert into runner_api_response_reservations (company_id, asset_id, reserved_bytes) select ${companyId}, id, ${bytes} from file`;
async function save({ authority, projectId }: Fixture): Promise<string> {
  await sql()`update projects set description = ${randomUUID()} where id = ${projectId}`;
  const result = await authority.execute({ tool: "save_api_response", callId: randomUUID(),
    arguments: { operationId: "GET /api/projects/{id}", pathParams: { id: projectId } } }) as { ok: boolean; error?: string };
  return result.ok ? "saved" : result.error!;
}
/** Another server, of a release that does not know the new column, holds `count` reservations. */
const olderServerReserves = ({ companyId }: Fixture, count: number, bytes: number) => sql().begin(async tx => {
  await tx`select pg_advisory_xact_lock(hashtextextended(${`runner-api-capture:${companyId}`}, 0))`;
  await tx`insert into runner_api_response_reservations (company_id, reserved_bytes) select ${companyId}, ${bytes} from generate_series(1, ${count})`;
});
const releaseReservations = ({ companyId }: Fixture) => sql()`delete from runner_api_response_reservations where company_id = ${companyId} and asset_id is null`;
/** The first save of a server adds up everything itself, and starts the sum that the next saves use. */
async function saveFirst(fixture: Fixture) {
  expect(await save(fixture)).toBe("saved");
  await besideFinished();
  checks();
}
/** Saves until a save starts the next full sum, and waits for its answer. */
async function saveUntilNextSum(fixture: Fixture) {
  interval("1");
  const end = Date.now() + 30_000;
  do {
    expect(Date.now()).toBeLessThan(end);
    expect(await save(fixture)).toBe("saved");
  } while (checks().beside === 0);
  interval(undefined);
  await besideFinished();
}

it("takes the full sum beside the saves while there is room, and lets it decide when there may be none", async () => {
  const fixture = await server.fixture();
  await stored(fixture, 12 * GIB);
  await saveFirst(fixture);
  for (let count = 0; count < 5; count++) expect(await save(fixture)).toBe("saved");
  expect(checks()).toEqual({ short: 5, full: 0, beside: 0 });

  await olderServerReserves(fixture, 7, GIB); // All the room there is. The memory of this server is unchanged.
  expect(await save(fixture)).toBe(FULL);
  expect(checks()).toMatchObject({ short: 1, full: 3 });
  await releaseReservations(fixture);
  limit(200 * GIB);
  await stored(fixture, 108 * GIB);
  await saveUntilNextSum(fixture);
  expect(await save(fixture)).toBe("saved");
  expect(checks()).toEqual({ short: 1, full: 0, beside: 0 });

  limit(125 * GIB); // One more fits into the 5 GiB that are left, but they are in the last sixteenth.
  expect(await save(fixture)).toBe("saved");
  expect(checks()).toMatchObject({ short: 0, full: 1 });
}, 90_000);

it("adds at most one full sum beside the saves for each pause, and one short read without room for each sum, when room comes and goes", async () => {
  const fixture = await server.fixture();
  await stored(fixture, 12 * GIB);
  interval("30");
  const pause = 3_000; // A tenth of the interval: 60 s of the 10 minutes.
  await saveFirst(fixture);
  // The pause counts from the start of a sum. Once it is over, a used-up sum is replaced at once, and the new one can be used up right after it.
  for (const start = performance.now(); performance.now() - start < pause;) expect(await save(fixture)).toBe("saved");
  expect(checks()).toMatchObject({ full: 0, beside: 0 });
  const start = performance.now();
  for (let round = 0; round < 6; round++) {
    await olderServerReserves(fixture, 8, GIB);
    for (const result of [FULL, FULL]) expect(await save(fixture)).toBe(result);
    await releaseReservations(fixture);
    expect(await save(fixture)).toBe("saved");
    await besideFinished(); // So the next refusal uses up the new sum, if there is one.
  }
  const { short, full, beside } = checks(), pauses = Math.floor((performance.now() - start) / pause);
  expect(full).toBeLessThanOrEqual(6 * (3 + 3 + 1)); // What these saves always ran.
  expect(beside).toBeGreaterThan(0);
  expect(beside).toBeLessThanOrEqual(1 + pauses);
  expect(short).toBeLessThanOrEqual(1 + beside); // None of these reads finds room: one for the sum from before, one for each new sum.

  // The last round can have started a sum that is not used up yet. Use it up, or the next one waits for the whole interval.
  await olderServerReserves(fixture, 8, GIB);
  expect(await save(fixture)).toBe(FULL);
  await releaseReservations(fixture);
  checks();
  // After the pause, the server does not wait for the rest of the interval.
  for (const end = Date.now() + 25_000; checks().beside === 0;) {
    expect(Date.now()).toBeLessThan(end);
    expect(await save(fixture)).toBe("saved");
  }
  await besideFinished();
  checks();
  expect(await save(fixture)).toBe("saved");
  expect(checks()).toEqual({ short: 1, full: 0, beside: 0 });
}, 90_000);

it("takes the next full sum after 2,000 newer reservations, and stops reading at 5,000", async () => {
  const fixture = await server.fixture();
  await saveFirst(fixture);
  await olderServerReserves(fixture, 1_900, 1);
  expect(await save(fixture)).toBe("saved");
  expect(checks()).toEqual({ short: 1, full: 0, beside: 0 });
  await olderServerReserves(fixture, 100, 1);
  expect(await save(fixture)).toBe("saved");
  await besideFinished();
  expect(checks()).toEqual({ short: 1, full: 0, beside: 1 });
  expect(await save(fixture)).toBe("saved");
  expect(checks()).toEqual({ short: 1, full: 0, beside: 0 });

  await olderServerReserves(fixture, 5_000, 1);
  expect(await save(fixture)).toBe("saved");
  expect(checks()).toMatchObject({ short: 1, full: 1 });
}, 90_000);

it("takes the next full sum after the interval, uses none older than two, and takes none beside the saves when turned off", async () => {
  const fixture = await server.fixture();
  await saveFirst(fixture);
  for (const start = performance.now(); performance.now() - start < 2_000;) expect(await save(fixture)).toBe("saved");
  expect(checks()).toMatchObject({ full: 0, beside: 0 });
  interval("1");
  expect(await save(fixture)).toBe("saved");
  await besideFinished();
  expect(checks()).toEqual({ short: 0, full: 1, beside: 1 });
  interval("off");
  for (let count = 0; count < 3; count++) expect(await save(fixture)).toBe("saved");
  expect(checks()).toEqual({ short: 0, full: 3, beside: 0 });
}, 90_000);

it("counts a reservation that was still open while the full sum ran", async () => {
  const fixture = await server.fixture(), { companyId } = fixture;
  limit(3.5 * GIB);
  const waits = (query: string) => vi.waitFor(async () => expect(await admin`select from pg_stat_activity
    where wait_event_type = 'Lock' and query like ${query}`).toHaveLength(1), { timeout: 20_000, interval: 50 });
  const [reservations, assets, other] = await Promise.all([sql().reserve(), sql().reserve(), sql().reserve()]);
  try {
    // Stop the save at its reservation. Then queue behind it, for the files and for the company's lock.
    await reservations`begin`;
    await reservations`lock table runner_api_response_reservations in share mode`;
    const saving = save(fixture);
    await waits('insert into "runner_api_response_reservations"%');
    await assets`begin`;
    const filesLocked = assets`lock table assets in access exclusive mode`.execute();
    await waits("lock table assets%");
    await other`begin`;
    await other`set local session_replication_role = replica`; // No foreign key checks: they would wait for the files.
    const companyLocked = other`select pg_advisory_xact_lock(hashtextextended(${`runner-api-capture:${companyId}`}, 0))`.execute();
    await waits("select pg_advisory_xact_lock%");
    // The save gets its reservation and starts the full sum, which now waits for the files.
    await reservations`commit`;
    await filesLocked;
    await waits('%sum("assets"."byte_size")%');
    // Another server reserves 3 GiB. That is still open when the sum runs, and a later transaction is already over.
    await companyLocked;
    await other`insert into runner_api_response_reservations (company_id, reserved_bytes) select ${companyId}, ${GIB} from generate_series(1, 3)`;
    await admin`select pg_current_xact_id()`;
    await assets`commit`;
    await besideFinished();
    await other`commit`;
    expect(await saving).toBe("saved");
  } finally {
    for (const connection of [reservations, assets, other]) { await connection`rollback`; connection.release(); }
  }
  checks();
  expect(await save(fixture)).toBe(FULL);
  expect(checks()).toMatchObject({ short: 1, full: 3 });
}, 90_000);

// From here on, the database changes under the server, and what the server remembers no longer fits it.

const running = (pid: number) => { try { process.kill(pid, 0); return true; } catch { return false; } };
async function stopDatabase() {
  const pid = Number(readFileSync(join(files, "postmaster.pid"), "utf8").split("\n")[0]);
  process.kill(pid, "SIGINT");
  await vi.waitFor(() => expect(running(pid)).toBe(false), { timeout: 30_000, interval: 50 });
}
/** Stops the database server, runs `work` on its files, and starts it again on the same port. */
async function restartDatabase(work: () => void = () => undefined) {
  const [command, ...args] = readFileSync(join(files, "postmaster.opts"), "utf8").match(/"[^"]*"|\S+/g)!.map(part => part.replaceAll('"', ""));
  await stopDatabase();
  work();
  const started = restarted = spawn(command!, args, { stdio: "ignore" });
  process.once("exit", () => started.kill("SIGQUIT"));
  await answers();
}
/** Runs `work` while nobody is connected to the server's database. */
async function withoutConnections(name: string, work: () => Promise<unknown>) {
  await admin.unsafe(`alter database ${name} allow_connections false`);
  await vi.waitFor(async () => expect(await admin`select pg_terminate_backend(pid) from pg_stat_activity where datname = ${name}`).toEqual([]), 20_000);
  await work();
}
/** Gives `copy` the name of the server's database. */
async function takeThePlace(copy: string) {
  const [{ name }] = await sql()`select current_database() as name` as unknown as [{ name: string }];
  await withoutConnections(name, async () => {
    await admin.unsafe(`alter database ${name} rename to before_${copy}`);
    await admin.unsafe(`alter database ${copy} rename to ${name}`);
  });
  await answers();
}
const backup = (name: string) => runDatabaseBackup({ connectionString: server.databaseUrl, backupDir: join(server.root, name),
  retention: { dailyDays: 1, weeklyWeeks: 1, monthlyMonths: 1 }, backupEngine: "javascript" });

it("forgets its full sum when the database restarts, also on an older copy of its files", async () => {
  const fixture = await server.fixture();
  await stored(fixture, 14 * GIB);
  await saveFirst(fixture);
  const older = join(server.root, "older-files");
  await restartDatabase(() => cpSync(files, older, { recursive: true }));
  expect(await save(fixture)).toBe("saved");
  expect(checks()).toMatchObject({ short: 1, full: 1 });

  // The older copy gives out numbers again that the server has already seen.
  for (let count = 0; count < 40; count++) await olderServerReserves(fixture, 1, 1);
  await saveUntilNextSum(fixture);
  await restartDatabase(() => { rmSync(files, { recursive: true }); cpSync(older, files, { recursive: true }); });
  for (let count = 0; count < 12; count++) await olderServerReserves(fixture, 1, GIB / 2);
  expect(await save(fixture)).toBe(FULL);
  expect(checks()).toMatchObject({ short: 1, full: 3 });
}, 180_000);

it("forgets its full sum when one database process dies and the last commits are lost", async () => {
  const fixture = await server.fixture();
  await stored(fixture, 14 * GIB);
  await saveFirst(fixture);
  await admin`alter system set synchronous_commit = off`;
  await admin`alter system set wal_writer_delay = '10s'`;
  await admin`select pg_reload_conf()`;
  try {
    await admin`checkpoint`;
    for (let count = 0; count < 40; count++) await olderServerReserves(fixture, 1, 1);
    await saveUntilNextSum(fixture);
    const victim = await sql().reserve();
    const [{ pid }] = await victim`select pg_backend_pid() as pid` as unknown as [{ pid: number }];
    process.kill(pid, "SIGKILL");
    await victim`select 1`.catch(() => undefined);
    victim.release();
    await answers();
  } finally {
    await vi.waitFor(() => admin`alter system reset synchronous_commit`, { timeout: 30_000, interval: 100 });
    await admin`alter system reset wal_writer_delay`;
    await admin`select pg_reload_conf()`;
  }
  for (let count = 0; count < 12; count++) await olderServerReserves(fixture, 1, GIB / 2);
  expect(await save(fixture)).toBe(FULL);
  expect(checks()).toMatchObject({ short: 1, full: 3 });
}, 120_000);

it("forgets its full sum when a backup is restored in place", async () => {
  const fixture = await server.fixture();
  await stored(fixture, 19.5 * GIB);
  const { backupFile } = await backup("in-place");
  await sql()`delete from assets where company_id = ${fixture.companyId}`;
  await saveFirst(fixture);
  await runDatabaseRestore({ connectionString: server.databaseUrl, backupFile });
  expect(await save(fixture)).toBe(FULL);
  expect(checks()).toMatchObject({ short: 1, full: 3 });
}, 180_000);

it("forgets its full sum when a copy takes the place of the database", async () => {
  const fixture = await server.fixture();
  await stored(fixture, 19.5 * GIB);
  const [{ name }] = await sql()`select current_database() as name` as unknown as [{ name: string }];
  await withoutConnections(name, () => admin.unsafe(`create database copied template ${name}`));
  await admin.unsafe(`alter database ${name} allow_connections true`);
  await answers();
  await sql()`delete from assets where company_id = ${fixture.companyId}`;
  await saveFirst(fixture);
  await takeThePlace("copied");
  expect(await save(fixture)).toBe(FULL);
  expect(checks()).toMatchObject({ short: 1, full: 3 });
}, 180_000);

it("counts right in a new database whose restored reservations have higher numbers than its own", async () => {
  const fixture = await server.fixture(), { companyId } = fixture;
  await stored(fixture, 10 * GIB);
  await sql()`update runner_api_response_reservations set inserted_xact = inserted_xact + 1000000000 where company_id = ${companyId}`;
  const { backupFile } = await backup("new-database");
  await admin`create database restored`;
  await runDatabaseRestore({ connectionString: Object.assign(new URL(server.databaseUrl), { pathname: "/restored" }).toString(), backupFile });
  await sql()`delete from assets where company_id = ${companyId}`;
  await saveFirst(fixture);
  await takeThePlace("restored");
  expect(await save(fixture)).toBe("saved");
  expect(checks()).toMatchObject({ short: 1, full: 1 });
  await saveUntilNextSum(fixture);
  expect(await save(fixture)).toBe("saved");
  expect(checks()).toEqual({ short: 1, full: 0, beside: 0 }); // The 10 GiB are in the sum, and not counted again.
  await olderServerReserves(fixture, 10, GIB);
  expect(await save(fixture)).toBe(FULL);
}, 180_000);
