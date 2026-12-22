import { randomUUID } from "node:crypto";
import { startEmbeddedPostgresTestDatabase } from "@paperclipai/db";
import { afterAll, beforeAll, expect, it } from "vitest";
import { startRunnerApiTestServer } from "../../__tests__/helpers/runner-api-server.js";

// test-budget:allow-standalone-db: measure real query buffers on a private PostgreSQL server.
let pg: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
type Fixture = Awaited<ReturnType<typeof server.fixture>>;
const gib = 1024 ** 3;
const originalSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
const originalLimit = process.env.PAPERCLIP_RUNNER_API_COMPANY_CAPTURE_MAX_BYTES;

beforeAll(async () => {
  process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
  pg = await startEmbeddedPostgresTestDatabase("capture-window-", { trackPlanning: true });
  server = await startRunnerApiTestServer({ databaseUrl: pg.connectionString });
  await server.db.$client`create extension if not exists pg_stat_statements`;
}, 120_000);

afterAll(async () => {
  if (originalSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
  else process.env.PAPERCLIP_AGENT_JWT_SECRET = originalSecret;
  if (originalLimit === undefined) delete process.env.PAPERCLIP_RUNNER_API_COMPANY_CAPTURE_MAX_BYTES;
  else process.env.PAPERCLIP_RUNNER_API_COMPANY_CAPTURE_MAX_BYTES = originalLimit;
  await server?.close();
  await pg?.cleanup();
});

function save(f: Fixture, limit = 2 * gib) {
  process.env.PAPERCLIP_RUNNER_API_COMPANY_CAPTURE_MAX_BYTES = String(limit);
  return f.authority.execute({ tool: "save_api_response", callId: randomUUID(), arguments: {
    operationId: "GET /api/projects/{id}", pathParams: { id: f.projectId },
  } });
}

async function keep(c: string, bytes: number) {
  const [asset] = await server.db.$client`insert into assets(company_id, provider, object_key, content_type, byte_size, sha256, created_at)
    values (${c}, 'local_disk', ${c + "/runner-api/keep/" + randomUUID()}, 'text/plain', ${bytes}, repeat('a',64),
      now() - interval '1 day') returning id`;
  return asset!.id as string;
}

const refused = { ok: false, error: "api_response_company_storage_limit" };

it("charges another writer's hold, then its saved bytes, at the two GiB boundary", async () => {
  const f = await server.fixture();
  const c = f.companyId;
  const db = server.db.$client;
  await keep(c, gib);
  const result = await save(f) as { artifact: { artifactId: string } };
  expect(result).toMatchObject({ ok: true });
  // Remove only the warm-up response. Exactly one more reservation fits.
  await db`delete from assets where company_id = ${c} and id = ${result.artifact.artifactId}`;
  const id = randomUUID();
  await db.begin(async tx => {
    await tx`select pg_advisory_xact_lock(hashtextextended(${"runner-api-capture:" + c}, 0))`;
    await tx`insert into runner_api_response_reservations(id, company_id, run_id, reserved_bytes)
      values (${id}, ${c}, ${f.runId}, ${gib})`;
  });
  expect(await save(f)).toMatchObject(refused);
  await db.begin(async tx => {
    await tx`select pg_advisory_xact_lock(hashtextextended(${"runner-api-capture:" + c}, 0))`;
    const [asset] = await tx`insert into assets(company_id, provider, object_key, content_type, byte_size, sha256)
      values (${c}, 'local_disk', ${c + "/runner-api/new"}, 'text/plain', 1, repeat('b',64)) returning id`;
    await tx`update runner_api_response_reservations set asset_id = ${asset!.id}, reserved_bytes = 1 where company_id = ${c} and id = ${id}`;
  });
  expect(await save(f)).toMatchObject(refused);
  expect(await db`select from runner_api_response_reservations where company_id = ${c}`).toHaveLength(1);
});

it("counts a writer that reserved before the cut and entered the lock with an older transaction timestamp", async () => {
  const f = await server.fixture();
  const c = f.companyId;
  const db = server.db.$client;
  const [hold] = await db`insert into runner_api_response_reservations(company_id, run_id, reserved_bytes, created_at)
    values (${c}, ${f.runId}, ${gib}, now() - interval '30 minutes') returning id`;
  expect(await save(f)).toMatchObject({ ok: true });
  // Reproduce the stored timestamps of the delayed transaction without a wall-clock wait.
  await db.begin(async tx => {
    await tx`select pg_advisory_xact_lock(hashtextextended(${"runner-api-capture:" + c}, 0))`;
    const [asset] = await tx`insert into assets(company_id, provider, object_key, content_type, byte_size, sha256, created_at)
      values (${c}, 'local_disk', ${c + "/runner-api/keep/late"}, 'text/plain', ${gib}, repeat('c',64),
        now() - interval '20 minutes') returning id`;
    await tx`update runner_api_response_reservations set asset_id = ${asset!.id} where company_id = ${c} and id = ${hold!.id}`;
  });
  expect(await save(f)).toMatchObject(refused);
});

it("does not publish an estimate from a rolled back reservation", async () => {
  const f = await server.fixture();
  const c = f.companyId;
  const db = server.db.$client;
  // A real constraint failure after measuring usage rolls back the transaction.
  await db`alter table runner_api_response_reservations add constraint prevent_hold check (asset_id is not null) not valid`;
  try {
    await expect(save(f)).rejects.toThrow();
  } finally {
    await db`alter table runner_api_response_reservations drop constraint prevent_hold`;
  }
  expect(await db`select from runner_api_response_reservations where company_id = ${c}`).toHaveLength(0);
  await keep(c, gib + 1);
  expect(await save(f)).toMatchObject(refused);
});

it("checks the exact total before refusing or evicting when old data has gone", async () => {
  const f = await server.fixture();
  const c = f.companyId;
  const id = await keep(c, gib);
  expect(await save(f)).toMatchObject({ ok: true });
  await server.db.$client`delete from assets where company_id = ${c} and id = ${id}`;
  expect(await save(f)).toMatchObject({ ok: true });
  expect(await server.db.$client`select from activity_log where company_id = ${c} and action = 'asset.evicted'`).toHaveLength(0);
});

it("does not reread a large saved history on the next admission", async () => {
  const f = await server.fixture();
  const c = f.companyId;
  const db = server.db.$client;
  await db`with saved as (insert into assets(company_id, provider, object_key, content_type, byte_size, sha256, created_at)
    select ${c}, 'local_disk', ${c} || '/runner-api/keep/' || n, 'text/plain', 512, repeat('d',64),
      now() - interval '1 day' - n * interval '1 second' from generate_series(1, 10000) n returning id)
    insert into runner_api_response_reservations(company_id, asset_id, reserved_bytes)
      select ${c}, id, 512 from saved`;
  await db`analyze assets`;
  await db`analyze runner_api_response_reservations`;
  expect(await save(f)).toMatchObject({ ok: true });
  await db`select pg_stat_statements_reset()`;
  expect(await save(f)).toMatchObject({ ok: true });
  const [usage] = await db`select sum(calls) as calls, sum(shared_blks_hit + shared_blks_read) as blocks
    from pg_stat_statements where toplevel and query like '%sum(%' and query like '%assets%'
      and query like '%runner_api_response_reservations%'`;
  expect(Number(usage!.calls)).toBe(1);
  expect(Number(usage!.blocks)).toBeLessThan(150);
}, 60_000);
