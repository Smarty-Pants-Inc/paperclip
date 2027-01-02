import { spawn } from "node:child_process";
import { createDecipheriv, createHash, randomBytes, randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdtemp, readFile, rename, rm, writeFile } from "node:fs/promises";
import { createServer, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createDb, nativeHarnessBackups, nativeRunnerCheckpoints } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// Fork. The secrets master key seals stored secrets, saved run states and more. A server that lost it used to make a new
// one at the next write, and nothing sealed before could be opened any more. These tests start the real server as its own
// process on a real database, use it over HTTP, and take its key away. Nothing of ours is replaced by a stand-in.
const support = await getEmbeddedPostgresTestSupport();
const START_DEADLINE_MS = 120_000;
const serverRoot = fileURLToPath(new URL("../..", import.meta.url));
// What sealed material looks like where it is stored; made-up bytes, since a refused start never opens it.
const sealed = () => ({ scheme: "local_encrypted_v1", iv: randomBytes(12).toString("base64"), tag: randomBytes(16).toString("base64"),
  ciphertext: randomBytes(32).toString("base64") });

/** One instance: a database and a home folder that stay while its server is started and stopped. */
async function instance() {
  const database = await startEmbeddedPostgresTestDatabase("paperclip-lost-master-key-");
  const db = createDb(database.connectionString);
  const home = await mkdtemp(join(tmpdir(), "paperclip-lost-master-key-"));
  const keyFile = join(home, "secrets", "master.key");
  const stops = new Set<() => Promise<void>>();

  /** Starts the server. Settles when it is up, or with its exit code and output when it stops before that. */
  async function start(env: Record<string, string> = {}) {
    const reservation = createServer();
    await new Promise<void>((resolve) => reservation.listen(0, "127.0.0.1", resolve));
    const port = (reservation.address() as AddressInfo).port;
    await new Promise<void>((resolve) => reservation.close(() => resolve()));
    const config = join(home, "config.json");
    await writeFile(config, JSON.stringify({
      $meta: { version: 1, updatedAt: new Date().toISOString(), source: "onboard" },
      database: { mode: "postgres", connectionString: database.connectionString, backup: { enabled: false, intervalMinutes: 60, dir: join(home, "backups") } },
      logging: { mode: "file", logDir: join(home, "logs") },
      server: { deploymentMode: "local_trusted", exposure: "private", bind: "loopback", host: "127.0.0.1", port, serveUi: false },
      storage: { provider: "local_disk", localDisk: { baseDir: join(home, "storage") } },
      secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath: keyFile } },
      telemetry: { enabled: false }, updates: { checkEnabled: false },
    }), { mode: 0o600 });
    const child = spawn(process.execPath, ["--import", join(serverRoot, "node_modules/tsx/dist/loader.mjs"), join(serverRoot, "src/index.ts")], {
      cwd: serverRoot, stdio: ["ignore", "pipe", "pipe"],
      env: {
        PATH: process.env.PATH, TMPDIR: process.env.TMPDIR, HOME: home, NODE_ENV: "production",
        PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: config, PAPERCLIP_INSTANCE_ID: "lost-master-key",
        PAPERCLIP_RUNNER_STATE_DIR: join(home, "durable-sessions"), CODEX_HOME: join(home, "codex"), DATABASE_URL: database.connectionString,
        PAPERCLIP_AGENT_JWT_SECRET: randomUUID(), PAPERCLIP_DECISION_SIGNING_SECRET: `${randomUUID()}${randomUUID()}`,
        PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: randomUUID(), BETTER_AUTH_SECRET: randomUUID(),
        PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false",
        PAPERCLIP_MIGRATION_PROMPT: "never", ...env,
      },
    });
    let output = "";
    const exited = new Promise<number | null>((resolve) => child.once("exit", (code) => resolve(code)));
    const stop = async () => { child.kill("SIGTERM"); await exited; stops.delete(stop); };
    stops.add(stop);
    let deadline: NodeJS.Timeout | undefined;
    const up = new Promise<"up">((resolve, reject) => {
      deadline = setTimeout(() => reject(new Error(`The server neither came up nor stopped:\n${output.slice(-3000)}`)), START_DEADLINE_MS);
      for (const stream of [child.stdout, child.stderr]) stream.on("data", (chunk) => {
        output += String(chunk);
        if (output.includes("Server startup recovery complete")) resolve("up");
      });
    });
    const first = await Promise.race([up, exited]).finally(() => clearTimeout(deadline));
    // The port asked for can be taken meanwhile. Then the server picks the next one and names it.
    const listening = /startup recovery complete on .*:(\d+)/.exec(output)?.[1] ?? port;
    const api = async (method: string, path: string, body?: unknown) => {
      const response = await fetch(`http://127.0.0.1:${listening}/api${path}`, { method,
        headers: body === undefined ? {} : { "content-type": "application/json" }, body: body === undefined ? undefined : JSON.stringify(body) });
      return { status: response.status, body: await response.json().catch(() => null) as any };
    };
    return { started: first === "up", exitCode: first === "up" ? null : first, output: () => output, api, stop };
  }

  return { db, home, keyFile, connectionString: database.connectionString, config: join(home, "config.json"), start, async dispose() {
    for (const stop of [...stops]) await stop();
    await db.$client.end({ timeout: 5 });
    await database.cleanup();
    await rm(home, { recursive: true, force: true });
  } };
}

describe.skipIf(!support.supported)("a server that lost its secrets master key", () => {
  let used: Awaited<ReturnType<typeof instance>>;
  let fresh: Awaited<ReturnType<typeof instance>>;
  beforeAll(async () => { used = await instance(); fresh = await instance(); }, 120_000);
  afterAll(async () => { await used?.dispose(); await fresh?.dispose(); }, 120_000);

  function expectRefused(server: Awaited<ReturnType<typeof fresh.start>>, keyFile: string) {
    expect(server.started).toBe(false);
    expect(server.exitCode).not.toBe(0);
    expect(server.output()).toContain("Refusing to start");
    expect(server.output()).toContain("Set PAPERCLIP_SECRETS_MASTER_KEY");
    expect(existsSync(keyFile)).toBe(false);
  }

  it("makes its key when it is new, never replaces it while it runs, and does not start again without it", async () => {
    const away = join(used.home, "key-put-away");
    const first = await used.start();
    expect(first.started, first.output().slice(-3000)).toBe(true);
    const company = await first.api("POST", "/companies", { name: "Made-up company" });
    expect(company.status).toBe(201);
    const secrets = `/companies/${company.body.id}/secrets`;
    expect((await first.api("POST", secrets, { name: "FIRST", value: "made-up value one" })).status).toBe(201);
    expect(existsSync(used.keyFile)).toBe(true);

    // The key goes away while the server runs.
    await rename(used.keyFile, away);
    const refused = await first.api("POST", secrets, { name: "SECOND", value: "made-up value two" });
    expect(refused.status, JSON.stringify(refused.body)).toBe(503);
    // The refusal says why, and what puts it right.
    expect(refused.body.error).toContain("master key is missing");
    expect(refused.body.error).toContain("PAPERCLIP_SECRETS_MASTER_KEY");
    expect(existsSync(used.keyFile)).toBe(false);
    const health = await first.api("GET", `/companies/${company.body.id}/secret-providers/health`);
    expect(health.body.providers.find((row: { provider: string }) => row.provider === "local_encrypted").status).toBe("error");
    // With the same file back, the running server goes on. Nothing of the refused write was kept, so its name is free.
    await rename(away, used.keyFile);
    expect((await first.api("POST", secrets, { name: "SECOND", value: "made-up value two" })).status).toBe(201);
    await rename(used.keyFile, away);
    await first.stop();

    expectRefused(await used.start(), used.keyFile);

    // The same key, now in the setting: the server starts, and makes no file beside it.
    const back = await used.start({ PAPERCLIP_SECRETS_MASTER_KEY: await readFile(away, "utf8") });
    expect(back.started, back.output().slice(-3000)).toBe(true);
    expect((await back.api("POST", secrets, { name: "THIRD", value: "made-up value three" })).status).toBe(201);
    expect(existsSync(used.keyFile)).toBe(false);
    await back.stop();
  }, 600_000);

  it("refuses when a saved run state is the only sealed row, or sealed material lies deeper in a record", async () => {
    const saved = await fresh.db.transaction(async (tx) => {
      // The row alone matters here, not the run it belongs to.
      await tx.execute(sql`set local session_replication_role = replica`);
      return tx.insert(nativeRunnerCheckpoints).values({ companyId: randomUUID(), runId: randomUUID(), issueId: randomUUID(),
        part: "header", material: sealed() }).returning({ runId: nativeRunnerCheckpoints.runId });
    });
    expect(saved).toHaveLength(1);
    expectRefused(await fresh.start(), fresh.keyFile);

    await fresh.db.delete(nativeRunnerCheckpoints);
    await fresh.db.insert(nativeHarnessBackups).values({ companyId: randomUUID(), issueId: randomUUID(), runId: randomUUID(),
      scopeDigest: "made-up", manifestSha256: "made-up", reference: { objectKey: "made-up", material: sealed() } });
    expectRefused(await fresh.start(), fresh.keyFile);

    // A stored run trace in the middle of its move, and nothing else.
    const trace = randomUUID();
    await fresh.db.transaction(async (tx) => {
      await tx.execute(sql`set local session_replication_role = replica`);
      await tx.execute(sql`delete from native_harness_backups`);
      await tx.execute(sql`insert into provider_trace_records (id, company_id, run_id, provider, trace_ref, requested_by, expires_at)
        values (${trace}, gen_random_uuid(), gen_random_uuid(), 'made-up', 's3-import-v1:company/run/aa.ndjson', 'test', now())`);
    });
    expectRefused(await fresh.start(), fresh.keyFile);
    await fresh.db.execute(sql`delete from provider_trace_records where id = ${trace}`);

    // With nothing sealed left, the same database is a new instance's again.
    await fresh.db.delete(nativeHarnessBackups);
    const server = await fresh.start();
    expect(server.started, server.output().slice(-3000)).toBe(true);
    expect(existsSync(fresh.keyFile)).toBe(true);
    await server.stop();
  }, 600_000);
});

describe.skipIf(!support.supported)("a change of the secrets master key", () => {
  const OLD = randomBytes(32).toString("base64"), NEW = randomBytes(32).toString("base64");
  const name = (key: string) => createHash("sha256").update(Buffer.from(key, "base64")).digest("hex").slice(0, 12);
  const keys = (writes: string, reads?: string) => ({ PAPERCLIP_SECRETS_MASTER_KEY: writes, ...(reads ? { PAPERCLIP_SECRETS_MASTER_KEY_READ_ONLY: reads } : {}) });
  /** Opens stored material with one key alone, without our own code. */
  const opens = (key: string, material: Record<string, string>) => {
    const decipher = createDecipheriv("aes-256-gcm", Buffer.from(key, "base64"), Buffer.from(material.iv!, "base64"));
    decipher.setAuthTag(Buffer.from(material.tag!, "base64"));
    try { return Buffer.concat([decipher.update(Buffer.from(material.ciphertext!, "base64")), decipher.final()]).toString(); } catch { return null; }
  };
  let place: Awaited<ReturnType<typeof instance>>;
  beforeAll(async () => { place = await instance(); }, 120_000);
  afterAll(async () => { await place?.dispose(); }, 120_000);

  async function status(env: Record<string, string>) {
    const child = spawn(process.execPath, ["--import", join(serverRoot, "node_modules/tsx/dist/loader.mjs"), join(serverRoot, "src/maintenance/secrets-master-key.ts")], {
      cwd: serverRoot, stdio: ["ignore", "pipe", "pipe"],
      env: { PATH: process.env.PATH, HOME: place.home, PAPERCLIP_HOME: place.home, PAPERCLIP_CONFIG: place.config, DATABASE_URL: place.connectionString, ...env } });
    let output = "";
    for (const stream of [child.stdout, child.stderr]) stream.on("data", (chunk) => { output += String(chunk); });
    const code = await new Promise<number | null>((resolve) => child.once("exit", resolve));
    return { code, output };
  }

  it("lets servers with two writing keys work side by side, goes back once, and never starts without a key that has data", async () => {
    const { db } = place;
    const up = async (env: Record<string, string>) => {
      const server = await place.start(env);
      expect(server.started, server.output().slice(-3000)).toBe(true);
      return server;
    };
    const refused = async (env: Record<string, string>, reason: string) => {
      const server = await place.start(env);
      expect(server.started, reason).toBe(false);
      expect(server.output()).toContain(reason);
    };
    const first = await up(keys(OLD));
    const company = await first.api("POST", "/companies", { name: "Made-up company" });
    const base = `/companies/${company.body.id}/secrets`;
    const store = async (server: typeof first, label: string) => {
      const answer = await server.api("POST", base, { name: label, value: `value of ${label}` });
      expect(answer.status, JSON.stringify(answer.body)).toBe(201);
    };
    const stored = async () => [...await db.execute<{ name: string; material: Record<string, string> }>(sql`select s.name, v.material from company_secret_versions v
      join company_secrets s on s.id = v.secret_id order by v.created_at, v.version`)];
    await store(first, "ONE");
    await first.stop();
    // A value from a release whose values did not name their key.
    await db.execute(sql`update company_secret_versions set material = material - 'keyId'`);

    // Step 1: every server can read the new key. Only together with a signing secret of its own, and only with a key that fits.
    await refused({ ...keys(OLD, NEW), PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: "" }, "Set PAPERCLIP_TOOL_ACTION_SIGNING_SECRET");
    await refused(keys(NEW, randomBytes(32).toString("base64")), "opens what this instance has encrypted");
    const both = await up(keys(OLD, NEW));
    await store(both, "TWO");
    // Step 2: the next server writes with the new key while this one is still at work with the old one.
    const swapped = await up(keys(NEW, OLD));
    await store(swapped, "THREE");
    await store(both, "FOUR");
    expect((await status(keys(NEW, OLD))).output).toContain("1 running servers do not encrypt with");
    const used = (await stored()).map((row) => [row.name, opens(OLD, row.material) ? "old" : opens(NEW, row.material) ? "new" : "none"]);
    expect(used).toEqual([["ONE", "old"], ["TWO", "old"], ["THREE", "new"], ["FOUR", "old"]]);
    await both.stop();
    // An idle server without a note is seen by its open connection.
    const idle = createDb(place.connectionString, { applicationName: `paperclip:${randomUUID()}`, maxConnections: 1 });
    await idle.execute(sql`select 1`);
    expect((await status(keys(NEW, OLD))).output).toContain("no note");
    await idle.$client.end({ timeout: 5 });
    const now = await status(keys(NEW, OLD));
    expect(now.code, now.output).toBe(0);
    expect(now.output).toContain(`"everyServerEncryptsWith":"${name(NEW)}","servers":1`);
    await swapped.stop();
    // From here on both keys have data.
    await refused(keys(NEW), name(OLD));
    await refused(keys(OLD), name(NEW));

    // The way back: the old key writes again, and the new one stays readable.
    const back = await up(keys(OLD, NEW));
    await store(back, "FIVE");
    await back.stop();
    const again = await up(keys(NEW, OLD));
    await store(again, "SIX");
    await again.stop();
    const all = await stored();
    expect(all.map((row) => opens(OLD, row.material) ?? opens(NEW, row.material))).toEqual(["ONE", "TWO", "THREE", "FOUR", "FIVE", "SIX"].map((label) => `value of ${label}`));
    expect(all.map((row) => row.material.keyId ?? null)).toEqual([null, name(OLD), name(NEW), name(OLD), name(OLD), name(NEW)]);
    const [keep] = await db.execute<{ servers: number }>(sql`select count(*)::int as servers from secrets_master_key_servers where stopped_at is null`);
    expect(keep!.servers).toBe(0);
  }, 900_000);
});
