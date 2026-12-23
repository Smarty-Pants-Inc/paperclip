// test-budget:allow-standalone-db: only the server dies; the database and HTTP store must survive it.
import { createServer as tlsServer } from "node:tls";
import { createConnection, type Server } from "node:net";
import { execFileSync, spawn } from "node:child_process";
import { generateKeyPairSync, randomUUID } from "node:crypto";
import { once } from "node:events";
import { existsSync } from "node:fs";
import { copyFile, mkdir, mkdtemp, readdir, rename, symlink, readFile, writeFile, rm } from "node:fs/promises";
import { createServer, type RequestListener } from "node:http";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { createDb, startEmbeddedPostgresTestDatabase } from "@paperclipai/db";
import { createMaintenanceS3Boundary } from "./helpers/maintenance/s3-boundary.js";

// No server modules: start the real API/controller, its local sandbox worker, runnerd and the Codex test program.
// The store records every read, including launch files. Only the controller and its children die at the cut.
const root = resolve(import.meta.dirname, "../../..");

const target = join(root, "packages/paperclip-runner/runner/target");
function bin(name: string) {
  const file = ["release", "debug"].map(mode => join(target, mode, name)).find(path => existsSync(path));
  if (!file) throw new Error(`Build ${name} before running the backup suite`);
  return file;
}

async function listen(server: Server) {
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("No port");
  return address.port;
}

type Mode = "cut" | "reuse" | "refused";
const faultsToTest = ["intact", "missing", "damaged", "one damaged answer", "one oversized answer", "access denied",
  "invalid object state", "one denial", "outage", "bad envelope", "key file", "session probe"] as const;
type Fault = typeof faultsToTest[number];

/** One real kill per kind of allocation. Replay the same cut with different faults by opening private
 * PostgreSQL template copies. No replay can see another's run, checkpoint, or local controller files. */
async function setup(mode: Mode) {
  const home = await mkdtemp(join(tmpdir(), "backup-cut-"));
  const plugin = join(home, "boxes");
  await mkdir(plugin);
  await writeFile(join(plugin, "package.json"), JSON.stringify({ name: "paperclip-plugin-boxes", version: "1.0.0", type: "module",
    paperclipPlugin: { manifest: "./manifest.js", worker: "./worker.js" } }));
  const manifest = {
    id: "test.boxes", apiVersion: 1, version: "1.0.0", displayName: "Local boxes",
    description: "Local allocation receipt provider", author: "Paperclip", categories: ["automation"],
    capabilities: ["environment.drivers.register"], entrypoints: { worker: "./worker.js" },
    environmentDrivers: [{ driverKey: "fake-plugin", kind: "sandbox_provider", displayName: "Local boxes", supportsReusableLeases: true,
      configSchema: { type: "object", properties: { reuseLease: { type: "boolean" }, privateWorkspace: { type: "boolean" } } } }],
  };
  await writeFile(join(plugin, "manifest.js"), `export default ${JSON.stringify(manifest)};`);
  await symlink(join(root, "server/node_modules"), join(plugin, "node_modules"));
  await copyFile(join(import.meta.dirname, "fixtures/stopped-box-copyback-provider.fork.mjs"), join(plugin, "worker.js"));
  const reserve = createServer();
  const port = await listen(reserve);
  const base = `http://127.0.0.1:${port}`;
  const cert = join(plugin, "runner.crt");
  const key = generateKeyPairSync("rsa", { modulusLength: 2048 }).privateKey.export({ type: "pkcs8", format: "pem" });
  execFileSync("sh", ["-c", 'cat | openssl req -new -key /dev/stdin -x509 "$@"', "tls", "-days", "1",
    "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1", "-addext", "basicConstraints=CA:FALSE",
    "-out", cert], { input: key });
  const tls = tlsServer({ key, cert: await readFile(cert) }, socket => {
    const api = createConnection(port, "127.0.0.1");
    api.on("error", () => socket.destroy());
    socket.on("error", () => api.destroy());
    socket.pipe(api).pipe(socket);
  });
  const runnerUrl = `wss://127.0.0.1:${await listen(tls)}`;
  const command = join(home, "codex");
  await writeFile(command, `#!/bin/sh
if [ "$1" = --version ]; then echo 'codex-cli 0.999.0'; exit 0; fi
exec '${bin("fake-codex-app-server")}' --state-file-in-codex-home --durable-turn-ids --require-existing-resume-state --call-log '${home}/requests' "$@"
`, { mode: 0o700 });
  const pg = await startEmbeddedPostgresTestDatabase("backup-postgres-", { localOnly: true, trackPlanning: true });
  const issue = randomUUID();
  const s3 = createMaintenanceS3Boundary();
  const answer = s3.server.listeners("request")[0] as RequestListener;
  let recording = false, uploaded = "", interrupted = "";
  let fault: Fault = "intact";
  const reads: string[] = [];
  let faults = 0;
  const front = createServer((req, res) => {
    const path = new URL(req.url!, "http://store").pathname;
    const backup = path.includes("/native-harness-backups/");
    if (recording && backup && req.method === "PUT") uploaded = path;
    if (req.method === "GET" && (backup || path.includes("/native-provider-artifacts/"))) {
      reads.push(path);
      const reject = (status: number, code: string) => {
        faults++;
        res.writeHead(status, { "content-type": "application/xml" }).end(`<Error><Code>${code}</Code></Error>`);
      };
      if (recording && uploaded === path) {
        interrupted = path;
        if (mode === "refused") return reject(403, "AccessDenied");
        recording = false;
        process.kill(-server.pid!, "SIGKILL");
        return;
      }
      if (path === interrupted) {
        if (fault === "missing") return reject(404, "NoSuchKey");
        if (fault === "damaged") { faults++; res.end("short"); return; }
        if (!faults && (fault === "one damaged answer" || fault === "one oversized answer")) {
          // Damage only this response. A same-length substitution exercises the digest, an extra byte the stream limit.
          const stored = s3.snapshot().objects.find(o => path.endsWith(o.key))!;
          faults++;
          res.end(Buffer.alloc(stored.bytes + (fault === "one oversized answer" ? 1 : 0)));
          return;
        }
        if (fault === "invalid object state") return reject(403, "InvalidObjectState");
        if (fault === "access denied" || (fault === "one denial" && !faults)) return reject(403, "AccessDenied");
        if (fault === "outage" && !faults) return reject(503, "ServiceUnavailable");
      }
    }
    answer(req, res);
  });
  const endpoint = `http://127.0.0.1:${await listen(front)}`;
  const config = join(home, "config.json");
  const configure = (connectionString: string) => writeFile(config, JSON.stringify({
    $meta: { version: 1, updatedAt: new Date().toISOString(), source: "onboard" },
    database: { mode: "postgres", connectionString, backup: { enabled: false, dir: join(home, "backups") } },
    logging: { mode: "file", logDir: join(home, "logs") },
    server: { deploymentMode: "local_trusted", exposure: "private", bind: "loopback", host: "127.0.0.1", port, serveUi: false },
    storage: { provider: "s3", s3: { bucket: "maintenance-test", region: "us-east-1", endpoint, forcePathStyle: true } },
    secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath: join(home, "master.key") } },
    telemetry: { enabled: false }, updates: { checkEnabled: false },
  }));
  const env = {
    PATH: process.env.PATH, HOME: home, NODE_ENV: "production", PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: config,
    HEARTBEAT_SCHEDULER_INTERVAL_MS: "10000", PAPERCLIP_INSTANCE_ID: "backup-test", PAPERCLIP_API_URL: base,
    PAPERCLIP_AGENT_JWT_SECRET: randomUUID(), PAPERCLIP_DECISION_SIGNING_SECRET: randomUUID(), PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: randomUUID(),
    PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false",
    PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_MIGRATION_AUTO_APPLY: "true", PAPERCLIP_MANAGED_RUNTIME_HTTPS: "off",
    PAPERCLIP_RUNNER_PUBLIC_URL: runnerUrl,
    PAPERCLIP_RUNNER_REMOTE_BINARY_PATH: bin("paperclip-runnerd"), PAPERCLIP_RUNNER_REMOTE_CODEX_PATH: command,
    AWS_EC2_METADATA_DISABLED: "true", AWS_ACCESS_KEY_ID: "fixture", AWS_SECRET_ACCESS_KEY: "fixture", AWS_MAX_ATTEMPTS: "1",
    PAPERCLIP_HARNESS_BACKUP_ENCODING: process.env.PAPERCLIP_HARNESS_BACKUP_ENCODING,
  };
  const api = async (method: string, route: string, body?: unknown) => {
    const response = await fetch(`${base}/api${route}`, { method, headers: { "content-type": "application/json" },
      body: body === undefined ? undefined : JSON.stringify(body) });
    if (!response.ok) throw new Error(`${route} responded ${response.status}`);
    return response.json() as Promise<{ id: string; status: string; content: string }>;
  };
  await new Promise<void>(resolve => reserve.close(() => resolve()));
  let log = "";
  function start(connectionString: string) {
    log = "";
    const child = spawn(process.execPath, ["--max-old-space-size=1350", "--import", "tsx", "src/index.ts"], {
      cwd: join(root, "server"), env: { ...env, DATABASE_URL: connectionString, PAPERCLIP_RUNNER_STATE_DIR: join(home, randomUUID()) },
      stdio: ["ignore", "pipe", "pipe"], detached: true,
    });
    for (const stream of [child.stdout, child.stderr]) stream.on("data", data => { log += data; });
    return child;
  }
  await configure(pg.connectionString);
  let server = start(pg.connectionString);
  async function stop() {
    if (server.exitCode !== null || server.signalCode) return;
    const exited = once(server, "exit");
    process.kill(-server.pid!, "SIGKILL");
    await exited;
  }
  async function ready() {
    await vi.waitFor(async () => {
      if (server.exitCode === null && !server.signalCode) expect((await fetch(`${base}/api/health`)).ok).toBe(true);
    }, { timeout: 90_000, interval: 250 });
    expect(server.exitCode).toBeNull();
    expect(server.signalCode).toBeNull();
  }
  const comment = async (body: string) => expect(await api("POST", `/issues/${issue}/comments`, { body })).toMatchObject({ body });
  const history = async () => {
    const cwd = join(plugin, "workspace");
    const files = (await readdir(cwd, { recursive: true })).filter(name =>
      name.endsWith("/fake-codex-state.json.turns") && !name.includes(".continuity-break-"));
    expect(files).toHaveLength(1);
    return (await readFile(join(cwd, files[0]!), "utf8")).trim().split("\n");
  };
  const calls = async () => (await readFile(join(home, "requests"), "utf8")).trim().split("\n")
    .filter(method => method === "thread/start" || method === "thread/resume");
  const readRuns = (sql: ReturnType<typeof createDb>["$client"]) => sql`
    select r.id, r.status, r.error_code, r.native_session_id, f.phase, f.controller_boot_id, f.controller_generation,
      f.lease_owner is null as free, r.runner_profile_json ? 'nativeProviderStateUnsaved' as abandoned,
      (select provider_lease_id from environment_leases where heartbeat_run_id = r.id limit 1) as box
    from heartbeat_runs r left join native_run_finalizations f on f.run_id = r.id where r.issue_id = ${issue} order by r.created_at`;
  // A terminal row can precede the agent's answer. An early comment can be folded into that same turn.
  const firstAnswer = async (sql: ReturnType<typeof createDb>["$client"]) => {
    await vi.waitFor(async () => {
      const [row] = await sql`select count(*)::int as answers from issue_comments c join issues i on i.id=c.issue_id
        where i.id=${issue} and i.execution_run_id is null and c.author_agent_id is not null`;
      expect(row?.answers).toBe(1);
    }, { timeout: 60_000, interval: 250 });
  };
  const saves = (sql: ReturnType<typeof createDb>["$client"]) => sql`select id,status,run_id,reference->'runtimeOwner' as owner, reference->>'encoding' as encoding
    from native_harness_backups where issue_id=${issue} order by created_at`;
  async function cleanup() {
    await stop();
    tls.close();
    front.closeAllConnections();
    front.close();
    await pg.cleanup();
    // The server seals installed skill directories read-only.
    execFileSync("chmod", ["-R", "u+rwX", home]);
    await rm(home, { recursive: true, force: true });
  }
  const db = createDb(pg.connectionString, { maxConnections: 3 });
  const sql = db.$client;
  try {
    await ready();
    await sql`create extension if not exists pg_stat_statements`;
    await api("PATCH", "/instance/settings/experimental", { enableNativeRunner: true });
    const { id: company } = await api("POST", "/companies", { name: "Backup test" });
    const installed = await api("POST", "/plugins/install", { packageName: plugin, isLocalPath: true });
    expect(installed.status).toBe("ready");
    const { id: secretId } = await api("POST", `/companies/${company}/secrets`, { name: "Synthetic", key: "SYNTHETIC", value: randomUUID() });
    const connectionId = randomUUID(), grantId = randomUUID(), agent = randomUUID(), box = randomUUID();
    const auth = { provider: "openai", method: "api_key" };
    const [app] = await sql`insert into tool_applications (company_id, name, type) values (${company}, 'Loopback', 'mcp_http') returning id`;
    await sql`insert into tool_connections (company_id, id, application_id, name, uid, connection_purpose, transport, auth_kind,
      credential_policy, status, enabled, health_status, config, created_by_user_id) values (${company}, ${connectionId}, ${app!.id},
      'Test', ${'ai-' + connectionId}, 'ai', 'runtime_auth', 'api_key', 'shared', 'active', true, 'ok', ${JSON.stringify({ ai: auth })}, 'local-board')`;
    await sql`insert into company_secret_bindings (company_id, secret_id, target_type, target_id, config_path)
      values (${company}, ${secretId}, 'tool_connection', ${connectionId}, 'ai.credential')`;
    await sql`insert into connection_grants (company_id, id, connection_id, kind, is_default, credential_secret_refs, created_by_user_id)
      values (${company}, ${grantId}, ${connectionId}, 'organization', true,
      ${JSON.stringify([{ secretId, configPath: "ai.credential", required: true, versionSelector: "latest" }])}, 'local-board')`;
    await sql`insert into tool_connection_installs (company_id, connection_id, target_type, target_id, created_by_user_id)
      values (${company}, ${connectionId}, 'company', ${company}, 'local-board')`;
    await sql`insert into environments (id, driver, name, config) values (${box}, 'sandbox', 'Test box',
      ${JSON.stringify({ provider: "fake-plugin", privateWorkspace: true, reuseLease: mode === "reuse", runnerLifecycleMode: "per_turn" })})`;
    await sql`insert into agents (company_id, id, name, adapter_type, role, status, lifecycle_state, default_environment_id, adapter_config, runtime_config)
      values (${company}, ${agent}, 'Writer', 'paperclip_runner', 'engineer', 'idle', 'ready', ${box},
      ${JSON.stringify({ provider: "codex", model: "test-model", lifecycleMode: "per_turn" })},
      ${JSON.stringify({ aiConnection: { ...auth, mode: "shared", connectionId, grantId }, heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true } })})`;
    await sql`insert into issues (company_id, id, title, identifier, issue_number, status, work_mode, assignee_agent_id, responsible_user_id, workspace_selection)
      values (${company}, ${issue}, 'Continue', 'BAC-1', 1, 'in_progress', 'standard', ${agent}, 'local-board',
      ${JSON.stringify({ version: 1, source: "explicit", selection: { kind: "task_directory" } })})`;
    await comment("First turn");
    await vi.waitFor(async () => expect((await readRuns(sql))[0]?.status).toBe("succeeded"), { timeout: 120_000, interval: 250 });
    await firstAnswer(sql);
    const [first] = await saves(sql);
    expect(first?.status).toBe("current");
    recording = true;
    await comment("Second turn");
    if (mode === "refused") {
      await vi.waitFor(async () => expect((await readRuns(sql))[1]).toMatchObject({ abandoned: true, status: "succeeded" }), { timeout: 150_000, interval: 250 });
      await vi.waitFor(async () => expect((await sql`select execution_run_id from issues where id=${issue}`)[0]?.execution_run_id)
        .toBeNull(), { timeout: 60_000, interval: 250 });
      expect(faults).toBeGreaterThan(0);
      recording = false;
      await stop();
    } else {
      await vi.waitFor(() => expect(server.signalCode).toBe("SIGKILL"), { timeout: 120_000, interval: 250 });
    }
    const before = await readRuns(sql);
    expect(before).toHaveLength(2);
    expect(before[1]!.native_session_id).toBe(before[0]!.native_session_id);
    expect(await calls()).toEqual(["thread/start", "thread/resume"]);
    expect(await history()).toEqual(["provider-turn-1", "provider-turn-2"]);
    expect(interrupted).not.toBe("");
    expect(s3.snapshot().objects.some(o => interrupted.endsWith(o.key))).toBe(true);
    const prior = await saves(sql);
    expect(prior[0]?.status).toBe("current");
    const pending = prior.find(b => interrupted.endsWith(b.id + ".pchn"))!;
    expect(pending).toMatchObject({ status: "pending", run_id: before[1]!.id });
    await sql.end();
    const admin = createDb(new URL("/postgres", pg.connectionString).href, { maxConnections: 1 }).$client;
    async function replay(problem: Fault) {
      const name = "cut_" + randomUUID().replaceAll("-", "");
      await admin.unsafe(`create database ${name} template paperclip`);
      const url = new URL("/" + name, pg.connectionString).href;
      const client = createDb(url, { maxConnections: 4 }).$client;
      try {
        faults = 0;
        fault = problem;
        reads.length = 0;
        await configure(url);
        server = start(url);
        await ready();
        await expect.poll(async () => (await readRuns(client))[1], { timeout: 180_000 }).toMatchObject({
          status: "succeeded", phase: "committed", free: true, controller_generation: before[1]!.controller_generation,
          controller_boot_id: before[1]!.controller_boot_id,
        });
        if (problem === "bad envelope") {
          await client`update native_harness_backups set reference = jsonb_set(reference, '{material}', '{}') where id=${pending.id}`;
        }
        const next = () => comment("Third turn");
        const previousCalls = (await calls()).length;
        // The template copies share this private postmaster's statement budget. Previous cases can
        // evict even the query under test. Start observation at this comment, not at server boot.
        if (problem === "session probe") await client`select pg_stat_statements_reset()`;
        if (problem === "key file") await interruptKeyRead(client, home, next);
        else await next();
        await expect.poll(async () => (await readRuns(client))[2]?.status ?? "", { timeout: 120_000 }).toMatch(/succeeded|failed|cancelled/);
        const last = (await readRuns(client))[2]!;
        const after = await saves(client);
        const ids = reads.map(path => path.split("/").at(-1)!.replace(/\.pchn$/, ""));
        const methods = (await calls()).slice(previousCalls);
        console.log(problem, mode, { encoding: pending.encoding, first: before[0]!.id, cut: pending.run_id, next: last.id, outcome: last.status, error: last.error_code, methods, faults, ids });
        expect(last).toMatchObject({ status: "succeeded", error_code: null });
        await expect.poll(async () => (await client`select 1 from issue_comments where issue_id=${issue}
          and author_agent_id=${agent} and created_at >= (select created_at from heartbeat_runs where id=${last.id}) and length(body)>0`).length, { timeout: 30_000 }).toBeGreaterThan(0);
        expect(await api("GET", `/heartbeat-runs/${last.id}`)).toMatchObject({ status: "succeeded" });
        const { content } = await api("GET", `/heartbeat-runs/${last.id}/log?limitBytes=500000`);
        const current = after.find(save => save.status === "current" && save.run_id === last.id)!;
        expect(current).toBeDefined();
        expect(after.find(save => save.id === pending.id)?.status).toBe("pending");
        expect(s3.snapshot().errors).toEqual([]);
        if (mode === "refused") {
          expect(pending.owner).toBeNull();
          expect(ids.some(id => prior.some(b => b.status === "pending" && b.id === id))).toBe(false);
          expect(methods).toEqual(["thread/start"]);
          return;
        }
        if (mode === "reuse") {
          expect(last.box).toBe(before[1]!.box);
          expect(ids).not.toContain(pending.id);
        } else {
          expect(last.box).not.toBe(before[1]!.box);
          const persistent = ["damaged", "access denied", "invalid object state"].includes(problem);
          const transient = ["one denial", "one damaged answer", "one oversized answer", "outage"].includes(problem);
          const fallback = persistent || problem === "missing" || problem === "bad envelope";
          const retried = persistent || transient;
          const expected = problem === "bad envelope" ? [] : retried ? [pending.id, pending.id] : [pending.id];
          expect(ids).toEqual([...expected, ...(fallback ? [first!.id] : []), current.id]);
          expect(faults).toBe(persistent ? 2 : transient || problem === "missing" ? 1 : 0);
          if (problem === "key file") {
            // Opening the FIFO alone doesn't prove which operation consumed it.
            const retries = log.split("\n").filter(line => line.includes("Retrying the master key read for an interrupted session save"));
            expect(retries).toHaveLength(1);
            expect(retries[0]).toContain(pending.id);
            expect(retries[0]).toContain(last.id);
          }
          if (fallback) {
            expect(methods).toEqual(["thread/start"]);
            expect(content).toContain("starting a new runner for this conversation");
            return;
          }
          expect(pending.owner).toEqual({ bootId: before[1]!.controller_boot_id, generation: before[1]!.controller_generation });
          expect(log).toContain("Restored a session save that a server stop had left unconfirmed");
        }
        if (problem === "session probe") {
          // Inspect what PostgreSQL actually ran (it normalizes constants, including OFFSET 0).
          const statements = await client`select query from pg_stat_statements
            where dbid = (select oid from pg_database where datname = current_database())
              and query like '%native_harness_backups%' and query like '%heartbeat_run_events%'
              and query like '%native_run_finalizations%' and calls > 0`;
          expect(statements.some(({ query }) =>
            /"updated_at" >= .*interval .*exists \(select \$\d+ from "heartbeat_run_events".*"run_id" = .*"id".*offset \$\d+\)/is.test(query))).toBe(true);
        }
        expect(last.native_session_id).toBe(before[1]!.native_session_id);
        expect(methods).toEqual(["thread/resume"]);
        expect(content).not.toContain("continuity break");
        expect(await history()).toEqual(["provider-turn-1", "provider-turn-2", "provider-turn-3"]);
      } finally {
        await stop();
        await client.end();
      }
    }
    return { replay, cleanup: async () => { await admin.end(); await cleanup(); } };
  } catch (error) {
    await sql.end();
    await cleanup();
    throw error;
  }
}

// Hold the backup lookup until the key file can return one empty read. Put the real file back before
// closing the pipe, so neither the next read nor a later turn sees a persistent fault.
async function interruptKeyRead(client: ReturnType<typeof createDb>["$client"], home: string, comment: () => Promise<void>) {
  const key = join(home, "master.key");
  let restored!: Promise<unknown>;
  await client.begin(async tx => {
    await tx`lock native_harness_backups in access exclusive mode`;
    await comment();
    await expect.poll(async () => (await client`select 1 from pg_locks where relation = 'native_harness_backups'::regclass
      and not granted and mode = 'AccessShareLock'`).length, { timeout: 60_000 }).toBeGreaterThan(0);
    await rename(key, key + ".saved");
    execFileSync("mkfifo", ["-m", "600", key]);
    const restore = spawn("timeout", ["60", "sh", "-c", 'exec 3>"$1"; mv "$1.saved" "$1"', "restore", key]);
    restored = once(restore, "exit");
  });
  expect(await restored).toEqual([0, null]);
}

for (const mode of ["cut", "reuse", "refused"] as const) {
  describe(`session backup: ${mode}`, { concurrent: false }, () => {
    let board: Awaited<ReturnType<typeof setup>>;
    beforeAll(async () => { board = await setup(mode); }, 300_000);
    afterAll(async () => { await board?.cleanup(); }, 60_000);
    const cases: readonly Fault[] = mode === "cut" ? faultsToTest : ["intact"];
    it.each(cases)("next comment after %s", problem => board.replay(problem), 360_000);
  });
}
