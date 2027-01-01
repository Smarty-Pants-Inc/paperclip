// Fork-only. Only processes, a migrated PostgreSQL and requests on loopback.
import { spawn } from "node:child_process";
import { createInterface } from "node:readline";
import { createServer, type AddressInfo } from "node:net";
import { createCipheriv, createDecipheriv, createHash, randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { gunzipSync } from "node:zlib";
import { eq, sql } from "drizzle-orm";
import { agents, companies, createDb, heartbeatRunEventCopies, heartbeatRunEvents, heartbeatRuns, startEmbeddedPostgresTestDatabase } from "@paperclipai/db";
import { startLoopbackObjectStore } from "./loopback-object-store.fork.js";

async function freePort() {
  const reservation = createServer();
  reservation.listen(0, "127.0.0.1");
  await once(reservation, "listening");
  const { port } = reservation.address() as AddressInfo;
  reservation.close();
  await once(reservation, "close");
  return port;
}

const serverRoot = fileURLToPath(new URL("../../..", import.meta.url));
const tsx = join(serverRoot, "node_modules/tsx/dist/loader.mjs");
const FOUR_DAYS_MS = 4 * 24 * 60 * 60_000;
export type EventRow = Omit<typeof heartbeatRunEvents.$inferInsert, "companyId" | "runId" | "agentId">;
export const reset = sql`update heartbeat_run_event_copies set state='waiting', reason=null where kind='event_copy'`;

export async function startRunEventCopyFixture(versioned = true, borrowedUrl?: string, fixtureKey = randomBytes(32)) {
  const objects = await startLoopbackObjectStore("run-event-copies", { versioned });
  const database = borrowedUrl ? { connectionString: borrowedUrl, async cleanup() {} }
    : await startEmbeddedPostgresTestDatabase("event-copies-");
  const db = createDb(database.connectionString);
  const home = await mkdtemp(join(tmpdir(), "event-copy-"));
  let master = Buffer.from(fixtureKey);
  const logBase = join(home, "logs");
  const running = new Set<() => Promise<unknown>>();

  const name = "event-copy-test";
  const START_MS = 180_000;
  type LogLine = Record<string, unknown> & { msg?: string };
  const homes: string[] = [];
  const servers = new Set<{ kill(): Promise<void> }>();
  const storage = { bucket: "run-event-copies", region: "us-east-1", endpoint: objects.endpoint, prefix: "main", forcePathStyle: true };
  const credentials = { AWS_ACCESS_KEY_ID: "fixture-access-key", AWS_SECRET_ACCESS_KEY: "fixture-secret-key", AWS_EC2_METADATA_DISABLED: "true" };

  /** A home directory with its configuration. */
  async function configured(connectionString: string, prefix: string, port: number) {
    const home = await mkdtemp(join(tmpdir(), `${name}-`));
    homes.push(home);
    await writeFile(join(home, "master.key"), master.toString("hex"), { mode: 0o600 });
    const configPath = join(home, "config.json");
    await writeFile(configPath, JSON.stringify({
      $meta: { version: 1, updatedAt: new Date().toISOString(), source: "onboard" },
      database: { mode: "postgres", connectionString, backup: { enabled: false, intervalMinutes: 60, dir: join(home, "backups") } },
      logging: { mode: "file", logDir: join(home, "logs") },
      server: { deploymentMode: "local_trusted", exposure: "private", bind: "loopback", host: "127.0.0.1", port, serveUi: false },
      storage: { provider: "s3", s3: { ...storage, prefix } },
      secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath: join(home, "master.key") } },
      telemetry: { enabled: false }, updates: { checkEnabled: false },
    }), { mode: 0o600 });
    return { home, configPath };
  }

  /** The real server, from its source. `lines` are its log lines. */
  async function startServer(env: Record<string, string | undefined> = {}, connectionString = database.connectionString, prefix = "main") {
    const port = await freePort();
    const { home, configPath } = await configured(connectionString, prefix, port);
    const child = spawn(process.execPath, ["--import", tsx, join(serverRoot, "src/index.ts")], {
      cwd: serverRoot, stdio: ["ignore", "pipe", "pipe"],
      env: {
        PATH: process.env.PATH, TMPDIR: process.env.TMPDIR, HOME: home, NODE_ENV: "production", ...credentials, E2E_TELEMETRY_DISABLED: "1", DO_NOT_TRACK: "1",
        RUN_LOG_BASE_PATH: logBase, PAPERCLIP_SECRETS_MASTER_KEY: master.toString("hex"),
        PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: configPath, PAPERCLIP_INSTANCE_ID: name, CODEX_HOME: join(home, "codex"),
        PAPERCLIP_RUNNER_STATE_DIR: join(home, "durable-sessions"), DATABASE_URL: connectionString,
        PAPERCLIP_PUBLIC_URL: `http://127.0.0.1:${port}`, PAPERCLIP_AGENT_JWT_SECRET: randomUUID(),
        PAPERCLIP_DECISION_SIGNING_SECRET: `${randomUUID()}${randomUUID()}`, PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: randomUUID(),
        BETTER_AUTH_SECRET: randomUUID(), PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false",
        PAPERCLIP_UI_DEV_MIDDLEWARE: "false", PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_LOG_LEVEL: "info", ...env,
      },
    });
    const lines: LogLine[] = [];
    const checks = new Set<() => void>();
    let ended = false;
    const exited = once(child, "exit").then(() => { ended = true; for (const check of [...checks]) check(); });
    for (const stream of [child.stdout, child.stderr]) createInterface({ input: stream }).on("line", text => {
      try { lines.push(JSON.parse(text) as LogLine); } catch { /* not a log line */ }
      for (const check of [...checks]) check();
    });
    /** Resolves when `met` is true of the log lines so far; it is asked again at each new line. */
    const until = (met: () => boolean, ms = START_MS) => new Promise<void>((resolve, reject) => {
      const settle = (error?: Error) => { clearTimeout(timer); checks.delete(check); if (error) reject(error); else resolve(); };
      const check = () => {
        if (met()) settle();
        else if (ended) settle(new Error("the server ended early"));
      };
      const timer = setTimeout(() => settle(new Error("the server did not start")), ms);
      checks.add(check);
      check();
    });
    const server = {
      pid: child.pid!, home,
      origin: `http://127.0.0.1:${port}`, lines, until,
      async api(method: string, path: string, body?: unknown) {
        const response = await fetch(`http://127.0.0.1:${port}/api${path}`, { method,
          headers: body === undefined ? {} : { "content-type": "application/json" }, body: body === undefined ? undefined : JSON.stringify(body) });
        return { status: response.status, body: await response.json().catch(() => null) as Record<string, unknown> | null };
      },
      async kill() { servers.delete(server); child.kill("SIGKILL"); await exited; },
      async stop() { servers.delete(server); child.kill("SIGTERM"); await exited; },
    };
    servers.add(server);
    await until(() => lines.some(({ msg }) => msg?.startsWith("Server startup recovery complete")));
    return server;
  }


  function command(script: string, args: string[], env: Record<string, string | undefined> = {}) {
    const child = spawn(process.execPath, ["--import", tsx, join(serverRoot, "scripts", script), ...args], {
      cwd: serverRoot, stdio: ["ignore", "pipe", "inherit"],
      env: { PATH: process.env.PATH, HOME: home, NODE_ENV: "production", DATABASE_URL: database.connectionString,
        PAPERCLIP_SECRETS_MASTER_KEY: master.toString("hex"),
        PAPERCLIP_HOME: home, PAPERCLIP_STORAGE_PROVIDER: "s3", PAPERCLIP_STORAGE_S3_BUCKET: "run-event-copies",
        PAPERCLIP_STORAGE_S3_PREFIX: "main", PAPERCLIP_STORAGE_S3_ENDPOINT: objects.endpoint,
        PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE: "true", AWS_EC2_METADATA_DISABLED: "true",
        AWS_ACCESS_KEY_ID: "fixture-access-key", AWS_SECRET_ACCESS_KEY: "fixture-secret-key",
        // Allow the same single-run tests to exercise the previous, opt-in command too.
        PAPERCLIP_RUN_EVENT_COPY_ENABLED: "true", PAPERCLIP_RUN_EVENT_COPY_RUNS_PER_MINUTE: "6000", ...env },
    });
    let output = "";
    child.stdout.setEncoding("utf8").on("data", chunk => { output += chunk; });
    const done = once(child, "close").then(([code, signal]) => {
      running.delete(kill);
      const last = output.trim().split("\n").at(-1);
      const summary = last ? JSON.parse(last) as Record<string, unknown> : null;
      return { code, signal, summary };
    });
    const kill = () => { child.kill("SIGKILL"); return done; };
    running.add(kill);
    async function reached(event: Promise<void>) {
      await Promise.race([event, done.then(({ code }) => { throw new Error(`command exited before gate: ${code}`); })]);
    }
    return { done, pid: child.pid!, kill, reached };
  }

  const putBack = (run: string) => command("restore-run-event-copies.ts", [run]).done;
  const start = (args: string[], env?: Record<string, string>) => command("run-event-copy.ts", ["copy", ...args], env);
  const copy = (...args: string[]) => start(args).done;
  // Backdate the real durable clock value, including the old command's lease when testing that version.
  const [layout] = await db.execute<{ old: boolean }>(sql`select exists(select from information_schema.columns
    where table_name='heartbeat_run_event_copies' and column_name='claimed_at') as old`);
  const age = (id: string, minutes = 11) => db.execute(sql`update heartbeat_run_event_copies set
    ${layout!.old ? sql`due_at=now(), claimed_at` : sql`started_at`}=clock_timestamp()-make_interval(mins=>${minutes}::int)
    where run_id=${id}`);

  async function company() {
    const companyId = randomUUID(), agentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Copies", issuePrefix: `C${companyId.slice(0, 7).toUpperCase()}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "idle", adapterType: "process", adapterConfig: {}, runtimeConfig: {} });
    return { companyId, agentId };
  }

  // A live checkpoint independent of all event copies. Completed turns
  // in the restart fixture need not retain their own live headers.
  async function seedHeader(key = master, at = new Date()) {
    const owner = await company(), runId = randomUUID(), issueId = randomUUID();
    await db.insert(heartbeatRuns).values({ ...owner, id: runId, nativeIssueId: issueId, status: "succeeded" });
    const iv = randomBytes(12);
    const cipher = createCipheriv("aes-256-gcm", key, iv);
    const data = JSON.stringify({ companyId: owner.companyId, issueId, runId, part: "header", contents: "{}" });
    const encrypted = Buffer.concat([cipher.update(data), cipher.final()]);
    const material = { scheme: "local_encrypted_v1", iv: iv.toString("base64"), tag: cipher.getAuthTag().toString("base64"),
      ciphertext: encrypted.toString("base64") };
    await db.execute(sql`insert into native_runner_checkpoints (company_id,issue_id,run_id,part,material,updated_at)
      values (${owner.companyId},${issueId},${runId},'header',${JSON.stringify(material)}::jsonb,${at.toISOString()})`);
  }
  await seedHeader();

  /** A run that ended four days ago, with these rows. */
  async function finishedRun(owner: { companyId: string; agentId: string }, rows: EventRow[], run: Partial<typeof heartbeatRuns.$inferInsert> = {}) {
    const runId = run.id ?? randomUUID();
    const finishedAt = new Date(Date.now() - FOUR_DAYS_MS);
    await db.insert(heartbeatRuns).values({ id: runId, ...owner, status: "succeeded", startedAt: finishedAt, finishedAt, createdAt: finishedAt,
      nextEventSeq: Math.max(0, ...rows.map(({ seq }) => seq)) + 1, ...run });
    for (let from = 0; from < rows.length; from += 200) {
      await db.insert(heartbeatRunEvents).values(rows.slice(from, from + 200).map(row => ({ ...row, ...owner, runId })));
    }
    return runId;
  }

  const note = async (runId: string) => (await db.select().from(heartbeatRunEventCopies).where(eq(heartbeatRunEventCopies.runId, runId)))[0];
  /** Every column of the run's rows as PostgreSQL prints it, read without the server's code. */
  async function rowTexts(runId: string): Promise<Array<Array<string | null>>> {
    const names = [...await db.execute<{ name: string }>(sql`select column_name::text as name from information_schema.columns
      where table_name = 'heartbeat_run_events' order by ordinal_position`)].map(({ name }) => sql`${sql.identifier(name)}::text as ${sql.identifier(name)}`);
    return db.transaction(async tx => {
      await tx.execute(sql`set local timezone = 'UTC'`);
      return [...await tx.execute(sql`select ${sql.join(names, sql`, `)} from heartbeat_run_events where run_id = ${runId} order by seq::bigint`)]
        .map(row => Object.values(row as Record<string, string | null>));
    });
  }
  // Independent decoder for the stored format. Keep both keys in the
  // fixture and never return them in comparison results or diagnostics.
  function unwrap(material: Record<string, unknown>) {
    const read = (key: string) => Buffer.from(String(material[key]), "base64");
    const decipher = createDecipheriv("aes-256-gcm", master, read("iv"));
    decipher.setAuthTag(read("tag"));
    return Buffer.concat([decipher.update(read("ciphertext")), decipher.final()]);
  }
  async function rotate(runId: string) {
    const next = randomBytes(32);
    await db.transaction(async tx => {
      for (const table of ["heartbeat_run_event_copies", "heartbeat_run_event_shortenings"]) {
        const [record] = await tx.execute<{ wrapped_key: Record<string, unknown> }>(
          sql`select wrapped_key from ${sql.identifier(table)} where run_id=${runId} for update`);
        const plain = unwrap(record!.wrapped_key);
        try {
          const iv = randomBytes(12);
          const cipher = createCipheriv("aes-256-gcm", next, iv);
          const ciphertext = Buffer.concat([cipher.update(plain), cipher.final()]);
          const material = { scheme: "local_encrypted_v1", iv: iv.toString("base64"),
            ciphertext: ciphertext.toString("base64"), tag: cipher.getAuthTag().toString("base64") };
          await tx.execute(sql`update ${sql.identifier(table)} set wrapped_key=${JSON.stringify(material)}::jsonb where run_id=${runId}`);
        } finally { plain.fill(0); }
      }
    });
    master.fill(0);
    master = next;
    await seedHeader();
  }

  async function file(runId: string) {
    const current = await note(runId);
    if (!current?.objectKey || !current.wrappedKey) throw new Error("missing publication");
    const kept = objects.versions(current.objectKey);
    if (kept.length !== 1) throw new Error("expected one version of the noted object");
    const bytes = kept[0]!.bytes;
    const aad = Buffer.from([current.companyId, runId, current.objectKey].join("/"));
    const plain = unwrap(current.wrappedKey);
    let content: string;
    try {
      if (!plain.subarray(0, 32).equals(createHash("sha256").update(aad).digest())) throw new Error("wrong address");
      const decipher = createDecipheriv("aes-256-gcm", plain.subarray(32), bytes.subarray(0, 12));
      decipher.setAAD(aad);
      decipher.setAuthTag(bytes.subarray(12, 28));
      content = gunzipSync(Buffer.concat([decipher.update(bytes.subarray(28)), decipher.final()])).toString("utf8");
    } finally { plain.fill(0); }
    const [head, ...lines] = content.slice(0, -1).split("\n").map(line => JSON.parse(line) as Record<string, unknown>);
    return { key: kept[0]!.key, version: kept[0]!.id, content, head: head!, last: lines.pop()!, rows: lines as Array<{ sha256: string; row: Array<string | null> }> };
  }

  // Model a previously shortened database, independently of the writer.
  async function omitSecond(runId: string) {
    const { head, rows } = await file(runId);
    const kept = rows.filter((_, i) => i !== 1);
    const hash = createHash("sha256");
    hash.update(JSON.stringify({ ...head, count: kept.length }) + "\n");
    for (const row of kept) hash.update(JSON.stringify(row) + "\n");
    const sum = hash.digest("hex");
    await db.transaction(async tx => {
      await tx.execute(sql`delete from heartbeat_run_events where run_id=${runId} and seq=2`);
      await tx.execute(sql`insert into heartbeat_run_event_shortenings
        (company_id,run_id,store_id,object_key,wrapped_key,content_sha256,kept_sha256,run_finished_at,next_event_seq)
        select company_id,run_id,store_id,object_key,wrapped_key,content_sha256,${sum},run_finished_at,next_event_seq
          from heartbeat_run_event_copies where run_id=${runId}`);
    });
  }

  async function archiveCheck(companyId: string, ...ids: string[]) {
    const path = join(home, randomUUID() + ".json");
    const checks = [];
    for (const runId of ids) {
      const { head, rows } = await file(runId);
      const archived = await rowTexts(runId);
      if (head.companyId !== companyId || JSON.stringify(rows.map(row => row.row)) !== JSON.stringify(archived)) {
        throw new Error("fixture archive differs");
      }
      const sum = createHash("sha256").update(JSON.stringify(head) + "\n");
      for (const row of archived) {
        const sha256 = createHash("sha256").update(JSON.stringify(row)).digest("hex");
        sum.update(JSON.stringify({ sha256, row }) + "\n");
      }
      checks.push({ companyId, runId, contentSha256: sum.digest("hex") });
    }
    await writeFile(path, JSON.stringify(checks));
    return path;
  }

  return { db, objects, startServer, command, seedHeader, logBase, omitSecond, archiveCheck, rotate, databaseUrl: database.connectionString, start, copy, age, putBack, company, finishedRun, note, rowTexts, file,
    async close() {
      master.fill(0);
      for (const server of servers) await server.kill();
      for (const dir of homes) await rm(dir, { recursive: true, force: true });
      for (const stop of running) await stop();
      await db.$client.end({ timeout: 0 });
      await database.cleanup();
      await objects.close();
      await rm(home, { recursive: true, force: true });
    },
  };
}
export type RunEventCopyFixture = Awaited<ReturnType<typeof startRunEventCopyFixture>>;
export const plainRows = (count: number): EventRow[] => Array.from({ length: count }, (_, index) => ({
  seq: index + 1, eventType: "item.delta", stream: "system", level: "info", payload: { prpEvent: { text: `part ${index + 1}` } } }));
