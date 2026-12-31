// Fork-only: a deletion of what agents read through a connection clears nothing when one of its runs has a log that no server deletes.
// The real server runs as its own process, with the deletion switched on, and is asked over its HTTP API. Its own worker does the work.
import { spawn } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";
import { agents, companies, createDb, heartbeatRunEvents, heartbeatRuns, startEmbeddedPostgresTestDatabase, toolApplications,
  toolConnectionContentDeletions, toolConnections, toolInvocations } from "@paperclipai/db";

const serverRoot = fileURLToPath(new URL("../..", import.meta.url)), READ = "Notes read from the shared drive";
const companyId = randomUUID(), agentId = randomUUID();
let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: ReturnType<typeof createDb>;
let home: string, origin: string, stop: () => Promise<void>;

async function startServer() {
  const reservation = createServer();
  await new Promise<void>(resolve => reservation.listen(0, "127.0.0.1", resolve));
  const { port } = reservation.address() as AddressInfo;
  await new Promise<void>(resolve => reservation.close(() => resolve()));
  const config = path.join(home, "config.json");
  await writeFile(path.join(home, "master.key"), randomBytes(32).toString("hex"), { mode: 0o600 });
  await writeFile(config, JSON.stringify({
    $meta: { version: 1, updatedAt: new Date().toISOString(), source: "onboard" },
    database: { mode: "postgres", connectionString: database.connectionString, backup: { enabled: false, intervalMinutes: 60, dir: path.join(home, "backups") } },
    logging: { mode: "file", logDir: path.join(home, "logs") },
    server: { deploymentMode: "local_trusted", exposure: "private", bind: "loopback", host: "127.0.0.1", port, serveUi: false },
    storage: { provider: "local_disk", localDisk: { baseDir: path.join(home, "storage") } },
    secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath: path.join(home, "master.key") } },
    telemetry: { enabled: false }, updates: { checkEnabled: false },
  }), { mode: 0o600 });
  const child = spawn(process.execPath, ["--import", path.join(serverRoot, "node_modules/tsx/dist/loader.mjs"), path.join(serverRoot, "src/index.ts")], {
    cwd: serverRoot, stdio: ["ignore", "pipe", "inherit"],
    env: { PATH: process.env.PATH, TMPDIR: process.env.TMPDIR, HOME: home, NODE_ENV: "production", PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: config,
      PAPERCLIP_INSTANCE_ID: "content-deletion-kept-run-log", PAPERCLIP_RUNNER_STATE_DIR: path.join(home, "durable-sessions"), CODEX_HOME: path.join(home, "codex"),
      DATABASE_URL: database.connectionString, PAPERCLIP_PUBLIC_URL: `http://127.0.0.1:${port}`, PAPERCLIP_AGENT_JWT_SECRET: randomUUID(),
      PAPERCLIP_DECISION_SIGNING_SECRET: `${randomUUID()}${randomUUID()}`, PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: randomUUID(), BETTER_AUTH_SECRET: randomUUID(),
      PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false",
      PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_LOG_LEVEL: "info", PAPERCLIP_CONNECTION_CONTENT_DELETION: "on" },
  });
  const exited = once(child, "exit");
  await new Promise<void>((resolve, reject) => {
    createInterface({ input: child.stdout }).on("line", line => { if (line.includes("Server startup recovery complete")) resolve(); });
    void exited.then(() => reject(new Error("the server ended while it started")));
  });
  origin = `http://127.0.0.1:${port}`;
  return async () => { child.kill("SIGTERM"); await exited; };
}

beforeAll(async () => {
  home = await mkdtemp(path.join(tmpdir(), "content-deletion-kept-run-log-"));
  database = await startEmbeddedPostgresTestDatabase("content-deletion-kept-run-log-");
  db = createDb(database.connectionString);
  await db.insert(companies).values({ id: companyId, name: "Deletion", issuePrefix: "DEL" });
  await db.insert(agents).values({ id: agentId, companyId, name: "Reader", role: "engineer", status: "idle", adapterType: "process", adapterConfig: {}, runtimeConfig: {} });
  // PostgreSQL delivers NOTIFY after commit. Watch the actual worker update, not a timer.
  await db.$client.unsafe(`
    create function deletion_result() returns trigger language plpgsql as $$
    begin
      perform pg_notify('deletion_result', new.connection_id::text);
      return new;
    end $$;
    create trigger deletion_result after update on tool_connection_content_deletions
      for each row when (new.status <> 'pending' or new.last_error is not null)
      execute function deletion_result();
  `);
  stop = await startServer();
}, 300_000);
afterAll(async () => {
  await stop?.();
  await db?.$client.end({ timeout: 0 });
  await database?.cleanup();
  if (home) await rm(home, { recursive: true, force: true });
}, 60_000);

async function connection() {
  const id = randomUUID(), applicationId = randomUUID();
  await db.insert(toolApplications).values({ id: applicationId, companyId, name: `Drive ${applicationId}`, type: "mcp_http" });
  await db.insert(toolConnections).values({ id, companyId, applicationId, name: "Drive", uid: randomUUID(), transport: "mcp_remote", status: "active", config: {} });
  return id;
}
/** A finished run that read through the connection. */
async function finishedRun(connectionId: string, logStore: string) {
  const id = randomUUID();
  await db.insert(heartbeatRuns).values({ id, companyId, agentId, status: "succeeded", finishedAt: new Date(Date.now() - 60_000), logStore,
    logRef: logStore === "local_file" ? `${companyId}/${agentId}/${id}.ndjson` : `${companyId}/${agentId}/${id}`, logBytes: 64, stdoutExcerpt: READ, resultJson: { summary: READ } });
  await db.insert(toolInvocations).values({ companyId, connectionId, runId: id, toolName: "read_doc", status: "succeeded",
    resultSummary: { summary: READ, sizeBytes: 32, sha256: "read-hash", redactedFields: [] }, createdAt: new Date(Date.now() - 90_000) });
  await db.insert(heartbeatRunEvents).values({ companyId, runId: id, agentId, seq: 1, eventType: "tool.execution.completed", message: READ, payload: { output: READ } });
  return { id, stored: async () => ({
    run: await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id)),
    calls: await db.select().from(toolInvocations).where(eq(toolInvocations.runId, id)),
    events: await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, id)),
  }) };
}
/** Asks for the deletion as a person does, and waits until the server's worker has ended it or written down why not. */
async function deletion(connectionId: string) {
  const url = `${origin}/api/tool-connections/${connectionId}/stored-content/deletion`;
  const deadline = AbortSignal.timeout(90_000);
  const done = Promise.withResolvers<void>();
  const listener = await db.$client.listen("deletion_result", id => { if (id === connectionId) done.resolve(); });
  try {
    expect((await fetch(url, { method: "POST", headers: { origin }, signal: deadline })).status).toBe(202);
    deadline.throwIfAborted();
    deadline.addEventListener("abort", () => done.reject(deadline.reason), { once: true });
    await done.promise;
    const [found] = await db.select({ status: toolConnectionContentDeletions.status, lastError: toolConnectionContentDeletions.lastError })
      .from(toolConnectionContentDeletions).where(eq(toolConnectionContentDeletions.connectionId, connectionId));
    return found!;
  } finally {
    await listener.unlisten();
  }
}

it("clears the runs of a connection whose logs can go", async () => {
  const drive = await connection(), run = await finishedRun(drive, "local_file");
  expect(await deletion(drive)).toEqual({ status: "completed", lastError: null });
  expect(JSON.stringify(await run.stored())).not.toContain(READ);
}, 120_000);

it.each(["s3_logs_v2:main", "s3_logs_v2:not-in-this-table", "s3_logs_v2"])("clears nothing, and names the run, when one of the runs has a log in numbered pieces (%s)", async word => {
  const drive = await connection(), plain = await finishedRun(drive, "local_file"), kept = await finishedRun(drive, word);
  const before = [await plain.stored(), await kept.stored()];
  const { status, lastError } = await deletion(drive);
  expect([await plain.stored(), await kept.stored()]).toEqual(before);
  expect(status).toBe("pending");
  expect(lastError).toContain("run_log_kept_for_good");
  expect(lastError).toContain(kept.id);
}, 120_000);

it("waits for a log that is just being named in a run's row, and then keeps the run", async () => {
  const drive = await connection(), run = await finishedRun(drive, "local_file");
  const named = Promise.withResolvers<void>(), go = Promise.withResolvers<void>();
  const naming = db.transaction(async tx => {
    await tx.update(heartbeatRuns).set({ logStore: "s3_logs_v2:main", logRef: `${companyId}/${agentId}/${run.id}` }).where(eq(heartbeatRuns.id, run.id));
    named.resolve();
    await go.promise;
  });
  await named.promise;
  const asked = deletion(drive);
  await expect.poll(async () => ((await db.execute(sql`select count(*)::int as n from pg_stat_activity
    where wait_event_type = 'Lock' and query ilike '%"heartbeat_runs"%for update%'`)) as unknown as { n: number }[])[0]!.n, { timeout: 60_000 }).toBeGreaterThan(0);
  go.resolve();
  await naming;
  expect(await asked).toMatchObject({ status: "pending", lastError: expect.stringContaining(run.id) });
  const { run: [row], events } = await run.stored();
  expect(row).toMatchObject({ logStore: "s3_logs_v2:main", stdoutExcerpt: READ, resultJson: { summary: READ } });
  expect(events).toMatchObject([{ message: READ, payload: { output: READ } }]);
}, 120_000);
