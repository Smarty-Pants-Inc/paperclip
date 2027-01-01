import { spawn, type ChildProcess } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { watch } from "node:fs";
import { copyFile, mkdir, mkdtemp, readdir, readFile, rm, stat, symlink, writeFile } from "node:fs/promises";
import { gunzipSync } from "node:zlib";
import { createConnection, createServer as createNetServer, type AddressInfo, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { eq, sql, type SQL } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, assets, chatEndpoints, companies, companyMemberships, createDb, issueAttachments, issues, runDatabaseBackup, runDatabaseRestore,
  runnerApiResponseReservations, storedObjectDeletions, toolApplications, toolConnections,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// What stays in storage while connection content deletion is off, and the limit on it. The real server runs as its
// own process with the switch left at its default (off) and a kept-storage limit of LIMIT bytes, and is driven only
// through its HTTP API. Stored objects are real files under the server's local-disk storage root. Saved responses
// and the task attachments that hold them are written to the database as a run's capture would leave them.
// Each case measures from the count it starts with, so each passes alone or in any order. A case that needs the
// count near the limit adds a kept row of its own for a company already deleted, and removes that fixture row after.
const support = await getEmbeddedPostgresTestSupport();
const serverRoot = fileURLToPath(new URL("../..", import.meta.url));
const LIMIT = 1000;
const DEADLINE_MS = 60_000;

async function startServerProcess(databaseUrl: string, home: string, env: Record<string, string>) {
  const reservation = createNetServer();
  await new Promise<void>((resolve) => reservation.listen(0, "127.0.0.1", resolve));
  const port = (reservation.address() as AddressInfo).port;
  await new Promise<void>((resolve) => reservation.close(() => resolve()));
  const configPath = join(home, "config.json");
  await writeFile(configPath, JSON.stringify({
    $meta: { version: 1, updatedAt: new Date().toISOString(), source: "onboard" },
    database: { mode: "postgres", connectionString: databaseUrl, backup: { enabled: false, intervalMinutes: 60, dir: join(home, "backups") } },
    logging: { mode: "file", logDir: join(home, "logs") },
    server: { deploymentMode: "local_trusted", exposure: "private", bind: "loopback", host: "127.0.0.1", port, serveUi: false },
    storage: { provider: "local_disk", localDisk: { baseDir: join(home, "storage") } },
    secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath: join(home, "master.key") } },
    telemetry: { enabled: false }, updates: { checkEnabled: false },
  }), { mode: 0o600 });
  const child: ChildProcess = spawn(process.execPath, ["--import", join(serverRoot, "node_modules/tsx/dist/loader.mjs"), join(serverRoot, "src/index.ts")], {
    cwd: serverRoot,
    stdio: ["ignore", "pipe", "pipe"],
    env: {
      PATH: process.env.PATH, TMPDIR: process.env.TMPDIR, HOME: home, NODE_ENV: "production",
      PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: configPath, PAPERCLIP_INSTANCE_ID: "kept-storage-limit",
      PAPERCLIP_RUNNER_STATE_DIR: join(home, "durable-sessions"), CODEX_HOME: join(home, "codex"),
      DATABASE_URL: databaseUrl, PAPERCLIP_PUBLIC_URL: `http://127.0.0.1:${port}`,
      PAPERCLIP_AGENT_JWT_SECRET: randomUUID(), PAPERCLIP_DECISION_SIGNING_SECRET: `${randomUUID()}${randomUUID()}`,
      PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: randomUUID(), BETTER_AUTH_SECRET: randomUUID(),
      PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false",
      PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_LOG_LEVEL: "info",
      ...env,
    },
  });
  const output: string[] = [];
  // How the server's own count at startup ended, from its log: "corrected", "failed: " and the logged error, or "none"
  // when its startup timeline names no such step (a build that counts inside the first removal instead).
  let countEnded: (outcome: string) => void = () => undefined;
  const count = new Promise<string>((resolve) => { countEnded = resolve; });
  let exited: { code: number | null; signal: NodeJS.Signals | null } | null = null;
  const exit = new Promise<void>((resolve) => child.once("exit", (code, signal) => { exited = { code, signal }; resolve(); }));
  // Resolves on the server's own startup line; fails if it exits first or the deadline passes.
  await new Promise<void>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`Server did not start by the deadline:\n${output.slice(-60).join("\n")}`)), 180_000);
    void exit.then(() => { clearTimeout(timer); reject(new Error(`Server exited (${JSON.stringify(exited)}):\n${output.slice(-60).join("\n")}`)); });
    for (const stream of [child.stdout!, child.stderr!]) {
      createInterface({ input: stream }).on("line", (text) => {
        let msg = text;
        try {
          const entry = JSON.parse(text) as { msg?: unknown; startupStep?: unknown; err?: { message?: unknown };
            backgroundStepsMs: Record<string, number>; backgroundStepsOutstanding: string[] };
          msg = String(entry.msg ?? "");
          if (msg.endsWith("corrected the instance totals")) countEnded("corrected");
          else if (entry.startupStep === "kept_storage" && entry.err) countEnded(`failed: ${String(entry.err.message)}`);
          else if (msg === "startup timeline at readiness" && !("kept_storage" in entry.backgroundStepsMs)
            && !entry.backgroundStepsOutstanding.includes("kept_storage")) countEnded("none");
        } catch { /* a plain line */ }
        output.push(msg.slice(0, 300));
        if (output.length > 400) output.shift();
        if (msg.startsWith("Server startup recovery complete")) { clearTimeout(timer); resolve(); }
      });
    }
  });
  const origin = `http://127.0.0.1:${port}`;
  return {
    async api(method: string, path: string, body?: unknown, headers: Record<string, string> = {}) {
      const response = await fetch(`${origin}/api${path}`, {
        method,
        headers: body === undefined ? headers : { ...headers, "content-type": "application/json" },
        body: body === undefined ? undefined : JSON.stringify(body),
        redirect: "manual",
      });
      const text = await response.text();
      let json: unknown = null;
      try { json = JSON.parse(text); } catch { json = text; }
      return { status: response.status, body: json as Record<string, any> };
    },
    /** How this server's count at startup ended, once it has. Only for a start that finds the row wrong: a count that changes nothing logs nothing. */
    async startupCount() {
      let timer: ReturnType<typeof setTimeout> | undefined;
      const late = new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error(`The startup count did not end by the deadline:\n${output.slice(-60).join("\n")}`)), DEADLINE_MS);
      });
      try { return await Promise.race([count, late]); } finally { clearTimeout(timer); }
    },
    async stop() {
      if (exited) return;
      child.kill("SIGTERM");
      // A server still waiting on work (a backup that never returns, on an older head) is killed after the deadline.
      const killer = setTimeout(() => child.kill("SIGKILL"), DEADLINE_MS);
      await exit;
      clearTimeout(killer);
    },
  };
}

describe("what is kept while connection content deletion is off, and its limit, on the running server", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string;
  let server: Awaited<ReturnType<typeof startServerProcess>>;

  beforeAll(async () => {
    // No skip: without embedded PostgreSQL the suite fails, saying why.
    if (!support.supported) throw new Error(`Embedded PostgreSQL is required: ${support.reason ?? "unsupported"}`);
    home = await mkdtemp(join(tmpdir(), "kept-storage-limit-"));
    await writeFile(join(home, "master.key"), randomBytes(32).toString("hex"), { mode: 0o600 });
    database = await startEmbeddedPostgresTestDatabase("paperclip-kept-storage-limit-");
    db = createDb(database.connectionString);
    server = await startServerProcess(database.connectionString, home, { PAPERCLIP_KEPT_STORAGE_LIMIT_BYTES: String(LIMIT) });
  }, 240_000);
  afterAll(async () => {
    await server?.stop();
    await database?.cleanup();
    if (home) await rm(home, { recursive: true, force: true });
  }, 60_000);

  const storageRoot = () => join(home, "storage");
  /** A stored object of `bytes` bytes under the server's storage root. */
  const put = async (objectKey: string, bytes: number) => {
    await mkdir(dirname(join(storageRoot(), objectKey)), { recursive: true });
    await writeFile(join(storageRoot(), objectKey), "x".repeat(bytes));
    return objectKey;
  };
  const exists = (objectKey: string) => stat(join(storageRoot(), objectKey)).then(() => true, () => false);
  /** Resolves when the object's file is gone: on the file system's own event for its directory, with one deadline. */
  async function gone(objectKey: string, what: string) {
    const watcher = watch(dirname(join(storageRoot(), objectKey)));
    try {
      await new Promise<void>((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error(`Not reached by the deadline: ${what}`)), DEADLINE_MS);
        const check = async () => { if (!(await exists(objectKey))) { clearTimeout(timer); resolve(); } };
        watcher.on("change", () => void check());
        watcher.on("error", () => void check());
        void check();
      });
    } finally {
      watcher.close();
    }
  }
  const queued = (companyId: string) => db.select().from(storedObjectDeletions).where(eq(storedObjectDeletions.companyId, companyId));
  const keptQueued = async (companyId: string) => (await queued(companyId)).filter((row) => row.kind !== "file")
    .map((row) => ({ kind: row.kind, objectKey: row.objectKey, byteSize: row.byteSize }));
  const report = async () => {
    const read = await server.api("GET", "/instance/kept-storage");
    expect(read.status, JSON.stringify(read.body)).toBe(200);
    // What the limit is checked against is the sum of usage rows, kept by database triggers from each company's own
    // writes. At every read it must equal the sums of the queue's kept rows and of the companies' reservations, read in
    // the same snapshot: through claims, refused claims rolled back, stopped teardowns released and teardowns finished.
    expect(read.body.limitUsedBytes, "usage against the sums it stands for")
      .toBe(Number(read.body.keptBytes) + Number(read.body.reservedByCompanyDeletions?.bytes));
    return read.body;
  };
  /** The count before a case acts. Read without checking it, so that the case's own checks on files come first. */
  const countBefore = async () => {
    const read = await server.api("GET", "/instance/kept-storage");
    return { keptRows: Number(read.body?.keptRows ?? Number.NaN), keptBytes: Number(read.body?.keptBytes ?? Number.NaN) };
  };
  /**
   * Adds a kept row of its own (a saved response of a company already deleted) so that `bytes` count against the limit
   * (or, with "queued", are queued); returns its removal.
   */
  async function keepUpTo(bytes: number, measure: "used" | "queued" = "used") {
    const used = (body: Record<string, any>) => Number(measure === "queued" ? body.keptBytes : body.limitUsedBytes ?? body.keptBytes);
    const fill = bytes - used(await report());
    expect(fill, "the count already passes the level this case needs").toBeGreaterThanOrEqual(0);
    const [row] = await db.insert(storedObjectDeletions).values({
      companyId: randomUUID(), kind: "saved_response", objectKey: `fixture/runner-api/${randomUUID()}.json`, byteSize: fill,
    }).returning();
    expect(used(await report())).toBe(bytes);
    return () => db.delete(storedObjectDeletions).where(eq(storedObjectDeletions.id, row!.id));
  }

  /** A company the local board owns, with one agent and no run history. */
  async function company() {
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Kept storage", issuePrefix: `KS${companyId.slice(0, 6).toUpperCase()}` });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: "local-board", status: "active", membershipRole: "owner" });
    const [agent] = await db.insert(agents).values({
      companyId, name: "Worker", role: "engineer", status: "idle", adapterType: "process", adapterConfig: {}, runtimeConfig: {},
    }).returning();
    return { companyId, agent: agent! };
  }
  /** A runner API response a run's capture saved for the company: its object, asset record and capture reservation. */
  async function savedResponse(companyId: string, bytes: number) {
    const objectKey = await put(`${companyId}/runner-api-responses/${randomUUID()}.json`, bytes);
    const [asset] = await db.insert(assets).values({
      companyId, provider: "local_disk", objectKey, contentType: "application/json", byteSize: bytes, sha256: randomUUID(),
    }).returning();
    await db.insert(runnerApiResponseReservations).values({ companyId, runId: null, assetId: asset!.id, reservedBytes: bytes });
    return { objectKey, assetId: asset!.id };
  }
  /** A task, made through the API. */
  async function task(companyId: string) {
    const created = await server.api("POST", `/companies/${companyId}/issues`, { title: `Kept storage task ${randomUUID().slice(0, 8)}` });
    expect(created.status, JSON.stringify(created.body)).toBe(201);
    return created.body.id as string;
  }
  /** An attachment of the task: a saved response (in the runner-api namespace) or an uploaded file. */
  async function attachment(companyId: string, issueId: string, kind: "saved_response" | "file", bytes: number) {
    const objectKey = await put(kind === "saved_response"
      ? `${companyId}/runner-api/${randomUUID()}.json` : `${companyId}/issues/${issueId}/${randomUUID()}.txt`, bytes);
    const [asset] = await db.insert(assets).values({
      companyId, provider: "local_disk", objectKey, contentType: kind === "saved_response" ? "application/json" : "text/plain",
      byteSize: bytes, sha256: randomUUID(),
    }).returning();
    const [link] = await db.insert(issueAttachments).values({ companyId, issueId, assetId: asset!.id }).returning();
    return { objectKey, attachmentId: link!.id };
  }

  it("reports the switch, the limit and an older queued object whose size was not recorded", async () => {
    const before = await report();
    // Queued before sizes were recorded, by the earlier writer whose kind ("asset") cannot tell a file from a saved
    // response, for a company already deleted: kept, counted, without a size.
    const goneCompanyId = randomUUID();
    const legacy = await put(`${goneCompanyId}/runner-api-responses/earlier.json`, 7);
    await db.insert(storedObjectDeletions).values({ companyId: goneCompanyId, kind: "asset", objectKey: legacy });

    const after = await report();
    expect(after).toMatchObject({ ready: true, connectionContentDeletion: "off", limitBytes: LIMIT, limitFrom: "setting" });
    expect(after.keptRows - before.keptRows).toBe(1);
    expect(after.keptBytes).toBe(before.keptBytes);
    expect(after.keptRowsWithoutSize - before.keptRowsWithoutSize).toBe(1);
    const assetRows = (body: Record<string, any>) => (body.kinds as Array<{ kind: string; rows: number; rowsWithoutSize: number; bytes: number }>)
      .find((kind) => kind.kind === "asset") ?? { rows: 0, rowsWithoutSize: 0, bytes: 0 };
    expect(assetRows(after).rows - assetRows(before).rows).toBe(1);
    expect(assetRows(after).rowsWithoutSize - assetRows(before).rowsWithoutSize).toBe(1);
    expect(assetRows(after).bytes).toBe(assetRows(before).bytes);
    expect(JSON.stringify(after)).not.toContain(legacy);
    expect(await exists(legacy)).toBe(true);
  });

  it("is read by an instance admin only: an agent's key is refused", async () => {
    const { agent } = await company();
    const key = await server.api("POST", `/agents/${agent.id}/keys`, { name: "kept storage" });
    // The created key's body holds the key itself: the message names the status only, never the body.
    expect(key.status, `creating an agent key answered ${key.status}`).toBe(201);
    const read = await server.api("GET", "/instance/kept-storage", undefined, { authorization: `Bearer ${key.body.token}` });
    expect(read.status, JSON.stringify(read.body)).toBe(403);
  });

  it("keeps a deleted company's saved response, counts its bytes, and still deletes its uploaded file", async () => {
    const before = await countBefore();
    const { companyId } = await company();
    const uploaded = await put(`${companyId}/uploads/notes.txt`, 9);
    await db.insert(assets).values({ companyId, provider: "local_disk", objectKey: uploaded, contentType: "text/plain", byteSize: 9, sha256: "uploaded" });
    const saved = await savedResponse(companyId, 40);

    const removed = await server.api("DELETE", `/companies/${companyId}`);
    expect(removed.status, JSON.stringify(removed.body)).toBe(200);
    // The server's own worker deletes the uploaded file.
    await gone(uploaded, "the uploaded file deleted by the stored-object worker");
    expect(await exists(saved.objectKey)).toBe(true);
    expect(await keptQueued(companyId)).toEqual([{ kind: "saved_response", objectKey: saved.objectKey, byteSize: 40 }]);
    const after = await report();
    expect(after.keptRows - before.keptRows).toBe(1);
    expect(after.keptBytes - before.keptBytes).toBe(40);
  }, 120_000);

  it("removes a task, keeps the saved response among its attachments stored and counted, and deletes its file", async () => {
    const before = await countBefore();
    const { companyId } = await company();
    const issueId = await task(companyId);
    const response = await attachment(companyId, issueId, "saved_response", 30);
    const file = await attachment(companyId, issueId, "file", 5);

    const removed = await server.api("DELETE", `/issues/${issueId}`);
    expect(removed.status, JSON.stringify(removed.body)).toBe(200);
    // The route deletes the file before it answers; the saved response stays.
    expect(await exists(file.objectKey)).toBe(false);
    expect(await exists(response.objectKey)).toBe(true);
    expect(await keptQueued(companyId)).toEqual([{ kind: "saved_response", objectKey: response.objectKey, byteSize: 30 }]);
    expect((await report()).keptBytes - before.keptBytes).toBe(30);
  }, 120_000);

  const withdrawals = (companyId: string, issueId: string) => db.execute(sql`
    select 1 as withdrawn from task_content_withdrawals where company_id = ${companyId} and issue_id = ${issueId}`);

  it("does not record a withdrawal when the limit refuses an attachment removal", async () => {
    const { companyId } = await company();
    const issueId = await task(companyId);
    const response = await attachment(companyId, issueId, "saved_response", LIMIT + 1);
    expect(await withdrawals(companyId, issueId)).toHaveLength(0);

    const taskRefused = await server.api("DELETE", `/issues/${issueId}`);
    expect(taskRefused.status, JSON.stringify(taskRefused.body)).toBe(409);
    expect(taskRefused.body).toMatchObject({ code: "kept_storage_limit_reached" });
    expect(await withdrawals(companyId, issueId)).toHaveLength(0);

    const refused = await server.api("DELETE", `/attachments/${response.attachmentId}`);
    expect(refused.status, JSON.stringify(refused.body)).toBe(409);
    expect(refused.body).toMatchObject({ code: "kept_storage_limit_reached" });
    expect(await db.select().from(issueAttachments).where(eq(issueAttachments.id, response.attachmentId))).toHaveLength(1);
    expect(await exists(response.objectKey)).toBe(true);
    expect(await withdrawals(companyId, issueId)).toHaveLength(0);
  });

  it("removes a saved response attachment, records the withdrawal, and keeps it stored and counted", async () => {
    const before = await countBefore();
    const { companyId } = await company();
    const issueId = await task(companyId);
    const response = await attachment(companyId, issueId, "saved_response", 20);

    expect(await withdrawals(companyId, issueId)).toHaveLength(0);
    const removed = await server.api("DELETE", `/attachments/${response.attachmentId}`);
    expect(removed.status, JSON.stringify(removed.body)).toBe(200);
    expect(await withdrawals(companyId, issueId)).toHaveLength(1);
    expect(await exists(response.objectKey)).toBe(true);
    expect(await keptQueued(companyId)).toEqual([{ kind: "saved_response", objectKey: response.objectKey, byteSize: 20 }]);
    expect((await report()).keptBytes - before.keptBytes).toBe(20);
  }, 120_000);

  it("repairs separate charges for a deleted company's queue and a live company's largest reservation", async () => {
    const before = await report();
    const gone = randomUUID();
    const { companyId } = await company();
    const key = `${gone}/runner-api/${randomUUID()}.json`;
    const charges = async () => Array.from(await db.execute(sql`
      select u.kept_bytes::int as kept, u.reserved_bytes::int as reserved
      from kept_storage_usage u where u.company_id in (${gone}, ${companyId}) order by kept desc`));
    try {
      await db.insert(storedObjectDeletions).values({ companyId: gone, kind: "saved_response", objectKey: key, byteSize: 37 });
      await db.update(companies).set({ deletionReservations: { first: 11, second: 23 } }).where(eq(companies.id, companyId));
      // The report must still work when no company's reservation records can be read.
      await db.transaction(async (tx) => {
        await tx.execute(sql`lock table companies in access exclusive mode`);
        let answer: Awaited<ReturnType<typeof server.api>> | undefined;
        const request = server.api("GET", "/instance/kept-storage").then((read) => { answer = read; });
        const deadline = Date.now() + DEADLINE_MS;
        while (!answer) {
          const blocked = await db.execute(sql`select query from pg_stat_activity
            where datname = current_database() and wait_event_type = 'Lock'
              and query ilike '%deletion_reservations%' and query ilike '%sum(%'`);
          expect(Array.from(blocked), "report summing companies' reservations").toEqual([]);
          if (Date.now() > deadline) throw new Error("The report did not answer");
        }
        await request;
        expect(answer.status).toBe(200);
        expect(answer.body.limitUsedBytes).toBe(before.limitUsedBytes + 60);
      });
      const expected = [{ kept: 37, reserved: null }, { kept: 0, reserved: 23 }];
      expect(await charges()).toEqual(expected);

      // Lose just the orphan's charge. An already-running server must not admit against a partial sum,
      // even when another writer adds to that same company before the next repair.
      await db.execute(sql`delete from kept_storage_usage where company_id = ${gone}`);
      await db.execute(sql`update stored_object_deletions set byte_size = 38 where company_id = ${gone}`);
      const issueId = await task(companyId);
      const saved = await attachment(companyId, issueId, "saved_response", 5);
      const path = `/attachments/${saved.attachmentId}`;
      // The report answers that it is not ready, with no figure of the partial sum.
      expect(await server.api("GET", "/instance/kept-storage")).toEqual({ status: 200, body: { ready: false } });
      expect(await server.api("DELETE", path)).toMatchObject({ status: 503, body: { code: "kept_storage_not_ready" } });
      expect(await exists(saved.objectKey)).toBe(true);
      await whileCountWaits("lock table kept_storage_usage in row exclusive mode", async (second, release) => {
        expect(await second.api("DELETE", path)).toMatchObject({ status: 503, body: { code: "kept_storage_not_ready" } });
        // Put a writer behind the pending repair. Its deferred +3 must land on the
        // corrected charge, not be missed or also appear in the repair's snapshot.
        const waiting = (mode: string) => sql`select pid from pg_locks where not granted
          and relation = 'kept_storage_usage'::regclass and mode = ${mode}`;
        await sessions(waiting("ShareRowExclusiveLock"), "the repair queued on usage");
        const writer = db.execute(sql`update stored_object_deletions set byte_size = 41 where company_id = ${gone}`)
          .then(() => "committed", () => "failed");
        try {
          await sessions(waiting("RowExclusiveLock"), "the writer queued behind repair");
        } finally {
          await release();
          expect(await writer).toBe("committed");
        }
        expect(await second.startupCount()).toBe("corrected");
        expect(await charges()).toEqual([{ kept: 41, reserved: null }, { kept: 0, reserved: 23 }]);
        const read = await second.api("GET", "/instance/kept-storage");
        expect(read.status).toBe(200);
        expect(read.body.keptBytes).toBe(before.keptBytes + 41);
        expect(read.body.reservedByCompanyDeletions.bytes).toBe(before.reservedByCompanyDeletions.bytes + 23);
        expect(read.body.limitUsedBytes).toBe(before.limitUsedBytes + 64);
        expect(JSON.stringify(read.body)).not.toContain(gone);
      });
      expect(await withdrawals(companyId, issueId)).toHaveLength(0);
    } finally {
      await db.update(companies).set({ deletionReservations: null }).where(eq(companies.id, companyId));
      await db.delete(storedObjectDeletions).where(eq(storedObjectDeletions.companyId, gone));
    }
  }, 240_000);

  it("checks the first removals without reading the queue, after repairing a stale total on a pool of one", async () => {
    // The queue holds another company's bytes. Each refusal must be possible with the entire queue
    // unavailable: no write is due, and no admission (even the first after a restore) needs to read it.
    const sums = sql`select
        (select coalesce(sum(byte_size), 0) from stored_object_deletions where stored_object_deletion_kept(kind, object_key))::bigint as kept,
        (select coalesce(sum(kept_bytes), 0) from kept_storage_usage)::bigint as row`;
    const read = async () => {
      const result = await db.execute(sums);
      const [row] = (Array.isArray(result) ? result : (result as { rows: unknown[] }).rows) as Array<{ kept: unknown; row: unknown }>;
      return { kept: Number(row!.kept), row: Number(row!.row) };
    };
    const poolHome = await mkdtemp(join(tmpdir(), "kept-storage-pool-one-"));
    await writeFile(join(poolHome, "master.key"), randomBytes(32).toString("hex"), { mode: 0o600 });
    // The second server's storage is the first server's disk, so the check below reads the disk its removal used.
    await symlink(join(home, "storage"), join(poolHome, "storage"));
    let poolServer: Awaited<ReturnType<typeof startServerProcess>> | null = null;
    const removeFill = await keepUpTo(LIMIT - 10);
    try {
      const { companyId } = await company();
      const issueId = await task(companyId);
      const response = await attachment(companyId, issueId, "saved_response", 20);
      // Simulate an old table-by-table dump *before* starting the new server. The stale row would
      // allow all three actions. Don't prime this server with an admin report.
      await db.execute(sql`update kept_storage_usage set kept_bytes = kept_bytes - 30
        where company_id = (select company_id from kept_storage_usage order by kept_bytes desc limit 1)`);
      const stale = await read();
      expect(stale.row).toBe(stale.kept - 30);
      // The test locks the queue against all readers. Use a real API-only process so
      // a background cleanup scan cannot take its one connection and wait on our lock.
      const fresh = await startServerProcess(database.connectionString, poolHome, {
        PAPERCLIP_KEPT_STORAGE_LIMIT_BYTES: String(LIMIT), DATABASE_POOL_MAX: "1",
        PAPERCLIP_CROSS_PROCESS_WORK: "true", PAPERCLIP_SERVER_ROLE: "api",
        PAPERCLIP_CROSS_PROCESS_DIRECT_DATABASE_ENDPOINTS: new URL(database.connectionString).host,
      });
      poolServer = fresh;
      // The count is over before the queue is locked: still running, it would wait on that lock and look like a removal's
      // sum. "none" is a build that never counts at startup: it goes on, and the first removal shows its sum.
      expect(["corrected", "none"]).toContain(await fresh.startupCount());
      await db.transaction(async (tx) => {
        await tx.execute(sql`lock table stored_object_deletions in access exclusive mode`);
        for (const path of [`/attachments/${response.attachmentId}`, `/issues/${issueId}`, `/companies/${companyId}`]) {
          let answer: Awaited<ReturnType<typeof fresh.api>> | undefined;
          void fresh.api("DELETE", path).then(
            (result) => { answer = result; },
            (error) => { answer = { status: 0, body: { error: String(error) } }; },
          );
          const deadline = Date.now() + DEADLINE_MS;
          while (!answer) {
            // Observe a blocked aggregate directly, not a timeout or any unrelated queue worker.
            const blocked = await db.execute(sql`select query from pg_stat_activity
              where datname = current_database() and wait_event_type = 'Lock'
                and query ilike '%sum(%' and query ilike '%stored_object_deletions%'`);
            expect(Array.from(blocked), `queue sum during DELETE ${path}`).toEqual([]);
            if (Date.now() > deadline) throw new Error(`No answer to DELETE ${path}`);
          }
          expect(answer.status, JSON.stringify(answer.body)).toBe(409);
          expect(answer.body.code).toBe("kept_storage_limit_reached");
        }
      });
      expect(await read()).toEqual({ kept: stale.kept, row: stale.kept });
      await removeFill();

      const removal = poolServer.api("DELETE", `/attachments/${response.attachmentId}`)
        .catch((error: unknown) => ({ status: 0, body: { error: String(error) } as Record<string, any> }));
      // One deadline, cleared as soon as the removal is answered.
      let deadline: ReturnType<typeof setTimeout> | undefined;
      const outcome = await Promise.race([
        removal.then((removed) => ({ removed })),
        new Promise<{ removed: null }>((resolve) => { deadline = setTimeout(() => resolve({ removed: null }), 30_000); }),
      ]);
      clearTimeout(deadline);
      expect(outcome.removed, "the removal was not answered within 30 s").not.toBeNull();
      expect(outcome.removed!.status, JSON.stringify(outcome.removed!.body)).toBe(200);
      expect(await exists(response.objectKey)).toBe(true);
      const after = await read();
      expect(after.row).toBe(after.kept);
    } finally {
      await poolServer?.stop();
      await removeFill();
      await db.execute(sql`update kept_storage_usage u set kept_bytes =
        (select coalesce(sum(q.byte_size), 0) from stored_object_deletions q
          where q.company_id = u.company_id and stored_object_deletion_kept(q.kind, q.object_key))`);
      await rm(poolHome, { recursive: true, force: true });
    }
  }, 240_000);

  /** The process ids `query` finds once it finds any, read every 20 ms, with one deadline. Fails if `answered` comes first. */
  async function sessions(query: SQL, what: string, answered: () => unknown = () => null) {
    const deadline = Date.now() + DEADLINE_MS;
    for (;;) {
      const found = Array.from(await db.execute(query) as Iterable<unknown>) as Array<{ pid: unknown }>;
      if (found.length) return found.map((row) => Number(row.pid));
      const early = answered();
      if (early) throw new Error(`Answered before it reached the point held: ${what}: ${JSON.stringify(early)}`);
      if (Date.now() > deadline) throw new Error(`Not reached by the deadline: ${what}`);
      await new Promise((resolve) => setTimeout(resolve, 20));
    }
  }
  /**
   * Starts a second server on the same database while `statement`, in a transaction of the test's own, holds a write lock
   * on the usage table: the server is up, and its count at startup waits. `release` commits the statement.
   */
  async function whileCountWaits(statement: string,
    act: (second: Awaited<ReturnType<typeof startServerProcess>>, release: () => Promise<void>) => Promise<void>) {
    const secondHome = await mkdtemp(join(tmpdir(), "kept-storage-second-"));
    await writeFile(join(secondHome, "master.key"), randomBytes(32).toString("hex"), { mode: 0o600 });
    const holder = await db.$client.reserve();
    let held = false;
    const release = async () => {
      if (!held) return;
      held = false;
      await holder`commit`;
    };
    let second: Awaited<ReturnType<typeof startServerProcess>> | null = null;
    try {
      await holder`begin`;
      held = true;
      await holder.unsafe(statement);
      second = await startServerProcess(database.connectionString, secondHome, { PAPERCLIP_KEPT_STORAGE_LIMIT_BYTES: String(LIMIT) });
      await act(second, release);
    } finally {
      await release().catch(() => undefined);
      holder.release();
      await second?.stop();
      await rm(secondHome, { recursive: true, force: true });
    }
  }

  it("deletes a company and finishes a starting server's count when the usage rows are missing", async () => {
    // As after a restore that left the usage table out: the rows are gone when a second server counts, while the first
    // tears a company down. The teardown has written the queue and deletes the company last; a lock this test has on the
    // company's asset holds it in between. The count must finish even with
    // the teardown still open: it locks neither source against writers, and the later commit updates the repaired sum.
    const removeFill = await keepUpTo(LIMIT - 10);
    try {
      const { companyId } = await company();
      const [asset] = await db.insert(assets).values({
        companyId, provider: "local_disk", objectKey: await put(`${companyId}/uploads/notes.txt`, 9), contentType: "text/plain",
        byteSize: 9, sha256: "uploaded",
      }).returning();
      await whileCountWaits("delete from kept_storage_usage", async (second, release) => {
        const assetHolder = await db.$client.reserve();
        let answer: { status: number; body: Record<string, any> } | null = null;
        let deletion: Promise<{ status: number; body: Record<string, any> }> | null = null;
        let held = false;
        try {
          await assetHolder`begin`;
          held = true;
          await assetHolder`select id from assets where id = ${asset!.id} for update`;
          deletion = server.api("DELETE", `/companies/${companyId}`).then((response) => (answer = response));
          await sessions(sql`select wrote.pid from pg_locks wrote join pg_locks waits on waits.pid = wrote.pid and not waits.granted
            join pg_stat_activity a on a.pid = wrote.pid and a.datname = current_database()
            where wrote.relation = 'stored_object_deletions'::regclass and wrote.mode = 'RowExclusiveLock' and wrote.granted`,
          "the teardown waiting for the asset after it wrote the queue", () => answer);
          await release();
          expect(await second.startupCount()).toBe("corrected");
          expect(answer).toBeNull();
          held = false;
          await assetHolder`commit`;
          const removed = await deletion;
          expect(removed.status, JSON.stringify(removed.body)).toBe(200);
        } finally {
          if (held) await assetHolder`rollback`.catch(() => undefined);
          assetHolder.release();
          await deletion?.catch(() => undefined);
        }
        expect(await db.select().from(companies).where(eq(companies.id, companyId))).toEqual([]);
        const read = await second.api("GET", "/instance/kept-storage");
        expect(read.status, JSON.stringify(read.body)).toBe(200);
        expect(read.body.keptBytes).toBe(LIMIT - 10);
        expect(read.body.limitUsedBytes).toBe(LIMIT - 10);
      });
    } finally {
      await removeFill();
    }
  }, 240_000);

  it("logs the driver's code and no error text when a starting server's count loses its database session", async () => {
    await whileCountWaits("lock table kept_storage_usage in row exclusive mode", async (second) => {
      const [pid] = await sessions(sql`select l.pid from pg_locks l join pg_stat_activity a on a.pid = l.pid and a.datname = current_database()
        where not l.granted and a.query like '%lock table kept_storage_usage in share row exclusive mode%'`, "the count waiting for usage writers");
      const [ended] = await db.execute(sql`select pg_terminate_backend(${pid}) as ended`) as unknown as Array<{ ended: unknown }>;
      expect(ended?.ended).toBe(true);
      // The whole message: nothing of the driver's text or of the statement it was running.
      expect(await second.startupCount()).toBe("failed: Kept-storage repair failed (SQLSTATE or driver code CONNECTION_CLOSED); "
        + "fix the cause and restart before checked removals");
      const read = await second.api("GET", "/instance/kept-storage");
      expect(read.status, JSON.stringify(read.body)).toBe(200);
      expect(read.body).toEqual({ ready: false });
    });
  }, 240_000);

  it("refuses, past the limit, removing an attachment, removing a task and deleting a company, and deletes nothing", async () => {
    const removeFill = await keepUpTo(LIMIT - 10);
    try {
      const refusal = { code: "kept_storage_limit_reached" };
      // A refusal names only what the caller's own action adds: never the instance's totals or its limit, which are
      // figures across every company that only an instance admin reads.
      const namesOnlyItsOwn = (body: Record<string, any>) => {
        expect(Object.keys(body.details).sort()).toEqual(["action", "addingBytes", "addingRows", "code"]);
        for (const figure of [String(LIMIT), String(LIMIT - 10)]) expect(body.error).not.toContain(figure);
      };
      expect((await report()).keptBytes).toBe(LIMIT - 10);

      // An attachment that is a saved response of 20 bytes: LIMIT - 10 + 20 is over the limit.
      const owner = await company();
      const issueId = await task(owner.companyId);
      const response = await attachment(owner.companyId, issueId, "saved_response", 20);
      const attachmentRefused = await server.api("DELETE", `/attachments/${response.attachmentId}`);
      expect(attachmentRefused.status, JSON.stringify(attachmentRefused.body)).toBe(409);
      expect(attachmentRefused.body).toMatchObject({ details: { ...refusal, action: "attachment_removal", addingBytes: 20 } });
      expect(attachmentRefused.body.error).toContain("nothing was deleted");
      expect(attachmentRefused.body.error).toContain("PAPERCLIP_KEPT_STORAGE_LIMIT_BYTES");
      namesOnlyItsOwn(attachmentRefused.body);

      // The task that holds it.
      const taskRefused = await server.api("DELETE", `/issues/${issueId}`);
      expect(taskRefused.status, JSON.stringify(taskRefused.body)).toBe(409);
      expect(taskRefused.body).toMatchObject({ details: { ...refusal, action: "task_removal", addingBytes: 20 } });
      namesOnlyItsOwn(taskRefused.body);
      expect((await db.select().from(issues).where(eq(issues.id, issueId)))).toHaveLength(1);
      expect((await db.select().from(issueAttachments).where(eq(issueAttachments.id, response.attachmentId)))).toHaveLength(1);
      expect(await exists(response.objectKey)).toBe(true);

      // A company with no run history whose saved response is 20 bytes: refused at its claim, whose archive rolls back.
      const { companyId, agent } = await company();
      const saved = await savedResponse(companyId, 20);
      const companyRefused = await server.api("DELETE", `/companies/${companyId}`);
      expect(companyRefused.status, JSON.stringify(companyRefused.body)).toBe(409);
      expect(companyRefused.body).toMatchObject({ details: { ...refusal, action: "company_deletion", addingBytes: 20 } });
      namesOnlyItsOwn(companyRefused.body);
      expect((await db.select().from(companies).where(eq(companies.id, companyId)))[0]?.status).toBe("active");
      expect((await db.select().from(agents).where(eq(agents.id, agent.id)))[0]?.status).toBe("idle");
      expect(await exists(saved.objectKey)).toBe(true);

      // Nothing was queued for any of them, and the count is unchanged.
      expect(await queued(owner.companyId)).toEqual([]);
      expect(await queued(companyId)).toEqual([]);
      expect((await report()).keptBytes).toBe(LIMIT - 10);

      // A task whose attachments are only files keeps nothing, and is still removed.
      const fileTaskId = await task(owner.companyId);
      const file = await attachment(owner.companyId, fileTaskId, "file", 50);
      const fileTaskRemoved = await server.api("DELETE", `/issues/${fileTaskId}`);
      expect(fileTaskRemoved.status, JSON.stringify(fileTaskRemoved.body)).toBe(200);
      expect(await exists(file.objectKey)).toBe(false);
      expect((await report()).keptBytes).toBe(LIMIT - 10);
    } finally {
      await removeFill();
    }
  }, 120_000);

  it("does not refuse a company deletion after its claim passed: a removal committed in between does not strand it archived", async () => {
    // The company passes the check at its claim (LIMIT - 20 + 10). Then 20 more kept bytes appear before its teardown:
    // a trigger on the claim's reservation (the claim's write to the company row once it is archived) writes them, in
    // the claim's own transaction after the check, standing for bytes no check accounted for. The teardown must still
    // finish, not refuse a company already archived.
    const between = `fixture/runner-api/${randomUUID()}.json`;
    const late = `kept_storage_between_${randomUUID().replaceAll("-", "")}`;
    let removeFill: (() => Promise<unknown>) | null = null;
    try {
      removeFill = await keepUpTo(LIMIT - 20);
      const { companyId, agent } = await company();
      const saved = await savedResponse(companyId, 10);
      await db.execute(sql.raw(`create function ${late}() returns trigger language plpgsql as $$ begin
          insert into stored_object_deletions (company_id, kind, object_key, byte_size) values (gen_random_uuid(), 'saved_response', '${between}', 20);
          return new; end $$;
        create trigger ${late} after update on companies for each row
          when (new.id = '${companyId}' and old.status = 'archived' and new.status = 'archived') execute function ${late}();`));
      const removed = await server.api("DELETE", `/companies/${companyId}`);
      expect(removed.status, JSON.stringify(removed.body)).toBe(200);
      expect((await db.select().from(companies).where(eq(companies.id, companyId)))).toEqual([]);
      expect((await db.select().from(agents).where(eq(agents.id, agent.id)))).toEqual([]);
      expect(await exists(saved.objectKey)).toBe(true);
      expect(await keptQueued(companyId)).toEqual([{ kind: "saved_response", objectKey: saved.objectKey, byteSize: 10 }]);
      // Over the limit by the bytes that committed in between; the report shows the real total.
      expect((await report()).keptBytes).toBe(LIMIT + 10);
    } finally {
      await db.execute(sql.raw(`drop trigger if exists ${late} on companies; drop function if exists ${late}();`));
      await db.delete(storedObjectDeletions).where(eq(storedObjectDeletions.objectKey, between));
      await removeFill?.();
    }
  }, 120_000);
  /** Resolves when a server connection waits on the test's advisory lock `key`, read from pg_locks, with one deadline. */
  async function waitingOn(key: number, what: string, answered: () => unknown) {
    const deadline = Date.now() + DEADLINE_MS;
    for (;;) {
      const result = await db.execute(sql`select count(*)::int as waiting from pg_locks
        where locktype = 'advisory' and classid = 0 and objid = ${key} and objsubid = 1 and not granted`);
      const rows = (Array.isArray(result) ? result : (result as { rows?: unknown[] }).rows ?? []) as Array<{ waiting: unknown }>;
      if (Number(rows[0]?.waiting ?? 0) > 0) return;
      const early = answered();
      if (early) throw new Error(`Answered before it reached the point held: ${what}: ${JSON.stringify(early)}`);
      if (Date.now() > deadline) throw new Error(`Not reached by the deadline: ${what}`);
      await new Promise((resolve) => setTimeout(resolve, 20));
    }
  }

  it("holds a claimed deletion's bytes while its teardown runs, through Emergency STOP and a second archive", async () => {
    // Company A's DELETE is held after its claim, while it terminates A's agent and before its teardown queues
    // anything: a trigger on that termination waits on a lock this test holds. Meanwhile A is put through Emergency
    // STOP and archived again. A's teardown still goes on to queue its 30 bytes, so they stay reserved throughout, and
    // company B's 25 bytes, which fit next to everything else that counts (LIMIT - 40) but not next to A's 30 too, are
    // refused.
    const suffix = randomUUID().replaceAll("-", "");
    const hold = `kept_storage_hold_${suffix}`;
    const key = 1 + Math.floor(Math.random() * 2_000_000_000);
    const a = await company();
    const savedA = await savedResponse(a.companyId, 30);
    const reservedBefore = Number((await server.api("GET", "/instance/kept-storage")).body?.reservedByCompanyDeletions?.bytes ?? Number.NaN);
    let removeFill: (() => Promise<unknown>) | null = null;
    let release: () => void = () => undefined;
    let holder: Promise<unknown> | null = null;
    let deletion: Promise<{ status: number; body: Record<string, any> }> | null = null;
    try {
      await db.execute(sql.raw(`create function ${hold}() returns trigger language plpgsql as $$ begin
          perform pg_advisory_xact_lock_shared(${key}); return new; end $$;
        create trigger ${hold} before update of lifecycle_operation on agents for each row
          when (new.company_id = '${a.companyId}' and new.lifecycle_state = 'terminating'
            and new.lifecycle_operation ->> 'leaseOwner' is not null
            and (new.lifecycle_operation ->> 'leaseOwner') is distinct from (old.lifecycle_operation ->> 'leaseOwner'))
          execute function ${hold}();`));
      const gate = new Promise<void>((resolve) => { release = resolve; });
      let taken: () => void = () => undefined;
      const lockTaken = new Promise<void>((resolve) => { taken = resolve; });
      holder = db.transaction(async (tx) => {
        await tx.execute(sql`select pg_advisory_xact_lock(${key})`);
        taken();
        await gate;
      });
      await lockTaken;
      let answer: { status: number; body: Record<string, any> } | null = null;
      deletion = server.api("DELETE", `/companies/${a.companyId}`).then((response) => (answer = response));
      await waitingOn(key, "company A's DELETE terminating its agent", () => answer);

      const halted = await server.api("POST", `/companies/${a.companyId}/emergency-stop`, { reason: "kept storage test" });
      expect(halted.status, JSON.stringify(halted.body)).toBe(200);
      expect((await db.select().from(companies).where(eq(companies.id, a.companyId)))[0]?.status).toBe("paused");
      const archived = await server.api("POST", `/companies/${a.companyId}/archive`);
      expect(archived.status, JSON.stringify(archived.body)).toBe(200);
      expect((await db.select().from(companies).where(eq(companies.id, a.companyId)))[0]?.status).toBe("archived");
      expect(answer).toBeNull();

      // What counts against the limit, A's 30 reserved bytes included, is LIMIT - 10.
      removeFill = await keepUpTo(LIMIT - 10);
      const reserved = await report();
      expect(reserved.reservedByCompanyDeletions.bytes - reservedBefore).toBe(30);
      expect(reserved.limitUsedBytes).toBe(LIMIT - 10);
      const b = await company();
      const savedB = await savedResponse(b.companyId, 25);
      const refused = await server.api("DELETE", `/companies/${b.companyId}`);
      expect(refused.status, JSON.stringify(refused.body)).toBe(409);
      expect(refused.body).toMatchObject({ details: { code: "kept_storage_limit_reached", action: "company_deletion",
        addingBytes: 25, addingRows: 1 } });
      expect((await db.select().from(companies).where(eq(companies.id, b.companyId)))[0]?.status).toBe("active");
      expect(await exists(savedB.objectKey)).toBe(true);
      expect(await queued(b.companyId)).toEqual([]);

      // A's DELETE goes on: it queues the 30 bytes it reserved, and the reservation goes with the company row.
      release();
      await holder;
      const finished = await deletion;
      expect(finished.status, JSON.stringify(finished.body)).toBe(200);
      expect((await db.select().from(companies).where(eq(companies.id, a.companyId)))).toEqual([]);
      expect(await keptQueued(a.companyId)).toEqual([{ kind: "saved_response", objectKey: savedA.objectKey, byteSize: 30 }]);
      expect(await exists(savedA.objectKey)).toBe(true);
      const after = await report();
      expect(after.reservedByCompanyDeletions.bytes).toBe(reservedBefore);
      expect(after.keptBytes).toBe(LIMIT - 10 - reservedBefore);
      expect(after.limitUsedBytes).toBe(LIMIT - 10);
    } finally {
      release();
      await holder?.catch(() => undefined);
      await deletion?.catch(() => undefined);
      await db.execute(sql.raw(`drop trigger if exists ${hold} on agents; drop function if exists ${hold}();`));
      await removeFill?.();
    }
  }, 120_000);

  it("counts a saved attachment once when the board removes it while its company's teardown is queuing it", async () => {
    // Company A has one task with a 30-byte saved-response attachment, at LIMIT - 70 kept. A's DELETE claims (30
    // reserved), and its teardown copies the attachment's asset into the queue: a trigger on that copy then waits on a
    // lock this test holds, before the teardown locks A's tasks or deletes the asset. Meanwhile the board removes the
    // same attachment: it deletes the asset and queues it itself. When A's teardown finishes, the object must be queued
    // once and counted once (LIMIT - 40), so that company B's 20-byte attachment removal, which fits, is admitted. While
    // A's teardown still runs, A's 30 bytes count twice (queued, and within A's reservation), and B's removal is refused.
    const suffix = randomUUID().replaceAll("-", "");
    const hold = `kept_storage_copy_hold_${suffix}`;
    const key = 1 + Math.floor(Math.random() * 2_000_000_000);
    const a = await company();
    const issueA = await task(a.companyId);
    const savedA = await attachment(a.companyId, issueA, "saved_response", 30);
    const b = await company();
    const savedB = await attachment(b.companyId, await task(b.companyId), "saved_response", 20);
    let removeFill: (() => Promise<unknown>) | null = null;
    let release: () => void = () => undefined;
    let holder: Promise<unknown> | null = null;
    let deletion: Promise<{ status: number; body: Record<string, any> }> | null = null;
    try {
      removeFill = await keepUpTo(LIMIT - 70);
      // Only the first queue row for A's object waits: the teardown's copy. The board's own row, written later, does not.
      await db.execute(sql.raw(`create sequence ${hold};
        create function ${hold}() returns trigger language plpgsql as $$ begin
          if nextval('${hold}') = 1 then perform pg_advisory_xact_lock_shared(${key}); end if; return new; end $$;
        create trigger ${hold} after insert on stored_object_deletions for each row
          when (new.company_id = '${a.companyId}' and new.object_key = '${savedA.objectKey}') execute function ${hold}();`));
      const gate = new Promise<void>((resolve) => { release = resolve; });
      let taken: () => void = () => undefined;
      const lockTaken = new Promise<void>((resolve) => { taken = resolve; });
      holder = db.transaction(async (tx) => {
        await tx.execute(sql`select pg_advisory_xact_lock(${key})`);
        taken();
        await gate;
      });
      await lockTaken;
      let answer: { status: number; body: Record<string, any> } | null = null;
      deletion = server.api("DELETE", `/companies/${a.companyId}`).then((response) => (answer = response));
      await waitingOn(key, "company A's teardown copying its asset into the queue", () => answer);
      expect((await report()).limitUsedBytes, "A's claim reserved its 30 bytes").toBe(LIMIT - 40);

      const removed = await server.api("DELETE", `/attachments/${savedA.attachmentId}`);
      expect(removed.status, JSON.stringify(removed.body)).toBe(200);
      expect(answer).toBeNull();
      // Until A's teardown ends, A's 30 bytes count twice: queued by the board, and still within A's reservation (990).
      // B's 20 bytes would fit next to the 960 distinct bytes, but not next to 990: refused, and nothing deleted. More
      // is counted than is kept, never less, and only while A's own teardown runs.
      expect((await report()).limitUsedBytes, "A's bytes queued and still reserved while its teardown runs").toBe(LIMIT - 10);
      const meanwhile = await server.api("DELETE", `/attachments/${savedB.attachmentId}`);
      expect(meanwhile.status, JSON.stringify(meanwhile.body)).toBe(409);
      expect(meanwhile.body).toMatchObject({ details: { code: "kept_storage_limit_reached", action: "attachment_removal", addingBytes: 20 } });
      expect(await exists(savedB.objectKey)).toBe(true);
      expect(await queued(b.companyId)).toEqual([]);

      release();
      await holder;
      const finished = await deletion;
      expect(finished.status, JSON.stringify(finished.body)).toBe(200);
      expect((await db.select().from(companies).where(eq(companies.id, a.companyId)))).toEqual([]);
      expect(await exists(savedA.objectKey)).toBe(true);
      expect(await keptQueued(a.companyId), "A's object queued once")
        .toEqual([{ kind: "saved_response", objectKey: savedA.objectKey, byteSize: 30 }]);
      const after = await report();
      expect(after.limitUsedBytes, "A's 30 bytes counted once, and A's reservation gone").toBe(LIMIT - 40);

      const fits = await server.api("DELETE", `/attachments/${savedB.attachmentId}`);
      expect(fits.status, JSON.stringify(fits.body)).toBe(200);
      expect((await report()).limitUsedBytes).toBe(LIMIT - 20);
    } finally {
      release();
      await holder?.catch(() => undefined);
      await deletion?.catch(() => undefined);
      await db.execute(sql.raw(`drop trigger if exists ${hold} on stored_object_deletions; drop function if exists ${hold}();
        drop sequence if exists ${hold};`));
      await removeFill?.();
    }
  }, 120_000);

  it("releases a stopped teardown's reservation, so it does not come back after Emergency STOP and a second archive", async () => {
    // Company A's teardown stops after its claim (a fault injected on its queue insert), as a teardown can, leaving it
    // archived for a retry. Nothing of it was queued and no teardown is still going to queue it, so its 30 bytes are no
    // longer reserved. Then A is put through Emergency STOP and archived again, as an ordinary archive.
    const fail = `kept_storage_fail_${randomUUID().replaceAll("-", "")}`;
    let removeFill: (() => Promise<unknown>) | null = null;
    try {
      const a = await company();
      const savedA = await savedResponse(a.companyId, 30);
      const reservedBefore = Number((await server.api("GET", "/instance/kept-storage")).body?.reservedByCompanyDeletions?.bytes ?? Number.NaN);
      await db.execute(sql.raw(`create function ${fail}() returns trigger language plpgsql as $$ begin
          raise exception 'fixture: teardown stopped'; end $$;
        create trigger ${fail} before insert on stored_object_deletions for each row
          when (new.company_id = '${a.companyId}') execute function ${fail}();`));
      const stopped = await server.api("DELETE", `/companies/${a.companyId}`);
      expect(stopped.status, JSON.stringify(stopped.body)).toBe(500);
      await db.execute(sql.raw(`drop trigger if exists ${fail} on stored_object_deletions; drop function if exists ${fail}();`));
      expect((await db.select().from(companies).where(eq(companies.id, a.companyId)))[0]?.status).toBe("archived");
      expect(await keptQueued(a.companyId)).toEqual([]);
      expect((await report()).reservedByCompanyDeletions.bytes).toBe(reservedBefore);

      const halted = await server.api("POST", `/companies/${a.companyId}/emergency-stop`, { reason: "kept storage test" });
      expect(halted.status, JSON.stringify(halted.body)).toBe(200);
      expect((await db.select().from(companies).where(eq(companies.id, a.companyId)))[0]?.status).toBe("paused");
      const archived = await server.api("POST", `/companies/${a.companyId}/archive`);
      expect(archived.status, JSON.stringify(archived.body)).toBe(200);
      expect((await db.select().from(companies).where(eq(companies.id, a.companyId)))[0]?.status).toBe("archived");

      // Company B's 25 bytes fit next to what is queued (LIMIT - 40).
      removeFill = await keepUpTo(LIMIT - 40);
      const b = await company();
      const savedB = await savedResponse(b.companyId, 25);
      const removed = await server.api("DELETE", `/companies/${b.companyId}`);
      expect(removed.status, JSON.stringify(removed.body)).toBe(200);
      expect(await keptQueued(b.companyId)).toEqual([{ kind: "saved_response", objectKey: savedB.objectKey, byteSize: 25 }]);
      expect((await report()).limitUsedBytes).toBe(LIMIT - 15);

      // A retry of A claims and checks again: 30 more would pass the limit (LIMIT - 15 + 30), so it is refused, and A
      // stays archived with its saved response stored and nothing queued or reserved.
      const retried = await server.api("DELETE", `/companies/${a.companyId}`);
      expect(retried.status, JSON.stringify(retried.body)).toBe(409);
      expect(retried.body).toMatchObject({ details: { code: "kept_storage_limit_reached", action: "company_deletion", addingBytes: 30 } });
      expect((await db.select().from(companies).where(eq(companies.id, a.companyId)))[0]?.status).toBe("archived");
      expect(await keptQueued(a.companyId)).toEqual([]);
      expect(await exists(savedA.objectKey)).toBe(true);
      expect((await report()).reservedByCompanyDeletions.bytes).toBe(reservedBefore);
    } finally {
      await db.execute(sql.raw(`drop trigger if exists ${fail} on stored_object_deletions; drop function if exists ${fail}();`));
      await removeFill?.();
    }
  }, 120_000);

  it("keeps a running deletion's bytes reserved when a second DELETE of the same company stops", async () => {
    // Company A's first DELETE is held after its claim, while its agent's termination is under way, as in the case
    // above. A second DELETE of A then claims A again and stops before its teardown queues anything: a chat endpoint
    // whose retirement cannot settle is added after the first DELETE passed that step. The second DELETE's stop must
    // not release the first DELETE's room: company B's 25 bytes, which fit next to everything else that counts
    // (LIMIT - 40) but not next to A's 30 too, are refused. When the first DELETE is let go, it queues A's 30 bytes.
    const hold = `kept_storage_hold_${randomUUID().replaceAll("-", "")}`;
    const unsettled = `kept_storage_unsettled_${randomUUID().replaceAll("-", "")}`;
    const key = 1 + Math.floor(Math.random() * 2_000_000_000);
    let removeFill: (() => Promise<unknown>) | null = null;
    let release: () => void = () => undefined;
    let holder: Promise<unknown> | null = null;
    let first: Promise<{ status: number; body: Record<string, any> }> | null = null;
    let endpointId: string | null = null;
    let photon: { applicationId: string; connectionId: string } | null = null;
    const removePhoton = async () => {
      await db.execute(sql.raw(`drop trigger if exists ${unsettled} on chat_endpoints; drop function if exists ${unsettled}();`));
      if (endpointId) await db.delete(chatEndpoints).where(eq(chatEndpoints.id, endpointId));
      endpointId = null;
      if (photon) {
        await db.delete(toolConnections).where(eq(toolConnections.id, photon.connectionId));
        await db.delete(toolApplications).where(eq(toolApplications.id, photon.applicationId));
      }
      photon = null;
    };
    try {
      const a = await company();
      const savedA = await savedResponse(a.companyId, 30);
      const reservedBefore = Number((await server.api("GET", "/instance/kept-storage")).body?.reservedByCompanyDeletions?.bytes ?? Number.NaN);
      await db.execute(sql.raw(`create function ${hold}() returns trigger language plpgsql as $$ begin
          perform pg_advisory_xact_lock_shared(${key}); return new; end $$;
        create trigger ${hold} before update of lifecycle_operation on agents for each row
          when (new.company_id = '${a.companyId}' and new.lifecycle_state = 'terminating'
            and new.lifecycle_operation ->> 'leaseOwner' is not null
            and (new.lifecycle_operation ->> 'leaseOwner') is distinct from (old.lifecycle_operation ->> 'leaseOwner'))
          execute function ${hold}();`));
      const gate = new Promise<void>((resolve) => { release = resolve; });
      let taken: () => void = () => undefined;
      const lockTaken = new Promise<void>((resolve) => { taken = resolve; });
      holder = db.transaction(async (tx) => {
        await tx.execute(sql`select pg_advisory_xact_lock(${key})`);
        taken();
        await gate;
      });
      await lockTaken;
      let answer: { status: number; body: Record<string, any> } | null = null;
      first = server.api("DELETE", `/companies/${a.companyId}`).then((response) => (answer = response));
      await waitingOn(key, "company A's first DELETE terminating its agent", () => answer);

      const [application] = await db.insert(toolApplications).values({ companyId: a.companyId, name: "Photon", type: "chat" }).returning();
      const [connection] = await db.insert(toolConnections).values({
        companyId: a.companyId, applicationId: application!.id, name: "Photon", uid: `photon-${randomUUID()}`, connectionPurpose: "channel", transport: "chat_sdk",
      }).returning();
      const [endpoint] = await db.insert(chatEndpoints).values({
        companyId: a.companyId, connectionId: connection!.id, provider: "imessage-photon", publicId: `kept-storage-${randomUUID()}`,
        assignedAgentId: a.agent.id,
      }).returning();
      endpointId = endpoint!.id;
      photon = { applicationId: application!.id, connectionId: connection!.id };
      // Its retirement cannot settle: any change to the endpoint's row fails.
      await db.execute(sql.raw(`create function ${unsettled}() returns trigger language plpgsql as $$ begin
          raise exception 'fixture: retirement cannot settle'; end $$;
        create trigger ${unsettled} before update or delete on chat_endpoints for each row
          when (old.id = '${endpointId}') execute function ${unsettled}();`));
      const second = await server.api("DELETE", `/companies/${a.companyId}`);
      expect(second.status, JSON.stringify(second.body)).toBe(409);
      expect(second.body).toMatchObject({ details: { code: "photon_retirement_pending" } });
      await removePhoton();
      expect(answer).toBeNull();

      // What counts against the limit, A's 30 reserved bytes included, is LIMIT - 10.
      removeFill = await keepUpTo(LIMIT - 10);
      const reserved = await report();
      expect(reserved.reservedByCompanyDeletions.bytes - reservedBefore).toBe(30);
      expect(reserved.limitUsedBytes).toBe(LIMIT - 10);
      const b = await company();
      const savedB = await savedResponse(b.companyId, 25);
      const refused = await server.api("DELETE", `/companies/${b.companyId}`);
      expect(refused.status, JSON.stringify(refused.body)).toBe(409);
      expect(refused.body).toMatchObject({ details: { code: "kept_storage_limit_reached", action: "company_deletion",
        addingBytes: 25, addingRows: 1 } });
      expect(await exists(savedB.objectKey)).toBe(true);
      expect(await queued(b.companyId)).toEqual([]);

      // The first DELETE goes on: it queues the 30 bytes, and every reservation of A goes with the company row.
      release();
      await holder;
      const finished = await first;
      expect(finished.status, JSON.stringify(finished.body)).toBe(200);
      expect((await db.select().from(companies).where(eq(companies.id, a.companyId)))).toEqual([]);
      expect(await keptQueued(a.companyId)).toEqual([{ kind: "saved_response", objectKey: savedA.objectKey, byteSize: 30 }]);
      expect(await exists(savedA.objectKey)).toBe(true);
      const after = await report();
      expect(after.reservedByCompanyDeletions.bytes).toBe(reservedBefore);
      expect(after.keptBytes).toBe(LIMIT - 10 - reservedBefore);
    } finally {
      release();
      await holder?.catch(() => undefined);
      await first?.catch(() => undefined);
      await removePhoton();
      await db.execute(sql.raw(`drop trigger if exists ${hold} on agents; drop function if exists ${hold}();`));
      await removeFill?.();
    }
  }, 120_000);

  // The demo reseed (scripts/seed-needs-you-demo.ts) is the caller that claims several companies at once: it claims
  // every company named DEMO_NAME in one batch, then removes them one by one. It runs here as its own process against
  // the same database, with the server's settings (deletion at its default, off, and the same limit).
  const DEMO_NAME = "Needs You Demo";
  const demoScript = join(serverRoot, "../scripts/seed-needs-you-demo.ts");
  function startDemoReseed() {
    const child: ChildProcess = spawn(process.execPath, ["--import", join(serverRoot, "node_modules/tsx/dist/loader.mjs"), demoScript], {
      cwd: serverRoot,
      stdio: ["ignore", "pipe", "pipe"],
      env: {
        PATH: process.env.PATH, TMPDIR: process.env.TMPDIR, HOME: home, PAPERCLIP_HOME: home,
        DATABASE_URL: database.connectionString, PAPERCLIP_KEPT_STORAGE_LIMIT_BYTES: String(LIMIT),
      },
    });
    let output = "";
    for (const stream of [child.stdout!, child.stderr!]) stream.on("data", (chunk) => { output += String(chunk); });
    // "close", not "exit": it comes once the process has ended and its output pipes are drained.
    let ended: { code: number | null; signal: NodeJS.Signals | null } | undefined;
    const closed = new Promise<{ code: number | null; signal: NodeJS.Signals | null }>((resolve) =>
      child.once("close", (code, signal) => { ended = { code, signal }; resolve(ended); }));
    // Any credential in a connection string, a bearer header or a password setting is masked over the whole output
    // first; only then is its end cut, so that no part of one is left without its marker. The raw output is never
    // handed to an assertion: `has` answers true or false, and failure messages quote only the masked tail.
    const masked = () => output
      .replace(/([a-z][a-z0-9+.-]*:\/\/)[^\s/@]*@/gi, "$1***@")
      .replace(/(bearer\s+)\S+/gi, "$1***")
      .replace(/(password\s*[=:]\s*)\S+/gi, "$1***");
    return {
      closed,
      ended: () => ended,
      has: (text: string) => output.includes(text),
      /** The end of the masked output, for a failure message. */
      tail: () => masked().slice(-3000),
      async stop() { if (ended === undefined) { child.kill("SIGKILL"); await closed; } },
    };
  }
  /** A company of the demo's name. Any company left with that name by an earlier case is renamed first. */
  async function demoCompany() {
    await db.update(companies).set({ name: "Kept storage" }).where(eq(companies.name, DEMO_NAME));
    const made = await company();
    await db.update(companies).set({ name: DEMO_NAME }).where(eq(companies.id, made.companyId));
    return made;
  }
  /** Resolves when `done()` is true or the reseed has ended, read every 20 ms, with one deadline. */
  async function untilDoneOrExited(reseed: ReturnType<typeof startDemoReseed>, done: () => Promise<boolean>, what: string) {
    const deadline = Date.now() + DEADLINE_MS;
    for (;;) {
      if (await done()) return "done" as const;
      if (reseed.ended() !== undefined) return "exited" as const;
      if (Date.now() > deadline) throw new Error(`Not reached by the deadline: ${what}\n${reseed.tail()}`);
      await new Promise((resolve) => setTimeout(resolve, 20));
    }
  }

  it("charges the demo reseed's batch claim the room an earlier claim of one of its companies still holds", async () => {
    // Company A's first DELETE is held after its claim of 30 bytes (10 and 20), as above. Then A's 20-byte saved
    // response leaves A (removed from the database, standing for any removal), so A's current bytes are 10 while the
    // running claim still holds 30. A and company B (25 bytes) carry the demo's name, and the demo reseed claims them
    // in one batch. With everything else that counts at 960, the report counts 960 + 30 = 990 before it; admitting
    // the batch would count 960 + 30 + 25 = 1,015. The reseed must be refused before it archives B.
    const hold = `kept_storage_hold_${randomUUID().replaceAll("-", "")}`;
    const key = 1 + Math.floor(Math.random() * 2_000_000_000);
    let removeFill: (() => Promise<unknown>) | null = null;
    let release: () => void = () => undefined;
    let holder: Promise<unknown> | null = null;
    let first: Promise<{ status: number; body: Record<string, any> }> | null = null;
    let reseed: ReturnType<typeof startDemoReseed> | null = null;
    try {
      const a = await demoCompany();
      const keptA = await savedResponse(a.companyId, 10);
      const leaving = await savedResponse(a.companyId, 20);
      const reservedBefore = Number((await server.api("GET", "/instance/kept-storage")).body?.reservedByCompanyDeletions?.bytes ?? Number.NaN);
      await db.execute(sql.raw(`create function ${hold}() returns trigger language plpgsql as $$ begin
          perform pg_advisory_xact_lock_shared(${key}); return new; end $$;
        create trigger ${hold} before update of lifecycle_operation on agents for each row
          when (new.company_id = '${a.companyId}' and new.lifecycle_state = 'terminating'
            and new.lifecycle_operation ->> 'leaseOwner' is not null
            and (new.lifecycle_operation ->> 'leaseOwner') is distinct from (old.lifecycle_operation ->> 'leaseOwner'))
          execute function ${hold}();`));
      const gate = new Promise<void>((resolve) => { release = resolve; });
      let taken: () => void = () => undefined;
      const lockTaken = new Promise<void>((resolve) => { taken = resolve; });
      holder = db.transaction(async (tx) => {
        await tx.execute(sql`select pg_advisory_xact_lock(${key})`);
        taken();
        await gate;
      });
      await lockTaken;
      let answer: { status: number; body: Record<string, any> } | null = null;
      first = server.api("DELETE", `/companies/${a.companyId}`).then((response) => (answer = response));
      await waitingOn(key, "company A's first DELETE terminating its agent", () => answer);

      // B is made after A's DELETE archived A; A keeps the demo's name.
      const b = await company();
      await db.update(companies).set({ name: DEMO_NAME }).where(eq(companies.id, b.companyId));
      const savedB = await savedResponse(b.companyId, 25);
      await db.delete(runnerApiResponseReservations).where(eq(runnerApiResponseReservations.assetId, leaving.assetId));
      await db.delete(assets).where(eq(assets.id, leaving.assetId));
      // What counts against the limit, A's 30 reserved bytes included, is LIMIT - 10.
      removeFill = await keepUpTo(LIMIT - 10);
      const before = await report();
      expect(before.reservedByCompanyDeletions.bytes - reservedBefore).toBe(30);
      expect(before.limitUsedBytes).toBe(LIMIT - 10);

      reseed = startDemoReseed();
      const bArchived = async () => (await db.select().from(companies).where(eq(companies.id, b.companyId)))[0]?.status === "archived";
      const outcome = await untilDoneOrExited(reseed, bArchived, "the demo reseed answering or archiving B");
      expect(outcome, `the reseed archived B: its batch claim was admitted\n${reseed.tail()}`).toBe("exited");
      expect(reseed.ended(), reseed.tail()).toEqual({ code: 1, signal: null });
      expect(reseed.has("Deleting this company was refused, and nothing was deleted"), reseed.tail()).toBe(true);
      expect((await db.select().from(companies).where(eq(companies.id, b.companyId)))[0]?.status).toBe("active");
      expect(await exists(savedB.objectKey)).toBe(true);
      expect(await queued(b.companyId)).toEqual([]);
      expect((await report()).limitUsedBytes).toBe(LIMIT - 10);
      expect(answer).toBeNull();

      // The first DELETE goes on and queues what A has now: 10 bytes.
      release();
      await holder;
      const finished = await first;
      expect(finished.status, JSON.stringify(finished.body)).toBe(200);
      expect(await keptQueued(a.companyId)).toEqual([{ kind: "saved_response", objectKey: keptA.objectKey, byteSize: 10 }]);
      expect((await report()).reservedByCompanyDeletions.bytes).toBe(reservedBefore);
    } finally {
      await reseed?.stop();
      release();
      await holder?.catch(() => undefined);
      await first?.catch(() => undefined);
      await db.update(companies).set({ name: "Kept storage" }).where(eq(companies.name, DEMO_NAME));
      await db.execute(sql.raw(`drop trigger if exists ${hold} on agents; drop function if exists ${hold}();`));
      await removeFill?.();
    }
  }, 180_000);

  it("releases the demo reseed's batch reservation for a company whose removal stopped", async () => {
    // Companies X (25 bytes) and Y (30) carry the demo's name. The reseed's batch claim fits (935 + 55 = 990). It
    // removes them one by one in the order it read them: Y's teardown stops (a fault injected on Y's queue insert) and
    // the reseed ends with that error, having removed X first or never reached it. No teardown is left to queue the
    // bytes of a company not removed, so neither its own claim nor the batch may still hold room for them: company
    // C's 25 bytes then fit (at most 960 + 25 = 985) and its deletion goes through.
    const fail = `kept_storage_fail_${randomUUID().replaceAll("-", "")}`;
    let removeFill: (() => Promise<unknown>) | null = null;
    let reseed: ReturnType<typeof startDemoReseed> | null = null;
    try {
      const x = await demoCompany();
      const savedX = await savedResponse(x.companyId, 25);
      const y = await company();
      await db.update(companies).set({ name: DEMO_NAME }).where(eq(companies.id, y.companyId));
      const savedY = await savedResponse(y.companyId, 30);
      const reservedBefore = Number((await server.api("GET", "/instance/kept-storage")).body?.reservedByCompanyDeletions?.bytes ?? Number.NaN);
      removeFill = await keepUpTo(LIMIT - 65);
      await db.execute(sql.raw(`create function ${fail}() returns trigger language plpgsql as $$ begin
          raise exception 'fixture: teardown stopped'; end $$;
        create trigger ${fail} before insert on stored_object_deletions for each row
          when (new.company_id = '${y.companyId}') execute function ${fail}();`));

      reseed = startDemoReseed();
      expect(await reseed.closed, reseed.tail()).toEqual({ code: 1, signal: null });
      expect(reseed.has("fixture: teardown stopped"), reseed.tail()).toBe(true);
      const xRow = (await db.select().from(companies).where(eq(companies.id, x.companyId)))[0];
      const xRemoved = xRow === undefined;
      if (!xRemoved) expect(xRow.status).toBe("archived");
      expect(await keptQueued(x.companyId)).toEqual(xRemoved ? [{ kind: "saved_response", objectKey: savedX.objectKey, byteSize: 25 }] : []);
      expect(await exists(savedX.objectKey)).toBe(true);
      expect((await db.select().from(companies).where(eq(companies.id, y.companyId)))[0]?.status).toBe("archived");
      expect(await keptQueued(y.companyId)).toEqual([]);
      expect(await exists(savedY.objectKey)).toBe(true);
      const after = await report();
      expect(after.reservedByCompanyDeletions.bytes).toBe(reservedBefore);
      expect(after.limitUsedBytes).toBe(LIMIT - 65 + (xRemoved ? 25 : 0));

      const c = await company();
      const savedC = await savedResponse(c.companyId, 25);
      const removed = await server.api("DELETE", `/companies/${c.companyId}`);
      expect(removed.status, JSON.stringify(removed.body)).toBe(200);
      expect(await keptQueued(c.companyId)).toEqual([{ kind: "saved_response", objectKey: savedC.objectKey, byteSize: 25 }]);
      expect((await report()).limitUsedBytes).toBe(LIMIT - 40 + (xRemoved ? 25 : 0));
    } finally {
      await reseed?.stop();
      await db.execute(sql.raw(`drop trigger if exists ${fail} on stored_object_deletions; drop function if exists ${fail}();`));
      await db.update(companies).set({ name: "Kept storage" }).where(eq(companies.name, DEMO_NAME));
      await removeFill?.();
    }
  }, 180_000);

  it("reports a failed release of the demo reseed's claim with a fixed notice only, when its removal stopped too", async () => {
    // Company Y (30 bytes) carries the demo's name. Y's teardown stops (a fault injected on Y's queue insert), and the
    // release of the reseed's claim on Y fails too, with an error whose text carries a fixture connection string. The
    // reseed must end with the teardown's error and log the release's failure as a fixed notice with its SQLSTATE,
    // never the release error's own text.
    const suffix = randomUUID().replaceAll("-", "");
    const fail = `kept_storage_fail_${suffix}`;
    const refuse = `kept_storage_release_${suffix}`;
    const marker = `fixture-credential-${suffix}`;
    let reseed: ReturnType<typeof startDemoReseed> | null = null;
    let yId: string | null = null;
    try {
      const y = await demoCompany();
      yId = y.companyId;
      const savedY = await savedResponse(y.companyId, 30);
      const reservedBefore = Number((await server.api("GET", "/instance/kept-storage")).body?.reservedByCompanyDeletions?.bytes ?? Number.NaN);
      await db.execute(sql.raw(`create function ${fail}() returns trigger language plpgsql as $$ begin
          raise exception 'fixture: teardown stopped'; end $$;
        create trigger ${fail} before insert on stored_object_deletions for each row
          when (new.company_id = '${y.companyId}') execute function ${fail}();
        create function ${refuse}() returns trigger language plpgsql as $$ begin
          raise exception 'fixture: release stopped at postgres://paperclip:${marker}@db.invalid/paperclip password=${marker}'; end $$;
        create trigger ${refuse} before update of deletion_reservations on companies for each row
          when (new.id = '${y.companyId}' and old.deletion_reservations is not null
            and (new.deletion_reservations is null or not (new.deletion_reservations @> old.deletion_reservations)))
          execute function ${refuse}();`));

      reseed = startDemoReseed();
      expect(await reseed.closed, reseed.tail()).toEqual({ code: 1, signal: null });
      expect(reseed.has("fixture: teardown stopped"), reseed.tail()).toBe(true);
      expect(reseed.has("[seed] releasing the reseed's claim failed too (SQLSTATE P0001)"), reseed.tail()).toBe(true);
      expect(reseed.has(marker), "the release error's own text was logged").toBe(false);
      expect(reseed.has("fixture: release stopped"), "the release error's own text was logged").toBe(false);
      // Y stays archived, its saved response stored and unqueued; its claim's entry stays counted (more than is kept,
      // never less), as the release failed.
      expect((await db.select().from(companies).where(eq(companies.id, y.companyId)))[0]?.status).toBe("archived");
      expect(await keptQueued(y.companyId)).toEqual([]);
      expect(await exists(savedY.objectKey)).toBe(true);
      expect((await report()).reservedByCompanyDeletions.bytes - reservedBefore).toBe(30);
    } finally {
      await reseed?.stop();
      await db.execute(sql.raw(`drop trigger if exists ${fail} on stored_object_deletions; drop function if exists ${fail}();
        drop trigger if exists ${refuse} on companies; drop function if exists ${refuse}();`));
      if (yId) await db.update(companies).set({ deletionReservations: null }).where(eq(companies.id, yId));
      await db.update(companies).set({ name: "Kept storage" }).where(eq(companies.name, DEMO_NAME));
    }
  }, 180_000);

  it("removes each company of the demo reseed's admitted batch under that batch claim, even when bytes arrived after its check", async () => {
    // Company D (10 bytes) carries the demo's name, and the reseed's batch claim fits: 980 + 10 = 990. Then 20 more kept
    // bytes appear after that check: a trigger on the claim's reservation (its write to D once D is archived) writes
    // them, in the claim's own transaction, standing for bytes no check accounted for. The reseed then removes D. Its
    // removal must go on under the batch claim, which already passed: not claim D again and be refused at 1,010 after
    // the reseed has archived D and marked its agent terminated.
    const between = `fixture/runner-api/${randomUUID()}.json`;
    const late = `kept_storage_late_${randomUUID().replaceAll("-", "")}`;
    let removeFill: (() => Promise<unknown>) | null = null;
    let reseed: ReturnType<typeof startDemoReseed> | null = null;
    try {
      const d = await demoCompany();
      const savedD = await savedResponse(d.companyId, 10);
      removeFill = await keepUpTo(LIMIT - 20);
      await db.execute(sql.raw(`create function ${late}() returns trigger language plpgsql as $$ begin
          if not exists (select 1 from stored_object_deletions where object_key = '${between}') then
            insert into stored_object_deletions (company_id, kind, object_key, byte_size) values (gen_random_uuid(), 'saved_response', '${between}', 20);
          end if;
          return new; end $$;
        create trigger ${late} after update on companies for each row
          when (new.id = '${d.companyId}' and old.status = 'archived' and new.status = 'archived') execute function ${late}();`));

      reseed = startDemoReseed();
      // The reseed goes on to seed a new demo company once its removals are over; D's removal is what is checked here.
      const dGone = async () => (await db.select().from(companies).where(eq(companies.id, d.companyId))).length === 0;
      const outcome = await untilDoneOrExited(reseed, dGone, "the demo reseed removing D");
      expect(outcome, `the reseed ended before removing D\n${reseed.tail()}`).toBe("done");
      expect(reseed.has("Deleting this company was refused"), reseed.tail()).toBe(false);
      expect(await keptQueued(d.companyId)).toEqual([{ kind: "saved_response", objectKey: savedD.objectKey, byteSize: 10 }]);
      expect(await exists(savedD.objectKey)).toBe(true);
      // Over the limit by the bytes that arrived after the check; the report shows the real total.
      expect((await report()).limitUsedBytes).toBe(LIMIT + 10);
    } finally {
      await reseed?.stop();
      await db.execute(sql.raw(`drop trigger if exists ${late} on companies; drop function if exists ${late}();`));
      await db.delete(storedObjectDeletions).where(eq(storedObjectDeletions.objectKey, between));
      await db.update(companies).set({ name: "Kept storage" }).where(eq(companies.name, DEMO_NAME));
      await removeFill?.();
    }
  }, 180_000);

  it("sets a stale usage row from its sums before the demo reseed claims, as after restoring a dump copied apart", async () => {
    // A dump copied apart from the rows the usage row counts (an older JavaScript backup, or one made by hand) restores
    // a row behind them, and the demo reseed claims without a server. Here the row is set 30 bytes under its sums, as
    // such a restore leaves it. With LIMIT - 5 counted by its sums, D's 10 bytes do not fit, though the stale row would
    // say LIMIT - 35. The reseed must set the row from its sums and be refused before it archives D.
    let removeFill: (() => Promise<unknown>) | null = null;
    let reseed: ReturnType<typeof startDemoReseed> | null = null;
    try {
      const d = await demoCompany();
      const savedD = await savedResponse(d.companyId, 10);
      removeFill = await keepUpTo(LIMIT - 5);
      await db.execute(sql`update kept_storage_usage set kept_bytes = kept_bytes - 30
        where company_id = (select company_id from kept_storage_usage order by kept_bytes desc limit 1)`);

      reseed = startDemoReseed();
      const dArchived = async () => (await db.select().from(companies).where(eq(companies.id, d.companyId)))[0]?.status === "archived";
      const outcome = await untilDoneOrExited(reseed, dArchived, "the demo reseed answering or archiving D");
      expect(outcome, `the reseed archived D: its claim was admitted against the stale row\n${reseed.tail()}`).toBe("exited");
      expect(reseed.ended(), reseed.tail()).toEqual({ code: 1, signal: null });
      expect(reseed.has("Deleting this company was refused, and nothing was deleted"), reseed.tail()).toBe(true);
      expect((await db.select().from(companies).where(eq(companies.id, d.companyId)))[0]?.status).toBe("active");
      expect(await exists(savedD.objectKey)).toBe(true);
      expect(await queued(d.companyId)).toEqual([]);
      // The row was set from its sums: the report's check of the row against them holds again.
      expect((await report()).limitUsedBytes).toBe(LIMIT - 5);
    } finally {
      await reseed?.stop();
      await db.update(companies).set({ name: "Kept storage" }).where(eq(companies.name, DEMO_NAME));
      await db.execute(sql`update kept_storage_usage u set kept_bytes =
        (select coalesce(sum(q.byte_size), 0) from stored_object_deletions q
          where q.company_id = u.company_id and stored_object_deletion_kept(q.kind, q.object_key))`);
      await removeFill?.();
    }
  }, 180_000);

  /**
   * Takes a backup while a company deletion's teardown and an attachment removal commit, with the backup engine
   * `engine`. "javascript" (rows read as INSERTs): the backup is restored into a new database and served by a second
   * server. "copy" ("auto" with a transform, which reads rows with COPY): the archive is read, not restored, as
   * restoring it needs psql.
   */
  async function backupAcrossTeardown(engine: "javascript" | "copy") {
    // Company A's DELETE is held after its claim (30 bytes reserved), as above. A JavaScript backup is then stopped by a
    // lock on person_stop_receipts, which it reads after companies and kept_storage_usage and before
    // stored_object_deletions. While it waits, A's teardown finishes (its 30 bytes move from reserved to kept) and an
    // attachment removal keeps 20 more. A backup copied table by table would hold A's reservation and A's queued row
    // both. The restored database must hold the instance as it was at one moment, and a server started on it must check
    // the limit against that.
    const hold = `kept_storage_hold_${randomUUID().replaceAll("-", "")}`;
    const key = 1 + Math.floor(Math.random() * 2_000_000_000);
    const a = await company();
    const savedA = await savedResponse(a.companyId, 30);
    const other = await company();
    const issueId = await task(other.companyId);
    const response = await attachment(other.companyId, issueId, "saved_response", 20);
    const backupDir = await mkdtemp(join(home, "backup-"));
    const restoredName = `kept_storage_restored_${randomUUID().replaceAll("-", "")}`;
    const restoredUrl = Object.assign(new URL(database.connectionString), { pathname: `/${restoredName}` }).toString();
    const restoredHome = await mkdtemp(join(tmpdir(), "kept-storage-restored-"));
    let restoredServer: Awaited<ReturnType<typeof startServerProcess>> | undefined;
    let restoredDb: ReturnType<typeof createDb> | undefined;
    let release: () => void = () => undefined;
    let teardownHolder: Promise<unknown> | null = null;
    let deletion: Promise<{ status: number; body: Record<string, any> }> | null = null;
    const backupHolder = await db.$client.reserve();
    let held = true;
    let backup: Promise<{ backupFile: string }> | undefined;
    try {
      await db.execute(sql.raw(`create function ${hold}() returns trigger language plpgsql as $$ begin
          perform pg_advisory_xact_lock_shared(${key}); return new; end $$;
        create trigger ${hold} before update of lifecycle_operation on agents for each row
          when (new.company_id = '${a.companyId}' and new.lifecycle_state = 'terminating'
            and new.lifecycle_operation ->> 'leaseOwner' is not null
            and (new.lifecycle_operation ->> 'leaseOwner') is distinct from (old.lifecycle_operation ->> 'leaseOwner'))
          execute function ${hold}();`));
      const gate = new Promise<void>((resolve) => { release = resolve; });
      let taken: () => void = () => undefined;
      const lockTaken = new Promise<void>((resolve) => { taken = resolve; });
      teardownHolder = db.transaction(async (tx) => {
        await tx.execute(sql`select pg_advisory_xact_lock(${key})`);
        taken();
        await gate;
      });
      await lockTaken;
      let answer: { status: number; body: Record<string, any> } | null = null;
      deletion = server.api("DELETE", `/companies/${a.companyId}`).then((result) => (answer = result));
      await waitingOn(key, "company A's DELETE terminating its agent", () => answer);
      const before = await report();

      await backupHolder`begin`;
      await backupHolder`lock table person_stop_receipts in access exclusive mode`;
      // "auto" with a transform cannot use pg_dump, so it reads each table with COPY. The table it leaves out,
      // mcp_oauth_client_changes, is empty here.
      backup = runDatabaseBackup({
        connectionString: database.connectionString, backupDir, retention: { dailyDays: 1, weeklyWeeks: 1, monthlyMonths: 1 },
        ...(engine === "javascript" ? { backupEngine: "javascript" as const } : { backupEngine: "auto" as const, excludeTables: ["mcp_oauth_client_changes"] }),
      });
      const deadline = Date.now() + DEADLINE_MS;
      // The backup's own wait: its row count of person_stop_receipts, which it reads after companies and the usage row.
      // A COPY section counts the named table alone (FROM ONLY); an INSERT section counts it as before.
      const countQueries = ['SELECT count(*)::int AS n FROM "public"."person_stop_receipts"',
        'SELECT count(*)::int AS n FROM ONLY "public"."person_stop_receipts"'];
      for (;;) {
        // Read outside the holder's transaction: within one, pg_stat_activity keeps its first snapshot.
        const waiting = (await db.execute(sql`select a.query from pg_locks l join pg_stat_activity a on a.pid = l.pid
          where l.relation = 'person_stop_receipts'::regclass and not l.granted and a.datname = current_database()`) as unknown as
          Array<{ query: unknown }>)
          .map((row) => String(row.query));
        if (waiting.some((query) => countQueries.includes(query))) break;
        if (Date.now() > deadline) throw new Error("The backup did not wait at person_stop_receipts' row count by the deadline");
        await new Promise((resolve) => setTimeout(resolve, 50));
      }

      release();
      await teardownHolder;
      const finished = await deletion;
      expect(finished.status, JSON.stringify(finished.body)).toBe(200);
      const removed = await server.api("DELETE", `/attachments/${response.attachmentId}`);
      expect(removed.status, JSON.stringify(removed.body)).toBe(200);
      const after = await report();
      expect(after.keptBytes - before.keptBytes).toBe(50);
      expect(before.reservedByCompanyDeletions.bytes - after.reservedByCompanyDeletions.bytes).toBe(30);
      await backupHolder`commit`;
      backupHolder.release();
      held = false;

      const { backupFile } = await backup;
      if (engine === "copy") {
        // A COPY archive is restored with psql, which Boat does not have: its rows are read from the archive instead.
        // A's company row carries its 30-byte reservation, and the queue's rows hold neither A's object nor the
        // removal's: the instance as it was when the backup began.
        const archive = gunzipSync(await readFile(backupFile)).toString("utf8");
        // The rows of one table, or none: the backup leaves out a table that has no rows.
        const tableRows = (table: string) => {
          const start = archive.indexOf(`COPY "public"."${table}" (`);
          return start < 0 ? "" : archive.slice(start, archive.indexOf("\n\\.\n", start));
        };
        const companyRow = tableRows("companies").split("\n").find((line) => line.startsWith(`${a.companyId}\t`));
        expect(companyRow, "A's company row is in the archive").toBeDefined();
        expect(companyRow!.split("\t").filter((field) => /^\{"[0-9a-f-]{36}": 30\}$/.test(field))).toHaveLength(1);
        const queueRows = tableRows("stored_object_deletions");
        expect(queueRows.includes(savedA.objectKey)).toBe(false);
        expect(queueRows.includes(response.objectKey)).toBe(false);
        return;
      }
      await db.execute(sql.raw(`create database "${restoredName}" template template0`));
      await runDatabaseRestore({ connectionString: restoredUrl, backupFile });
      restoredDb = createDb(restoredUrl);
      // The instance as it was when the backup began: A claimed, with its 30 bytes reserved and none queued, and the
      // attachment not yet removed.
      const [restoredA] = await restoredDb.select({ reservations: companies.deletionReservations }).from(companies)
        .where(eq(companies.id, a.companyId));
      expect(Object.values(restoredA?.reservations ?? {}).map(Number)).toEqual([30]);
      expect(await restoredDb.select({ objectKey: storedObjectDeletions.objectKey }).from(storedObjectDeletions)
        .where(sql`${storedObjectDeletions.objectKey} in (${savedA.objectKey}, ${response.objectKey})`)).toEqual([]);

      await copyFile(join(home, "master.key"), join(restoredHome, "master.key"));
      restoredServer = await startServerProcess(restoredUrl, restoredHome, { PAPERCLIP_KEPT_STORAGE_LIMIT_BYTES: String(LIMIT) });
      const restoredReport = async () => {
        const read = await restoredServer!.api("GET", "/instance/kept-storage");
        expect(read.status, JSON.stringify(read.body)).toBe(200);
        expect(read.body.limitUsedBytes, "the restored server's usage against what the restored database keeps")
          .toBe(Number(read.body.keptBytes) + Number(read.body.reservedByCompanyDeletions?.bytes));
        return read.body;
      };
      const restored = await restoredReport();
      expect(restored.keptBytes).toBe(before.keptBytes);
      expect(restored.reservedByCompanyDeletions.bytes).toBe(before.reservedByCompanyDeletions.bytes);

      // No teardown of A runs on the restored instance. Its 30 bytes stay counted, as reserved, until a deletion of A
      // finishes. With the count past the limit by 5, deleting A again adds nothing beyond its own reservation (A's 30
      // bytes against its 30-byte entry), so it is admitted: it queues A's 30 bytes and clears the reservation, and the
      // count does not move.
      await restoredDb.insert(storedObjectDeletions).values({
        companyId: randomUUID(), kind: "saved_response", objectKey: `fixture/runner-api/${randomUUID()}.json`,
        byteSize: LIMIT + 5 - Number(restored.limitUsedBytes),
      });
      expect((await restoredReport()).limitUsedBytes).toBe(LIMIT + 5);
      const retried = await restoredServer.api("DELETE", `/companies/${a.companyId}`);
      expect(retried.status, JSON.stringify(retried.body)).toBe(200);
      expect(await restoredDb.select({ objectKey: storedObjectDeletions.objectKey, byteSize: storedObjectDeletions.byteSize })
        .from(storedObjectDeletions).where(eq(storedObjectDeletions.objectKey, savedA.objectKey))).toEqual([{ objectKey: savedA.objectKey, byteSize: 30 }]);
      const full = await restoredReport();
      expect(full.reservedByCompanyDeletions.bytes).toBe(before.reservedByCompanyDeletions.bytes - 30);
      expect(full.limitUsedBytes).toBe(LIMIT + 5);

      // Past the limit, a one-byte removal is refused.
      const restoredCompanyId = randomUUID();
      await restoredDb.insert(companies).values({ id: restoredCompanyId, name: "Kept storage", issuePrefix: `KR${restoredCompanyId.slice(0, 6).toUpperCase()}` });
      await restoredDb.insert(companyMemberships).values({
        companyId: restoredCompanyId, principalType: "user", principalId: "local-board", status: "active", membershipRole: "owner",
      });
      const created = await restoredServer.api("POST", `/companies/${restoredCompanyId}/issues`, { title: "Kept storage after restore" });
      expect(created.status, JSON.stringify(created.body)).toBe(201);
      const objectKey = `${restoredCompanyId}/runner-api/${randomUUID()}.json`;
      await mkdir(dirname(join(restoredHome, "storage", objectKey)), { recursive: true });
      await writeFile(join(restoredHome, "storage", objectKey), "x");
      const [asset] = await restoredDb.insert(assets).values({
        companyId: restoredCompanyId, provider: "local_disk", objectKey, contentType: "application/json", byteSize: 1, sha256: randomUUID(),
      }).returning();
      const [link] = await restoredDb.insert(issueAttachments).values({ companyId: restoredCompanyId, issueId: created.body.id, assetId: asset!.id }).returning();
      const refused = await restoredServer.api("DELETE", `/attachments/${link!.id}`);
      expect(refused.status, JSON.stringify(refused.body)).toBe(409);
      expect(refused.body).toMatchObject({ details: { code: "kept_storage_limit_reached", action: "attachment_removal", addingBytes: 1 } });
      expect((await restoredReport()).limitUsedBytes).toBe(LIMIT + 5);
    } finally {
      if (held) {
        await backupHolder`rollback`.catch(() => undefined);
        backupHolder.release();
      }
      release();
      await teardownHolder?.catch(() => undefined);
      await deletion?.catch(() => undefined);
      await backup?.catch(() => undefined);
      await restoredServer?.stop();
      await restoredDb?.$client.end();
      await db.execute(sql.raw(`drop trigger if exists ${hold} on agents; drop function if exists ${hold}();`));
      await db.execute(sql.raw(`drop database if exists "${restoredName}" with (force)`));
      await rm(restoredHome, { recursive: true, force: true });
      await rm(backupDir, { recursive: true, force: true });
    }
  }

  it("after restoring a JavaScript backup taken while a teardown and a removal committed, counts each byte once and checks the limit", async () => {
    await backupAcrossTeardown("javascript");
  }, 600_000);

  it("after a COPY backup taken while a teardown and a removal committed, holds in its archive the instance as the backup began", async () => {
    await backupAcrossTeardown("copy");
  }, 600_000);
  it("goes on with a COPY backup while DDL waits for a table the backup has counted", async () => {
    // The backup counts each table's rows, then reads them for its COPY section, both on its one session. A lock held
    // on verification (one row, no column default) stops it at that count; an ALTER-strength lock request on the same
    // table then queues behind the backup's. When the first lock is let go, the backup counts the rows, and the DDL waits
    // for the backup's transaction. Its read of those rows must not wait behind that DDL request: a session that had not
    // yet locked the table would, while the backup waited for it.
    const backupDir = await mkdtemp(join(home, "backup-"));
    const verificationId = randomUUID();
    await db.execute(sql`insert into verification (id, identifier, value, expires_at, created_at, updated_at)
      values (${verificationId}, 'kept-storage-backup', 'fixture', now() + interval '1 hour', now(), now())`);
    const holder = await db.$client.reserve();
    const ddl = await db.$client.reserve();
    let held = true;
    let ddlRequest: Promise<unknown> | undefined;
    let ddlPid: number | undefined;
    let backup: Promise<{ backupFile: string }> | undefined;
    const waiters = async () => (await db.execute(sql`select a.query, l.mode from pg_locks l join pg_stat_activity a on a.pid = l.pid
      where l.relation = 'verification'::regclass and not l.granted and a.datname = current_database()`) as unknown as
      Array<{ query: unknown; mode: unknown }>)
      .map((row) => `${String(row.mode)}: ${String(row.query)}`);
    const until = async (done: (queries: string[]) => boolean, what: string) => {
      const deadline = Date.now() + DEADLINE_MS;
      for (;;) {
        const queries = await waiters();
        if (done(queries)) return;
        if (Date.now() > deadline) throw new Error(`Not reached by the deadline: ${what}: ${JSON.stringify(queries)}`);
        await new Promise((resolve) => setTimeout(resolve, 50));
      }
    };
    try {
      await holder`begin`;
      await holder`lock table verification in access exclusive mode`;
      backup = runDatabaseBackup({
        connectionString: database.connectionString, backupDir, retention: { dailyDays: 1, weeklyWeeks: 1, monthlyMonths: 1 },
        backupEngine: "auto", excludeTables: ["mcp_oauth_client_changes"],
      });
      const countQuery = 'SELECT count(*)::int AS n FROM ONLY "public"."verification"';
      await until((queries) => queries.some((query) => query.endsWith(countQuery)), "the backup counting verification");
      ddlPid = Number((await ddl`select pg_backend_pid() as pid`)[0]?.pid);
      await ddl`begin`;
      ddlRequest = ddl`lock table verification in access exclusive mode`.execute();
      await until((queries) => queries.some((query) => query.startsWith("AccessExclusiveLock: lock table verification")),
        "the DDL lock request queued");
      await holder`commit`;
      holder.release();
      held = false;

      // The backup finishes: the DDL request, queued behind the backup's transaction, is granted once it commits.
      let settled = false;
      const finished = backup.then((result) => { settled = true; return result; });
      const deadline = Date.now() + DEADLINE_MS;
      while (!settled) {
        if (Date.now() > deadline) throw new Error(`The backup did not finish while DDL waited: ${JSON.stringify(await waiters())}`);
        await new Promise((resolve) => setTimeout(resolve, 50));
      }
      const { backupFile } = await finished;
      const archive = gunzipSync(await readFile(backupFile)).toString("utf8");
      expect(archive).toContain(`COPY "public"."verification" (`);
      expect(archive).toContain(verificationId);
    } finally {
      if (held) {
        await holder`rollback`.catch(() => undefined);
        holder.release();
      }
      // A DDL request still waiting (a backup that stalled behind it) is cancelled, so that both can end.
      if (ddlPid) await db.execute(sql`select pg_cancel_backend(${ddlPid})`);
      await ddlRequest?.catch(() => undefined);
      await ddl`rollback`.catch(() => undefined);
      ddl.release();
      await backup?.catch(() => undefined);
      await db.execute(sql`delete from verification where id = ${verificationId}`);
      await rm(backupDir, { recursive: true, force: true });
    }
  }, 180_000);

  it("finishes a COPY backup whose table ends in a row larger than the stream's buffer, and reads on", async () => {
    // A row of 100 KiB, more than a stream's 64 KiB buffer, is the last row of verification. The backup reads it for
    // that table's COPY section, then must go on to the next tables and commit within the deadline.
    const verificationId = randomUUID();
    const large = "x".repeat(100 * 1024);
    await db.execute(sql`insert into verification (id, identifier, value, expires_at, created_at, updated_at)
      values (${verificationId}, 'kept-storage-large-row', ${large}, now() + interval '1 hour', now(), now())`);
    const backupDir = await mkdtemp(join(tmpdir(), "kept-storage-large-row-"));
    try {
      let settled = false;
      let failure: unknown = null;
      const backup = runDatabaseBackup({
        connectionString: database.connectionString, backupDir, retention: { dailyDays: 1, weeklyWeeks: 1, monthlyMonths: 1 },
        backupEngine: "auto", excludeTables: ["mcp_oauth_client_changes"],
      }).then((result) => { settled = true; return result; }, (error: unknown) => { settled = true; failure = error; return null; });
      const deadline = Date.now() + DEADLINE_MS;
      while (!settled) {
        if (Date.now() > deadline) throw new Error("The backup did not finish after a large final COPY row");
        await new Promise((resolve) => setTimeout(resolve, 50));
      }
      expect(failure).toBeNull();
      const result = await backup;
      const archive = gunzipSync(await readFile(result!.backupFile)).toString("utf8");
      // The row is in verification's own COPY section, which ends at its terminator line.
      const start = archive.indexOf(`COPY "public"."verification" (`);
      expect(start).toBeGreaterThanOrEqual(0);
      const end = archive.indexOf("\n\\.\n", start);
      expect(end, "verification's COPY section ends with its terminator line").toBeGreaterThan(start);
      expect(archive.indexOf("\nCOPY ", start + 1) === -1 || archive.indexOf("\nCOPY ", start + 1) > end).toBe(true);
      const section = archive.slice(start, end);
      expect(section).toContain(`\n${verificationId}\tkept-storage-large-row\t${large}\t`);
      // The backup went on past the row: its last statement is the COMMIT written after every table and sequence.
      const statements = archive.split(/\n-- paperclip statement breakpoint [0-9a-f-]+\n/).map((part) => part.trim()).filter(Boolean);
      expect(statements.at(-1)).toBe("COMMIT;");
    } finally {
      await db.execute(sql`delete from verification where id = ${verificationId}`);
      await rm(backupDir, { recursive: true, force: true });
    }
  }, 180_000);

  it("reads every table of a COPY backup on its one database session", async () => {
    // The backup reaches the database through a relay in this test, which counts the connections it is asked for.
    // An auto backup with a transform must finish with verification's COPY section (one fixture row) in its archive,
    // having opened one connection: every table is counted and read in its one snapshot, on that session.
    const backupDir = await mkdtemp(join(tmpdir(), "kept-storage-one-session-"));
    const verificationId = randomUUID();
    await db.execute(sql`insert into verification (id, identifier, value, expires_at, created_at, updated_at)
      values (${verificationId}, 'kept-storage-one-session', 'fixture', now() + interval '1 hour', now(), now())`);
    const target = new URL(database.connectionString);
    const sockets = new Set<Socket>();
    let connections = 0;
    const relay = createNetServer((client) => {
      sockets.add(client);
      connections += 1;
      const upstream = createConnection({ host: target.hostname, port: Number(target.port) });
      sockets.add(upstream);
      client.pipe(upstream);
      upstream.pipe(client);
      const close = () => { client.destroy(); upstream.destroy(); };
      client.on("error", close).on("close", close);
      upstream.on("error", close).on("close", close);
    });
    await new Promise<void>((resolve) => relay.listen(0, "127.0.0.1", resolve));
    const relayed = new URL(database.connectionString);
    relayed.hostname = "127.0.0.1";
    relayed.port = String((relay.address() as AddressInfo).port);
    try {
      const { backupFile } = await runDatabaseBackup({
        connectionString: relayed.toString(), backupDir, retention: { dailyDays: 1, weeklyWeeks: 1, monthlyMonths: 1 },
        backupEngine: "auto", excludeTables: ["mcp_oauth_client_changes"],
      });
      const archive = gunzipSync(await readFile(backupFile)).toString("utf8");
      expect(connections, "connections the backup opened").toBe(1);
      expect(archive).toContain(`COPY "public"."verification" (`);
      expect(archive).toContain(verificationId);
    } finally {
      for (const socket of sockets) socket.destroy();
      await new Promise<void>((resolve) => relay.close(() => resolve()));
      await db.execute(sql`delete from verification where id = ${verificationId}`);
      await rm(backupDir, { recursive: true, force: true });
    }
  }, 180_000);

  it("writes a COPY section byte for byte as PostgreSQL's COPY TO writes the same rows", async () => {
    // A fixture table holds values COPY's text format must escape or spell out: a tab, a newline, a carriage return, a
    // backslash and the other control characters COPY escapes, a control character it does not, multibyte text, NULL,
    // bytes, an array, JSON, a time with its zone, a float and a number. The archive's section for that table must equal
    // what COPY TO writes for it, read on a session of the test's own, with no row committed in between. The backup's
    // connection string asks for the client encoding SJIS, in which the second byte of "ソ" is a backslash; the archive
    // is still UTF-8 and equal to the UTF-8 session's COPY TO.
    const backupDir = await mkdtemp(join(tmpdir(), "kept-storage-copy-text-"));
    await db.execute(sql.raw(`create table kept_storage_copy_text (
      id int primary key, label text, payload bytea, numbers int[], document jsonb, at timestamptz, ratio float8, amount numeric)`));
    try {
      await db.execute(sql.raw(String.raw`insert into kept_storage_copy_text values
        (1, E'tab\there\nnew line\rreturn back\\slash \b\f\x0b \x01 é 雪 ソn', '\x00ff5c09'::bytea, '{1,NULL,3}',
         '{"a": "b\\tc", "n": [1, 2]}', '2026-12-21 04:00:00.123456+00', 0.1, 12345.678900),
        (2, NULL, NULL, NULL, NULL, NULL, 'NaN', NULL),
        (3, '', '\x'::bytea, '{}', '[]', '-infinity', -0.000001, -1)`));
      const sjis = new URL(database.connectionString);
      sjis.searchParams.set("client_encoding", "SJIS");
      const { backupFile } = await runDatabaseBackup({
        connectionString: sjis.toString(), backupDir, retention: { dailyDays: 1, weeklyWeeks: 1, monthlyMonths: 1 },
        backupEngine: "auto", excludeTables: ["mcp_oauth_client_changes"],
      });
      const archive = gunzipSync(await readFile(backupFile));
      // The archive says it is UTF-8 before any of its data, so a restore whose connection asks for another client
      // encoding still reads it as UTF-8.
      const encoding = archive.indexOf(Buffer.from("SET client_encoding = 'UTF8';\n"));
      expect(encoding, "the archive's client encoding statement").toBeGreaterThanOrEqual(0);
      expect(encoding, "set before the first COPY section").toBeLessThan(archive.indexOf(Buffer.from("\nCOPY ")));
      const header = Buffer.from('COPY "public"."kept_storage_copy_text" ("id", "label", "payload", "numbers", "document", "at", "ratio", "amount") FROM stdin;\n');
      const start = archive.indexOf(header);
      expect(start, "the fixture table's COPY section").toBeGreaterThanOrEqual(0);
      // The section ends at its terminator line; the rows before it each end in a newline.
      const end = archive.indexOf(Buffer.from("\n\\.\n"), start + header.length);
      expect(end).toBeGreaterThan(start);
      const written = archive.subarray(start + header.length, end + 1);
      const reader = createDb(database.connectionString);
      try {
        const stream = await reader.$client
          .unsafe('COPY "public"."kept_storage_copy_text" ("id", "label", "payload", "numbers", "document", "at", "ratio", "amount") TO STDOUT')
          .readable();
        const chunks: Buffer[] = [];
        for await (const chunk of stream) chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(String(chunk)));
        const copied = Buffer.concat(chunks);
        expect(copied.length, "COPY TO wrote the three rows").toBeGreaterThan(0);
        expect(written.toString("latin1")).toBe(copied.toString("latin1"));
      } finally {
        await reader.$client.end();
      }
    } finally {
      await db.execute(sql.raw("drop table if exists kept_storage_copy_text"));
      await rm(backupDir, { recursive: true, force: true });
    }
  }, 180_000);

  it("fails a COPY backup whose session closes while a table's cursor waits, and keeps no archive", async () => {
    // verification holds more rows than one cursor batch, each of 200 KiB, so the backup is still writing the first
    // batch to its file when the connection's close arrives. The backup reaches the database through a relay in this
    // test. When the database has sent that batch and suspended the cursor, the relay passes the batch on and closes
    // the connection, as a dropped one would be closed. The backup must not take the batch for the whole table: it must
    // fail, naming the rows it read, leave no file and call no check before pruning.
    const backupDir = await mkdtemp(join(tmpdir(), "kept-storage-cursor-drop-"));
    const ids = Array.from({ length: 101 }, () => randomUUID());
    const value = "v".repeat(200 * 1024);
    for (const id of ids) {
      await db.execute(sql`insert into verification (id, identifier, value, expires_at, created_at, updated_at)
        values (${id}, 'kept-storage-cursor-drop', ${value}, now() + interval '1 hour', now(), now())`);
    }
    const target = new URL(database.connectionString);
    // The rows' query names its columns; the row count's does not.
    const cursorQuery = /SELECT "[^\0]*FROM (ONLY )?"public"\."verification"/;
    const portalSuspended = Buffer.from([0x73, 0, 0, 0, 4]);
    const sockets = new Set<Socket>();
    let dropped = false;
    const relay = createNetServer((client) => {
      sockets.add(client);
      const upstream = createConnection({ host: target.hostname, port: Number(target.port) });
      sockets.add(upstream);
      let sent = Buffer.alloc(0);
      let watching = false;
      client.on("data", (chunk: Buffer) => {
        if (!dropped && !watching) {
          sent = Buffer.concat([sent, chunk]).subarray(-4096);
          if (cursorQuery.test(sent.toString("latin1"))) watching = true;
        }
        upstream.write(chunk);
      });
      let received = Buffer.alloc(0);
      upstream.on("data", (chunk: Buffer) => {
        if (!watching || dropped) { client.write(chunk); return; }
        received = Buffer.concat([received, chunk]).subarray(-16);
        if (!received.includes(portalSuspended)) { client.write(chunk); return; }
        dropped = true;
        client.end(chunk, () => { client.destroy(); upstream.destroy(); });
      });
      const close = () => { client.destroy(); upstream.destroy(); };
      client.on("error", close).on("close", close);
      upstream.on("error", close).on("close", () => { if (!dropped) close(); });
    });
    await new Promise<void>((resolve) => relay.listen(0, "127.0.0.1", resolve));
    const relayed = new URL(database.connectionString);
    relayed.hostname = "127.0.0.1";
    relayed.port = String((relay.address() as AddressInfo).port);
    let verified = 0;
    try {
      let failure: unknown = null;
      try {
        await runDatabaseBackup({
          connectionString: relayed.toString(), backupDir, retention: { dailyDays: 1, weeklyWeeks: 1, monthlyMonths: 1 },
          backupEngine: "auto", excludeTables: ["mcp_oauth_client_changes"],
          verifyBeforePrune: async () => { verified += 1; },
        });
      } catch (error) {
        failure = error;
      }
      expect(dropped, "the relay closed the session after verification's first batch").toBe(true);
      expect(String(failure), "the backup failed at verification's rows").toMatch(/read \d+ of \d+ rows of public\.verification/);
      expect(verified, "no archive reached the check before pruning").toBe(0);
      expect(await readdir(backupDir), "no archive or partial file is left").toEqual([]);
    } finally {
      for (const socket of sockets) socket.destroy();
      await new Promise<void>((resolve) => relay.close(() => resolve()));
      await db.execute(sql`delete from verification where identifier = 'kept-storage-cursor-drop'`);
      await rm(backupDir, { recursive: true, force: true });
    }
  }, 180_000);

  it("reports the database's own error when a table's cursor fails on a live session", async () => {
    // verification holds 301 rows of 200 KiB, three cursor batches and one row. The backup reaches the database through
    // a relay. Once the first batch has passed, the relay stops reading the database's next batch, so the backend waits
    // to send it; the test then cancels that backend's statement (pg_cancel_backend) and lets the relay read on. The
    // backend acts on the cancel at its next row: the session stays open and the cursor fails with the cancellation. The backup must fail with that error, not one raised while closing the
    // cursor, leave no file and call no check before pruning.
    const backupDir = await mkdtemp(join(tmpdir(), "kept-storage-cursor-cancel-"));
    const value = "v".repeat(200 * 1024);
    for (let i = 0; i < 301; i++) {
      await db.execute(sql`insert into verification (id, identifier, value, expires_at, created_at, updated_at)
        values (${randomUUID()}, 'kept-storage-cursor-cancel', ${value}, now() + interval '1 hour', now(), now())`);
    }
    const target = new URL(database.connectionString);
    const cursorQuery = /SELECT "[^\0]*FROM (ONLY )?"public"\."verification"/;
    const portalSuspended = Buffer.from([0x73, 0, 0, 0, 4]);
    const sockets = new Set<Socket>();
    let stalled: (() => void) | null = null;
    const relay = createNetServer((client) => {
      sockets.add(client);
      const upstream = createConnection({ host: target.hostname, port: Number(target.port) });
      sockets.add(upstream);
      let sent = Buffer.alloc(0);
      let watching = false;
      let firstBatchPassed = false;
      client.on("data", (chunk: Buffer) => {
        if (!watching) {
          sent = Buffer.concat([sent, chunk]).subarray(-4096);
          if (cursorQuery.test(sent.toString("latin1"))) watching = true;
        }
        upstream.write(chunk);
      });
      let received = Buffer.alloc(0);
      upstream.on("data", (chunk: Buffer) => {
        if (watching && !firstBatchPassed) {
          received = Buffer.concat([received, chunk]).subarray(-16);
          if (received.includes(portalSuspended)) firstBatchPassed = true;
        } else if (watching && firstBatchPassed && !stalled) {
          // The next batch: hold it and stop reading until the test has cancelled the statement.
          upstream.pause();
          stalled = () => { client.write(chunk); upstream.resume(); };
          return;
        }
        client.write(chunk);
      });
      const close = () => { client.destroy(); upstream.destroy(); };
      client.on("error", close).on("close", close);
      upstream.on("error", close).on("close", close);
    });
    await new Promise<void>((resolve) => relay.listen(0, "127.0.0.1", resolve));
    const relayed = new URL(database.connectionString);
    relayed.hostname = "127.0.0.1";
    relayed.port = String((relay.address() as AddressInfo).port);
    const applicationName = `kept-storage-cursor-cancel-${randomUUID()}`;
    relayed.searchParams.set("application_name", applicationName);
    let verified = 0;
    try {
      let settled = false;
      let failure: unknown = null;
      const backup = runDatabaseBackup({
        connectionString: relayed.toString(), backupDir, retention: { dailyDays: 1, weeklyWeeks: 1, monthlyMonths: 1 },
        backupEngine: "auto", excludeTables: ["mcp_oauth_client_changes"],
        verifyBeforePrune: async () => { verified += 1; },
      }).then(() => { settled = true; }, (error: unknown) => { settled = true; failure = error; });
      const deadline = Date.now() + DEADLINE_MS;
      while (!stalled) {
        if (settled) throw new Error(`The backup settled before its cursor's second batch: ${String(failure)}`);
        if (Date.now() > deadline) throw new Error("The relay did not hold the cursor's second batch by the deadline");
        await new Promise((resolve) => setTimeout(resolve, 50));
      }
      // Only this backup's own session is signalled: it is found by the application name its connection string
      // carries, in this test's database, and must be the one running verification's cursor.
      const sessions = await db.execute(sql`select pid, state, query from pg_stat_activity
        where datname = current_database() and application_name = ${applicationName}`) as unknown as
        Array<{ pid: unknown; state: unknown; query: unknown }>;
      expect(sessions.length, "the backup's own sessions").toBe(1);
      expect(String(sessions[0]!.state)).toBe("active");
      expect(String(sessions[0]!.query)).toMatch(/^SELECT ".*FROM (ONLY )?"public"\."verification"/);
      const [cancelled] = await db.execute(sql`select pg_cancel_backend(${Number(sessions[0]!.pid)}) as cancelled`) as unknown as
        Array<{ cancelled: unknown }>;
      expect(cancelled?.cancelled, "the backup's cursor statement was cancelled").toBe(true);
      (stalled as () => void)();
      while (!settled) {
        if (Date.now() > deadline) throw new Error("The backup did not settle after its cursor was cancelled");
        await new Promise((resolve) => setTimeout(resolve, 50));
      }
      await backup;
      expect(String(failure), "the backup reports the cancellation").toMatch(/canceling statement due to user request/);
      expect(verified, "no archive reached the check before pruning").toBe(0);
      expect(await readdir(backupDir), "no archive or partial file is left").toEqual([]);
    } finally {
      for (const socket of sockets) socket.destroy();
      await new Promise<void>((resolve) => relay.close(() => resolve()));
      await db.execute(sql`delete from verification where identifier = 'kept-storage-cursor-cancel'`);
      await rm(backupDir, { recursive: true, force: true });
    }
  }, 180_000);

  it("stops a COPY backup that meets a partitioned table, and keeps no archive", async () => {
    // A fixture table has two partitions with one row each. Its own COPY section would hold none of them, so the backup
    // must fail with an error that names the tables, leave no file and call no check before pruning.
    const backupDir = await mkdtemp(join(tmpdir(), "kept-storage-copy-partitioned-"));
    let verified = 0;
    try {
      await db.execute(sql.raw("create table kept_storage_copy_partitioned (id int not null, label text) partition by range (id)"));
      await db.execute(sql.raw("create table kept_storage_copy_partition_a partition of kept_storage_copy_partitioned for values from (0) to (10)"));
      await db.execute(sql.raw("create table kept_storage_copy_partition_b partition of kept_storage_copy_partitioned for values from (10) to (20)"));
      await db.execute(sql.raw("insert into kept_storage_copy_partitioned values (1, 'a'), (11, 'b')"));
      await expect(runDatabaseBackup({
        connectionString: database.connectionString, backupDir, retention: { dailyDays: 1, weeklyWeeks: 1, monthlyMonths: 1 },
        backupEngine: "auto", excludeTables: ["mcp_oauth_client_changes"],
        verifyBeforePrune: async () => { verified += 1; },
      })).rejects.toThrow("cannot copy partitioned or inherited tables whole (public.kept_storage_copy_partition_a, " +
        "public.kept_storage_copy_partition_b, public.kept_storage_copy_partitioned)");
      expect(verified, "no archive reached the check before pruning").toBe(0);
      expect(await readdir(backupDir), "no archive or partial file is left").toEqual([]);
    } finally {
      await db.execute(sql.raw("drop table if exists kept_storage_copy_partitioned cascade"));
      await rm(backupDir, { recursive: true, force: true });
    }
  }, 180_000);

  it("stops a COPY backup that meets an inherited table, and takes it once the tables are excluded", async () => {
    // A fixture parent table has one inheriting table, which holds the only row. The parent's own COPY section would hold
    // no row and the archive would not say the two belong together, so the backup must fail with an error that names
    // them, also when only the inheriting table is excluded. With both excluded it must finish, without that row.
    const backupDir = await mkdtemp(join(tmpdir(), "kept-storage-copy-inherited-"));
    const marker = `inherited-${randomUUID()}`;
    let verified = 0;
    const backup = (excluded: string[]) => runDatabaseBackup({
      connectionString: database.connectionString, backupDir, retention: { dailyDays: 1, weeklyWeeks: 1, monthlyMonths: 1 },
      backupEngine: "auto", excludeTables: ["mcp_oauth_client_changes", ...excluded],
      verifyBeforePrune: async () => { verified += 1; },
    });
    try {
      await db.execute(sql.raw("create table kept_storage_copy_parent (label text)"));
      await db.execute(sql.raw("create table kept_storage_copy_child () inherits (kept_storage_copy_parent)"));
      await db.execute(sql`insert into kept_storage_copy_child (label) values (${marker})`);
      await expect(backup([])).rejects.toThrow(
        "cannot copy partitioned or inherited tables whole (public.kept_storage_copy_child, public.kept_storage_copy_parent)");
      await expect(backup(["kept_storage_copy_child"])).rejects.toThrow(
        "cannot copy partitioned or inherited tables whole (public.kept_storage_copy_parent)");
      expect(verified, "no archive reached the check before pruning").toBe(0);
      expect(await readdir(backupDir), "no archive or partial file is left").toEqual([]);
      const { backupFile } = await backup(["kept_storage_copy_child", "kept_storage_copy_parent"]);
      const archive = gunzipSync(await readFile(backupFile)).toString("utf8");
      expect(archive.includes(marker), "the excluded table's row is in the archive").toBe(false);
    } finally {
      await db.execute(sql.raw("drop table if exists kept_storage_copy_parent cascade"));
      await rm(backupDir, { recursive: true, force: true });
    }
  }, 180_000);

  it("stops a backup that writes rows as INSERTs when it meets partitioned or inherited tables", async () => {
    // INSERT rows of a parent are read with its children's rows, which the children's own sections hold too, so a
    // restore would have them twice. The JavaScript engine must stop with the same error as a COPY backup, and so must
    // a backup that writes only the parent as INSERTs, for a nullified column. With the tables excluded it must finish.
    const backupDir = await mkdtemp(join(tmpdir(), "kept-storage-insert-related-"));
    const marker = `insert-related-${randomUUID()}`;
    let verified = 0;
    const backup = (options: Pick<Parameters<typeof runDatabaseBackup>[0], "backupEngine" | "excludeTables" | "nullifyColumns">) =>
      runDatabaseBackup({
        connectionString: database.connectionString, backupDir, retention: { dailyDays: 1, weeklyWeeks: 1, monthlyMonths: 1 },
        verifyBeforePrune: async () => { verified += 1; }, ...options,
      });
    const tables = ["kept_storage_insert_child", "kept_storage_insert_parent", "kept_storage_insert_partition", "kept_storage_insert_partitioned"];
    try {
      await db.execute(sql.raw("create table kept_storage_insert_parent (label text)"));
      await db.execute(sql.raw("create table kept_storage_insert_child () inherits (kept_storage_insert_parent)"));
      await db.execute(sql.raw("create table kept_storage_insert_partitioned (label text) partition by list (label)"));
      await db.execute(sql.raw("create table kept_storage_insert_partition partition of kept_storage_insert_partitioned default"));
      await db.execute(sql`insert into kept_storage_insert_child (label) values (${marker})`);
      await db.execute(sql`insert into kept_storage_insert_partitioned (label) values (${marker})`);
      await expect(backup({ backupEngine: "javascript" })).rejects.toThrow(
        `cannot copy partitioned or inherited tables whole (${tables.map((table) => `public.${table}`).join(", ")})`);
      await expect(backup({
        backupEngine: "auto", excludeTables: tables.filter((table) => table !== "kept_storage_insert_parent"),
        nullifyColumns: { kept_storage_insert_parent: ["label"] },
      })).rejects.toThrow("cannot copy partitioned or inherited tables whole (public.kept_storage_insert_parent)");
      expect(verified, "no archive reached the check before pruning").toBe(0);
      expect(await readdir(backupDir), "no archive or partial file is left").toEqual([]);
      const { backupFile } = await backup({ backupEngine: "javascript", excludeTables: tables });
      const archive = gunzipSync(await readFile(backupFile)).toString("utf8");
      expect(archive.includes(marker), "an excluded table's row is in the archive").toBe(false);
    } finally {
      await db.execute(sql.raw("drop table if exists kept_storage_insert_parent, kept_storage_insert_partitioned cascade"));
      await rm(backupDir, { recursive: true, force: true });
    }
  }, 180_000);

  it("returns from a manual backup whose connection outlived its lifetime and then dropped, and takes the next one", async () => {
    // A second server runs on a database of its own (a second embedded PostgreSQL, migrated), with a connection string that asks the driver for a one-second
    // connection lifetime (its max_lifetime option). Its manual backup (POST /api/instance/database-backups) is stopped
    // by a lock this test holds on verification, at that table's row count. Once the backup's session is older than its
    // lifetime, the session is ended, as a dropped connection would be. The failed request must be answered within the
    // deadline, and the same server, which runs one backup at a time, must then take the next request.
    const lifetimeHome = await mkdtemp(join(tmpdir(), "kept-storage-lifetime-"));
    await writeFile(join(lifetimeHome, "master.key"), randomBytes(32).toString("hex"), { mode: 0o600 });
    let lifetimeDatabase: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
    let lifetimeServer: Awaited<ReturnType<typeof startServerProcess>> | null = null;
    let lifetimeDb: ReturnType<typeof createDb> | null = null;
    let holder: Awaited<ReturnType<ReturnType<typeof createDb>["$client"]["reserve"]>> | null = null;
    let held = false;
    let first: Promise<unknown> | undefined;
    try {
      lifetimeDatabase = await startEmbeddedPostgresTestDatabase("paperclip-kept-storage-lifetime-");
      const url = new URL(lifetimeDatabase.connectionString);
      url.searchParams.set("max_lifetime", "1");
      lifetimeServer = await startServerProcess(url.toString(), lifetimeHome, {});
      lifetimeDb = createDb(lifetimeDatabase.connectionString);
      holder = await lifetimeDb.$client.reserve();
      await holder`begin`;
      await holder`lock table verification in access exclusive mode`;
      held = true;
      let answer: { status: number; body: Record<string, any> } | null = null;
      // A request that fails without an answer (the server gone) counts as answered with status 0.
      first = lifetimeServer.api("POST", "/instance/database-backups").then((response) => (answer = response),
        (error: unknown) => (answer = { status: 0, body: { error: String(error) } }));
      // The backup's own session, waiting on verification at its row count, read from pg_stat_activity and pg_locks.
      const countQuery = 'SELECT count(*)::int AS n FROM "public"."verification"';
      const backupSession = async () => (await lifetimeDb!.execute(sql`select a.pid, a.query,
          extract(epoch from now() - a.backend_start)::float8 as age
        from pg_locks l join pg_stat_activity a on a.pid = l.pid
        where l.relation = 'verification'::regclass and not l.granted and a.datname = current_database()`) as unknown as
        Array<{ pid: unknown; query: unknown; age: unknown }>).filter((row) => String(row.query).endsWith(countQuery));
      const deadline = Date.now() + DEADLINE_MS;
      let pid: number | undefined;
      for (;;) {
        const [session] = await backupSession();
        if (answer) throw new Error(`The backup was answered before it reached verification: ${JSON.stringify(answer)}`);
        // Past its one-second lifetime, with half a second to spare, and still in the backup's transaction.
        if (session && Number(session.age) > 1.5) { pid = Number(session.pid); break; }
        if (Date.now() > deadline) throw new Error("Not reached by the deadline: the backup's session waiting on verification past its lifetime");
        await new Promise((resolve) => setTimeout(resolve, 50));
      }
      const [ended] = await lifetimeDb.execute(sql`select pg_terminate_backend(${pid}) as ended`) as unknown as Array<{ ended: unknown }>;
      expect(ended?.ended).toBe(true);
      const answeredBy = Date.now() + 30_000;
      while (!answer) {
        if (Date.now() > answeredBy) throw new Error("The backup was not answered after its connection dropped");
        await new Promise((resolve) => setTimeout(resolve, 50));
      }
      expect((answer as { status: number }).status, "the backup whose connection dropped fails").toBeGreaterThanOrEqual(500);

      await holder`commit`;
      held = false;
      const next = await lifetimeServer.api("POST", "/instance/database-backups");
      expect(next.status, JSON.stringify(next.body)).toBe(201);
      expect(next.body.backupFile, "the same server takes the next backup").toBeTruthy();
      expect((await stat(next.body.backupFile)).size).toBeGreaterThan(0);
    } finally {
      if (held && holder) await holder`rollback`.catch(() => undefined);
      holder?.release();
      await lifetimeServer?.stop();
      await first?.catch(() => undefined);
      await lifetimeDb?.$client.end();
      await lifetimeDatabase?.cleanup();
      await rm(lifetimeHome, { recursive: true, force: true });
    }
  }, 420_000);
});
