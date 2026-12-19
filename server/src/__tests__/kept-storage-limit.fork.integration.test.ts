import { spawn, type ChildProcess } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { watch } from "node:fs";
import { mkdir, mkdtemp, rm, stat, writeFile } from "node:fs/promises";
import { createServer as createNetServer, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, assets, companies, companyMemberships, createDb, issueAttachments, issues, runnerApiResponseReservations, storedObjectDeletions,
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
  let exited: { code: number | null; signal: NodeJS.Signals | null } | null = null;
  const exit = new Promise<void>((resolve) => child.once("exit", (code, signal) => { exited = { code, signal }; resolve(); }));
  // Resolves on the server's own startup line; fails if it exits first or the deadline passes.
  await new Promise<void>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`Server did not start by the deadline:\n${output.slice(-60).join("\n")}`)), 180_000);
    void exit.then(() => { clearTimeout(timer); reject(new Error(`Server exited (${JSON.stringify(exited)}):\n${output.slice(-60).join("\n")}`)); });
    for (const stream of [child.stdout!, child.stderr!]) {
      createInterface({ input: stream }).on("line", (text) => {
        let msg = text;
        try { msg = String((JSON.parse(text) as { msg?: unknown }).msg ?? ""); } catch { /* a plain line */ }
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
    async stop() {
      if (exited) return;
      child.kill("SIGTERM");
      await exit;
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
    expect(after).toMatchObject({ connectionContentDeletion: "off", limitBytes: LIMIT, limitFrom: "setting" });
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
    expect(key.status, JSON.stringify(key.body)).toBe(201);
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

  it("removes an attachment that is a saved response, and keeps it stored and counted", async () => {
    const before = await countBefore();
    const { companyId } = await company();
    const issueId = await task(companyId);
    const response = await attachment(companyId, issueId, "saved_response", 20);

    const removed = await server.api("DELETE", `/attachments/${response.attachmentId}`);
    expect(removed.status, JSON.stringify(removed.body)).toBe(200);
    expect(await exists(response.objectKey)).toBe(true);
    expect(await keptQueued(companyId)).toEqual([{ kind: "saved_response", objectKey: response.objectKey, byteSize: 20 }]);
    expect((await report()).keptBytes - before.keptBytes).toBe(20);
  }, 120_000);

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

      // A company with no run history whose saved response is 20 bytes: refused before it is archived.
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
    // a trigger on the company's archive writes them, in the claim's own transaction after the check, standing for
    // bytes no check accounted for. The teardown must still finish, not refuse a company already archived.
    const removeFill = await keepUpTo(LIMIT - 20);
    const { companyId, agent } = await company();
    const saved = await savedResponse(companyId, 10);
    const between = `fixture/runner-api/${randomUUID()}.json`;
    await db.execute(sql.raw(`create function kept_storage_between() returns trigger language plpgsql as $$ begin
        insert into stored_object_deletions (company_id, kind, object_key, byte_size) values (gen_random_uuid(), 'saved_response', '${between}', 20);
        return new; end $$;
      create trigger kept_storage_between after update of status on companies for each row
        when (new.id = '${companyId}' and new.status = 'archived' and old.status is distinct from 'archived') execute function kept_storage_between();`));
    try {
      const removed = await server.api("DELETE", `/companies/${companyId}`);
      expect(removed.status, JSON.stringify(removed.body)).toBe(200);
      expect((await db.select().from(companies).where(eq(companies.id, companyId)))).toEqual([]);
      expect((await db.select().from(agents).where(eq(agents.id, agent.id)))).toEqual([]);
      expect(await exists(saved.objectKey)).toBe(true);
      expect(await keptQueued(companyId)).toEqual([{ kind: "saved_response", objectKey: saved.objectKey, byteSize: 10 }]);
      // Over the limit by the bytes that committed in between; the report shows the real total.
      expect((await report()).keptBytes).toBe(LIMIT + 10);
    } finally {
      await db.execute(sql.raw("drop trigger if exists kept_storage_between on companies; drop function if exists kept_storage_between();"));
      await db.delete(storedObjectDeletions).where(eq(storedObjectDeletions.objectKey, between));
      await removeFill();
    }
  }, 120_000);
  it("holds the bytes of a claimed company deletion until its teardown, so a second claim cannot spend them too", async () => {
    // Company A's teardown fails after its claim (a fault injected on its queue insert), the way a teardown can stop
    // and leave the company archived for a retry. Its 30 bytes stay reserved against the limit until it is torn down.
    const a = await company();
    const savedA = await savedResponse(a.companyId, 30);
    await db.execute(sql.raw(`create function kept_storage_fail_teardown() returns trigger language plpgsql as $$ begin
        raise exception 'fixture: teardown stopped'; end $$;
      create trigger kept_storage_fail_teardown before insert on stored_object_deletions for each row
        when (new.company_id = '${a.companyId}') execute function kept_storage_fail_teardown();`));
    const before = await report();
    let removeFill: (() => Promise<unknown>) | null = null;
    try {
      const stopped = await server.api("DELETE", `/companies/${a.companyId}`);
      expect(stopped.status, JSON.stringify(stopped.body)).toBe(500);
      expect((await db.select().from(companies).where(eq(companies.id, a.companyId)))[0]?.status).toBe("archived");
      expect(await keptQueued(a.companyId)).toEqual([]);

      // Company B's 25 bytes would fit next to what is queued (LIMIT - 40), but not next to what is queued and
      // reserved (LIMIT - 40 + 30).
      removeFill = await keepUpTo(LIMIT - 40, "queued");
      const b = await company();
      const savedB = await savedResponse(b.companyId, 25);
      const refused = await server.api("DELETE", `/companies/${b.companyId}`);
      expect(refused.status, JSON.stringify(refused.body)).toBe(409);
      expect(refused.body).toMatchObject({ details: { code: "kept_storage_limit_reached", action: "company_deletion",
        addingBytes: 25, addingRows: 1 } });
      expect((await db.select().from(companies).where(eq(companies.id, b.companyId)))[0]?.status).toBe("active");
      expect(await exists(savedB.objectKey)).toBe(true);

      // The report shows the reservation, apart from what is queued.
      const reserved = await report();
      expect(reserved.reservedByCompanyDeletions.bytes - before.reservedByCompanyDeletions.bytes).toBe(30);
      expect(reserved.keptBytes).toBe(LIMIT - 40);
      expect(reserved.limitUsedBytes).toBe(LIMIT - 10);
    } finally {
      await db.execute(sql.raw("drop trigger if exists kept_storage_fail_teardown on stored_object_deletions; drop function if exists kept_storage_fail_teardown();"));
    }
    try {
      // The retry of A replaces its own reservation; its teardown queues the 30 bytes and the reservation goes with the company row.
      const retried = await server.api("DELETE", `/companies/${a.companyId}`);
      expect(retried.status, JSON.stringify(retried.body)).toBe(200);
      expect(await keptQueued(a.companyId)).toEqual([{ kind: "saved_response", objectKey: savedA.objectKey, byteSize: 30 }]);
      expect(await exists(savedA.objectKey)).toBe(true);
      const after = await report();
      expect(after.reservedByCompanyDeletions.bytes).toBe(before.reservedByCompanyDeletions.bytes);
      expect(after.keptBytes).toBe(LIMIT - 10);
      expect(after.limitUsedBytes).toBe(LIMIT - 10);
    } finally {
      await removeFill?.();
    }
  }, 120_000);
});
