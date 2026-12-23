import { execFileSync } from "node:child_process";
import { mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import net from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { gunzipSync } from "node:zlib";
import postgres from "postgres";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { runDatabaseBackup, type RunDatabaseBackupOptions } from "./backup-lib.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./test-embedded-postgres.js";

// Fork: a database that goes away without closing the connection. The backup must end, leave no half of an archive behind and
// let the next one through.
const support = await getEmbeddedPostgresTestSupport();
const realPgDump = process.env.PAPERCLIP_PG_DUMP_PATH ?? "pg_dump";
const hasPgDump = (() => { try { return /\) 18\./.test(execFileSync(realPgDump, ["--version"], { encoding: "utf8" })); } catch { return false; } })();

describe.skipIf(!support.supported)("a backup of a database that falls silent", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let root: string;
  const previous = process.env.PAPERCLIP_PG_DUMP_PATH;
  const proxies: net.Server[] = [];
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("silent-backup-");
    const sql = postgres(temporary.connectionString, { max: 1, onnotice: () => {} });
    await sql.unsafe("create table public.many_rows (id int primary key, words text, secret text)");
    await sql.unsafe("insert into public.many_rows select n, repeat(md5(n::text), 20), 'hidden' from generate_series(1, 60000) as n");
    await sql.end({ timeout: 5 });
    root = mkdtempSync(path.join(tmpdir(), "silent-backup-files-"));
  }, 90_000);
  afterEach(() => {
    if (previous === undefined) delete process.env.PAPERCLIP_PG_DUMP_PATH; else process.env.PAPERCLIP_PG_DUMP_PATH = previous;
    for (const proxy of proxies.splice(0)) proxy.close();
  });
  afterAll(async () => { await temporary?.cleanup(); if (root) rmSync(root, { recursive: true, force: true }); });

  const folder = () => mkdtempSync(path.join(root, "run-"));
  const backup = (backupDir: string, options: Partial<RunDatabaseBackupOptions> = {}) => runDatabaseBackup({ connectionString: temporary.connectionString,
    backupDir, retention: { dailyDays: 7, weeklyWeeks: 4, monthlyMonths: 1 }, ...options });
  function pretendPgDump(script: string) {
    const file = path.join(folder(), "pg_dump");
    writeFileSync(file, `#!/bin/bash\necho $$ > "${file}.pid"\n${script}\n`, { mode: 0o700 });
    process.env.PAPERCLIP_PG_DUMP_PATH = file;
    return { running: () => { try { process.kill(Number(readFileSync(`${file}.pid`, "utf8")), 0); return true; } catch { return false; } } };
  }
  /** Passes on this many bytes from the server. Then it either says nothing more or cuts the connection hard. */
  async function through(bytes: number, then: "silence" | "cut") {
    const target = new URL(temporary.connectionString), port = Number(target.port), host = target.hostname;
    let seen = 0, over = false;
    const proxy = net.createServer(client => {
      const server = net.connect(port, host);
      client.on("data", data => { if (!over) server.write(data); });
      server.on("data", data => {
        if (over) return;
        if ((seen += data.length) > bytes) { over = true; if (then === "cut") client.resetAndDestroy(); return; }
        if (!client.write(data)) { server.pause(); client.once("drain", () => server.resume()); }
      });
      for (const socket of [client, server]) socket.on("error", () => undefined);
      client.on("close", () => server.destroy());
    });
    proxies.push(proxy);
    await new Promise<void>(resolve => proxy.listen(0, "127.0.0.1", resolve));
    target.hostname = "127.0.0.1";
    target.port = String((proxy.address() as net.AddressInfo).port);
    return { connectionString: target.toString(), over: () => over };
  }

  it("ends pg_dump, leaves no file, and the next backup works", async () => {
    const dir = folder(), child = pretendPgDump("echo 'SELECT 1;'\nexec sleep 600");
    await expect(backup(dir, { backupEngine: "pg_dump", silenceTimeoutSeconds: 1 })).rejects.toThrow("sent nothing for 1 s; the backup was given up");
    expect(readdirSync(dir)).toEqual([]);
    await expect.poll(child.running, { timeout: 5_000 }).toBe(false);
    pretendPgDump("echo 'SELECT 2;'");
    const { backupFile } = await backup(dir, { backupEngine: "pg_dump", silenceTimeoutSeconds: 1 });
    expect(gunzipSync(readFileSync(backupFile)).toString()).toBe("SELECT 2;\n");
  }, 60_000);

  it("ends a pg_dump that does not listen to the first signal", async () => {
    const child = pretendPgDump("trap '' TERM\nwhile true; do sleep 1; done");
    await expect(backup(folder(), { backupEngine: "pg_dump", silenceTimeoutSeconds: 1 })).rejects.toThrow("sent nothing");
    expect(child.running()).toBe(false);
  }, 60_000);

  it("names the silence as the cause every time, and is only done when that pg_dump is gone", async () => {
    for (let round = 0; round < 6; round++) {
      const child = pretendPgDump("trap 'sleep 0.4; exit 143' TERM\necho '-- begun'\nwhile true; do sleep 0.05; done");
      await expect(backup(folder(), { backupEngine: "pg_dump", silenceTimeoutSeconds: 1 }), `round ${round}`).rejects.toThrow("sent nothing for 1 s");
      expect(child.running(), `round ${round}`).toBe(false);
    }
  }, 60_000);

  it("takes a limit longer than a timer can be as a long one", async () => {
    pretendPgDump("sleep 0.3; echo '-- whole'");
    const { backupFile } = await backup(folder(), { backupEngine: "pg_dump", silenceTimeoutSeconds: 10_000_000 });
    expect(gunzipSync(readFileSync(backupFile)).toString()).toBe("-- whole\n");
  }, 60_000);

  it("lets a slow pg_dump finish that keeps sending", async () => {
    pretendPgDump("for n in 1 2 3 4 5; do echo \"SELECT $n;\"; sleep 0.6; done");
    const { backupFile } = await backup(folder(), { backupEngine: "pg_dump", silenceTimeoutSeconds: 2 });
    expect(gunzipSync(readFileSync(backupFile)).toString().split("\n")).toHaveLength(6);
  }, 60_000);

  it("falls back to its own engine as after any other fault of pg_dump", async () => {
    const dir = folder();
    pretendPgDump("exec sleep 600");
    const { backupFile } = await backup(dir, { silenceTimeoutSeconds: 1 });
    expect(gunzipSync(readFileSync(backupFile)).toString().match(/^INSERT INTO "public"\."many_rows"/gm)).toHaveLength(60_000);
    expect(readdirSync(dir)).toHaveLength(1);
  }, 120_000);

  it.skipIf(!hasPgDump)("ends the real pg_dump when its server says nothing more", async () => {
    const dir = folder(), { connectionString, over } = await through(8_000_000, "silence");
    await expect(backup(dir, { connectionString, backupEngine: "pg_dump", silenceTimeoutSeconds: 2 })).rejects.toThrow("sent nothing for 2 s");
    expect(over()).toBe(true);
    expect(readdirSync(dir)).toEqual([]);
  }, 60_000);

  it.each(["javascript", "auto"] as const)("ends when the connection is cut hard while a table is read (%s)", async (backupEngine) => {
    const dir = folder(), { connectionString, over } = await through(8_000_000, "cut");
    // A column that is left out makes "auto" copy the tables itself.
    await expect(backup(dir, { connectionString, backupEngine,
      ...(backupEngine === "auto" ? { nullifyColumns: { many_rows: ["secret"] } } : {}) })).rejects.toThrow();
    expect(over()).toBe(true);
    expect(readdirSync(dir)).toEqual([]);
  }, 40_000);
});
