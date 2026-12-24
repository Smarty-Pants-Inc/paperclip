import { spawn } from "node:child_process";
import { mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { gunzipSync } from "node:zlib";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./test-embedded-postgres.js";

// Fork: the built-in engine makes a weaker backup than pg_dump. It takes over only after a second try with pg_dump, and says so.
// The backup runs as a process of its own, as an operator runs it: its output, its exit and the files it leaves are read.
const support = await getEmbeddedPostgresTestSupport();
const command = fileURLToPath(new URL("./backup.ts", import.meta.url));
const OLD = "paperclip-20200101-000000.sql.gz";

describe.skipIf(!support.supported)("the engine of a backup", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let root: string;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("backup-engine-");
    root = mkdtempSync(path.join(tmpdir(), "backup-engine-files-"));
  }, 90_000);
  afterAll(async () => { await temporary?.cleanup(); if (root) rmSync(root, { recursive: true, force: true }); });

  /** Runs the backup with this stand-in for pg_dump. `fileLimitKb` keeps the process from writing longer files, as a full disk would. */
  async function backup(script: string | null, fileLimitKb?: number) {
    const folder = mkdtempSync(path.join(root, "run-")), backups = path.join(folder, "backups"), instance = path.join(folder, "home", "instances", "default");
    const dump = path.join(folder, "pg_dump"), count = path.join(folder, "count");
    mkdirSync(backups);
    mkdirSync(instance, { recursive: true });
    writeFileSync(path.join(backups, OLD), "an older backup");
    writeFileSync(count, "");
    writeFileSync(path.join(instance, "config.json"), JSON.stringify({ database: { backup: { dir: backups, retentionDays: 1 } } }));
    if (script !== null) writeFileSync(dump, `#!/bin/bash\necho $$ >> "${count}"\ntry=$(wc -l < "${count}")\n${script}\n`, { mode: 0o700 });
    const run = `${fileLimitKb ? `ulimit -f ${fileLimitKb}; trap '' XFSZ; ` : ""}exec "$0" --import tsx "$1"`;
    const child = spawn("bash", ["-c", run, process.execPath, command], { cwd: path.dirname(path.dirname(command)),
      env: { ...process.env, DATABASE_URL: temporary.connectionString, PAPERCLIP_HOME: path.join(folder, "home"), PAPERCLIP_INSTANCE_ID: "default", PAPERCLIP_PG_DUMP_PATH: dump, TSX_DISABLE_CACHE: "1", NODE_NO_WARNINGS: "1" } });
    let said = "";
    child.stderr.on("data", chunk => { said += chunk; });
    child.stdout.resume();
    const code = await new Promise<number | null>(resolve => child.on("close", resolve));
    const files = readdirSync(backups), made = files.filter(file => file !== OLD);
    const tries = readFileSync(count, "utf8").trim().split("\n").filter(Boolean);
    const running = tries.filter(pid => { try { process.kill(Number(pid), 0); return true; } catch { return false; } });
    return { code, said, tries: tries.length, running, old: files.includes(OLD), made: made.length,
      content: made.length === 1 ? gunzipSync(readFileSync(path.join(backups, made[0]!))).toString("utf8") : null };
  }
  // The words of a real pg_dump 18 whose connection was ended while it read a table: the server's reason is on the second line.
  const lost = "echo half; echo 'pg_dump: error: Dumping the contents of table \"t\" failed: PQgetResult() failed.' >&2; "
    + "echo 'pg_dump: detail: Error message from server: FATAL:  terminating connection due to administrator command' >&2; echo 'row: a secret' >&2; exit 1";

  it("says nothing when pg_dump makes the backup", async () => {
    expect(await backup("echo '-- by pg_dump'")).toMatchObject({ code: 0, said: "", tries: 1, made: 1, content: "-- by pg_dump\n" });
  }, 60_000);

  it("tries pg_dump once more, and that archive is whole", async () => {
    const result = await backup(`if [ $try = 1 ]; then ${lost}; fi; echo '-- by pg_dump'`);
    expect(result).toMatchObject({ code: 0, tries: 2, made: 1, content: "-- by pg_dump\n" });
    expect(result.said).toMatch(/PQgetResult\(\) failed\.; pg_dump is tried once more/);
  }, 60_000);

  it("says why the built-in engine takes over and what its backup lacks, without the later lines of the error", async () => {
    const result = await backup(lost);
    expect(result).toMatchObject({ code: 0, tries: 2, made: 1 });
    expect(result.content).toContain("-- Paperclip database backup");
    expect(result.said).toMatch(/PQgetResult\(\) failed\.; the built-in engine makes this backup\. It is no exact copy/);
    expect(result.said).not.toContain("a secret");
  }, 60_000);

  it("logs the first words of a long error, not a piece of the rows after them", async () => {
    // 200 KB of rows on one line after the error: of so much only the end is kept.
    const result = await backup(`echo half; echo 'pg_dump: error: server closed the connection unexpectedly' >&2; for n in $(seq 1 4000); do printf 'a secret row %036d ' $n >&2; done; exit 1`);
    expect(result).toMatchObject({ code: 0, tries: 2, made: 1 });
    expect(result.said).toMatch(/server closed the connection unexpectedly; pg_dump is tried once more/);
    expect(result.said).toMatch(/server closed the connection unexpectedly; the built-in engine makes this backup/);
    expect(result.said).not.toContain("a secret");
  }, 60_000);

  it("does not try again where a new connection cannot help", async () => {
    const result = await backup("echo 'pg_dump: error: aborting because of server version mismatch' >&2; exit 1");
    expect(result).toMatchObject({ code: 0, tries: 1, made: 1 });
    expect(result.said).toMatch(/server version mismatch; the built-in engine makes this backup/);
  }, 60_000);

  it("does not try a pg_dump that is not there a second time", async () => {
    const result = await backup(null);
    expect(result).toMatchObject({ code: 0, made: 1 });
    expect(result.said).toMatch(/ENOENT; the built-in engine makes this backup/);
    expect(result.said).not.toContain("once more");
  }, 60_000);

  it("fails when the archive can't be written, although pg_dump ended well, and keeps the older backup", async () => {
    // Random text, so that it does not shrink: pg_dump is long gone when the last of it is written.
    const result = await backup("head -c 60000 /dev/urandom | base64 -w0; echo", 16);
    expect(result).toMatchObject({ tries: 1, made: 0, old: true, running: [] });
    expect(result.code).not.toBe(0);
    expect(result.said).toMatch(/EFBIG/);
  }, 60_000);
});
