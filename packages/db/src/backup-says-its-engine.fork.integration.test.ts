import { mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { gunzipSync } from "node:zlib";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { runDatabaseBackup, type RunDatabaseBackupOptions } from "./backup-lib.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./test-embedded-postgres.js";

// Fork: the built-in engine makes a weaker backup than pg_dump. It takes over only after a second try with pg_dump, and says so.
const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("the engine of a backup", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let root: string;
  const previous = process.env.PAPERCLIP_PG_DUMP_PATH;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("backup-engine-");
    root = mkdtempSync(path.join(tmpdir(), "backup-engine-files-"));
  }, 90_000);
  afterEach(() => {
    vi.restoreAllMocks();
    if (previous === undefined) delete process.env.PAPERCLIP_PG_DUMP_PATH; else process.env.PAPERCLIP_PG_DUMP_PATH = previous;
  });
  afterAll(async () => { await temporary?.cleanup(); if (root) rmSync(root, { recursive: true, force: true }); });

  /** A pg_dump whose first runs fail; the later ones write one line. Returns what the backup did. */
  async function backup(failures: number, options: Partial<RunDatabaseBackupOptions> = {}, pgDump?: string) {
    const folder = mkdtempSync(path.join(root, "run-")), count = path.join(folder, "count"), dump = path.join(folder, "pg_dump"), backupDir = path.join(folder, "backups");
    writeFileSync(count, "");
    writeFileSync(dump, `#!/bin/bash\necho x >> "${count}"\nif [ $(wc -l < "${count}") -le ${failures} ]; then echo half; echo "the line was lost" >&2; echo "row: a secret" >&2; exit 1; fi\necho "-- by pg_dump"\n`, { mode: 0o700 });
    process.env.PAPERCLIP_PG_DUMP_PATH = pgDump ?? dump;
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
    const result = await runDatabaseBackup({ connectionString: temporary.connectionString, backupDir, retention: { dailyDays: 7, weeklyWeeks: 4, monthlyMonths: 1 }, ...options })
      .then(value => gunzipSync(readFileSync(value.backupFile)).toString("utf8"), (error: Error) => error);
    return { result, tries: readFileSync(count, "utf8").split("\n").length - 1, files: readdirSync(backupDir), said: warn.mock.calls.map(([line]) => String(line)) };
  }

  it("says nothing when pg_dump makes the backup", async () => {
    expect(await backup(0)).toEqual({ result: "-- by pg_dump\n", tries: 1, files: [expect.stringMatching(/\.sql\.gz$/)], said: [] });
  });

  it("tries pg_dump once more, and that archive is whole", async () => {
    const { result, tries, files, said } = await backup(1);
    expect({ result, tries, files: files.length }).toEqual({ result: "-- by pg_dump\n", tries: 2, files: 1 });
    expect(said).toEqual([expect.stringMatching(/the line was lost; pg_dump is tried once more$/)]);
  });

  it("says why the built-in engine takes over and what its backup lacks, without the later lines of the error", async () => {
    const { result, tries, files, said } = await backup(9);
    expect(result).toContain("-- Paperclip database backup");
    expect({ tries, files: files.length, lines: said.length }).toEqual({ tries: 2, files: 1, lines: 2 });
    expect(said[1]).toMatch(/the line was lost; the built-in engine makes this backup\. It leaves out CHECK rules/);
    expect(said.join()).not.toContain("a secret");
  });

  it("does not try a pg_dump that is not there a second time", async () => {
    const { result, said } = await backup(0, {}, path.join(root, "no-such-pg_dump"));
    expect(result).toContain("-- Paperclip database backup");
    expect(said).toEqual([expect.stringMatching(/ENOENT; the built-in engine makes this backup/)]);
  });

  it("fails after two tries when pg_dump is the chosen engine", async () => {
    const { result, tries, files } = await backup(9, { backupEngine: "pg_dump" });
    expect(result).toBeInstanceOf(Error);
    expect({ tries, files }).toEqual({ tries: 2, files: [] });
  });

  it("waits for a silent pg_dump to be gone before it goes on, and names the silence every time", async () => {
    for (let round = 0; round < 8; round++) {
      const folder = mkdtempSync(path.join(root, "silent-")), pids = path.join(folder, "pids"), dump = path.join(folder, "pg_dump");
      // It takes a moment to go after it was asked to.
      writeFileSync(dump, `#!/bin/bash\necho $$ >> "${pids}"\ntrap 'sleep 0.4; exit 143' TERM\necho "-- begun"\nwhile true; do sleep 0.05; done\n`, { mode: 0o700 });
      process.env.PAPERCLIP_PG_DUMP_PATH = dump;
      vi.spyOn(console, "warn").mockImplementation(() => undefined);
      await expect(runDatabaseBackup({ connectionString: temporary.connectionString, backupDir: path.join(folder, "backups"), backupEngine: "pg_dump", silenceTimeoutSeconds: 1,
        retention: { dailyDays: 7, weeklyWeeks: 4, monthlyMonths: 1 } })).rejects.toThrow(/sent nothing for 1 s/);
      const running = readFileSync(pids, "utf8").trim().split("\n").filter(pid => { try { process.kill(Number(pid), 0); return true; } catch { return false; } });
      expect(running).toEqual([]);
    }
  }, 60_000);

  it("takes a very long limit as one, not as none", async () => {
    expect((await backup(0, { silenceTimeoutSeconds: 10_000_000 })).result).toBe("-- by pg_dump\n");
  });
});
