import { spawnSync } from "node:child_process";
import { copyFileSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { afterEach, describe, expect, it } from "vitest";

const checkSource = fileURLToPath(new URL("./check-migration-numbering.ts", import.meta.url));
const tempRoots: string[] = [];

afterEach(() => {
  for (const root of tempRoots.splice(0)) rmSync(root, { recursive: true, force: true });
});

function runCheck(entries: Array<{ idx: number; when: number; tag: string }>) {
  const root = mkdtempSync(join(tmpdir(), "migration-numbering-check-"));
  tempRoots.push(root);
  const migrationsDir = join(root, "migrations");
  mkdirSync(join(migrationsDir, "meta"), { recursive: true });
  for (const entry of entries) {
    writeFileSync(join(migrationsDir, `${entry.tag}.sql`), "SELECT 1;\n");
  }
  writeFileSync(
    join(migrationsDir, "meta", "_journal.json"),
    JSON.stringify({
      version: "7",
      dialect: "postgresql",
      entries: entries.map((entry) => ({ ...entry, version: "7", breakpoints: true })),
    }),
  );
  const scriptPath = join(root, "check-migration-numbering.ts");
  copyFileSync(checkSource, scriptPath);
  return spawnSync(process.execPath, [scriptPath], {
    cwd: root,
    encoding: "utf8",
    timeout: 10_000,
  });
}

describe("migration numbering journal when order", () => {
  it("fails when a later migration index has an earlier when than an earlier entry", () => {
    const result = runCheck([
      { idx: 597, when: 2_000, tag: "0597_future_one" },
      { idx: 598, when: 1_000, tag: "0598_future_two" },
    ]);
    const output = `${result.stdout}\n${result.stderr}`;

    expect(result.status).not.toBe(0);
    expect(output).toContain("0597_future_one");
    expect(output).toContain("0598_future_two");
    expect(output).toContain("idx 597");
    expect(output).toContain("idx 598");
    expect(output).toMatch(/when/);
  });

  it("passes when later migration indexes have later when values", () => {
    const result = runCheck([
      { idx: 597, when: 1_000, tag: "0597_future_one" },
      { idx: 598, when: 2_000, tag: "0598_future_two" },
    ]);

    expect(result.status).toBe(0);
  });
});
