// Fork: a program that opens the database stops when one of the database settings has a wrong value. That value can be a key
// or an address that was put in the wrong place, so what the program prints names the setting and never the value. A real
// program of this package, in a process of its own; it stops before it asks any database.
import { spawnSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { afterAll, beforeAll, expect, it } from "vitest";

const program = fileURLToPath(new URL("../scripts/create-auth-bootstrap-invite.ts", import.meta.url));
const tsx = createRequire(import.meta.url).resolve("tsx/cli");
const VALUE = "made-up-password-in-the-wrong-place";

let root: string, config: string;
beforeAll(() => {
  root = mkdtempSync(join(tmpdir(), "wrong-setting-value-"));
  config = join(root, "config.json");
  writeFileSync(config, JSON.stringify({ database: { mode: "postgres", connectionString: "postgres://nobody@127.0.0.1:1/none" } }));
});
afterAll(() => rmSync(root, { recursive: true, force: true }));

it.each([
  "DATABASE_POOL_MAX", "PAPERCLIP_CONTAINER_DB_POOL_MAX", "PAPERCLIP_PROCESS_DB_POOL_MAX", "PAPERCLIP_WORKER_COUNT", "PAPERCLIP_WEB_COUNT",
  "PAPERCLIP_PROCESS_ROLE", "DATABASE_PREPARED_STATEMENTS", "DATABASE_CONNECT_TIMEOUT_SECONDS", "DATABASE_IDLE_TIMEOUT_SECONDS",
])("%s: the error names the setting and not its value", setting => {
  const { status, stdout, stderr } = spawnSync(process.execPath, [tsx, program, "--config", config, "--base-url", "http://127.0.0.1:1"],
    { encoding: "utf8", timeout: 60_000, env: { PATH: process.env.PATH, HOME: root, TMPDIR: root, [setting]: VALUE } });
  expect(status, "the program stops").toBe(1);
  expect(stdout + stderr).toContain(`${setting} must be`);
  expect(stdout + stderr).not.toContain(VALUE);
}, 90_000);
