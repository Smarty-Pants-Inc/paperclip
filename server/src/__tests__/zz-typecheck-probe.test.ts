import { spawnSync } from "node:child_process";
import path from "node:path";
import { expect, it } from "vitest";
// Throwaway: the repository's own server type check, on a machine with enough memory.
it("server typecheck", () => {
  const root = path.resolve(import.meta.dirname, "../../..");
  const run = spawnSync("pnpm", ["--filter", "@paperclipai/server", "typecheck"], { cwd: root, encoding: "utf8", maxBuffer: 1 << 28, env: { ...process.env, NODE_OPTIONS: "" } });
  const out = `${run.stdout}\n${run.stderr}`;
  expect({ status: run.status, errors: out.split("\n").filter(line => /error TS\d+/.test(line)).slice(0, 40), tail: run.status === 0 ? "" : out.slice(-1500) }).toEqual({ status: 0, errors: [], tail: "" });
}, 1_500_000);
