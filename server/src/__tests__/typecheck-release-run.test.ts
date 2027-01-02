import { spawnSync } from "node:child_process";
import { resolve } from "node:path";
import { expect, it } from "vitest";

// Throwaway: the server's type check on a larger machine.
it("the server's types hold", () => {
  const run = spawnSync("pnpm", ["--filter", "@paperclipai/server", "typecheck"], { cwd: resolve(import.meta.dirname, "../../.."), encoding: "utf8", maxBuffer: 1e8 });
  expect(run.status, (run.stdout + run.stderr).split("\n").filter(line => /error|TS\d+/.test(line)).slice(0, 40).join("\n")).toBe(0);
}, 1_500_000);
