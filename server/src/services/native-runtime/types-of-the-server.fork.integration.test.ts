// Throwaway: the server's own type check, on a machine with enough memory.
import { spawnSync } from "node:child_process";
import { expect, it } from "vitest";

it("the server has no type error", () => {
  const { PATH, HOME } = process.env;
  const run = spawnSync("pnpm", ["--filter", "@paperclipai/server", "typecheck"], { cwd: "..", encoding: "utf8", maxBuffer: 1 << 28, env: { PATH, HOME, CI: "1" } as never });
  const said = `${run.stdout}\n${run.stderr}`;
  process.stdout.write(said.split("\n").filter(line => /error TS|terminated|typecheck:layers/.test(line)).slice(-60).join("\n") + "\n");
  expect([run.status, said.match(/.*error TS.*/g) ?? []]).toEqual([0, []]);
}, 3_000_000);
