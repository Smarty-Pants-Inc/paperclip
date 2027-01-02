// Test run only, on a throwaway branch: the type check of the server and of the package it builds its prompts with.
import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { expect, it } from "vitest";

it.each(["@paperclipai/adapter-utils", "@paperclipai/server"])("the types of %s hold", name => {
  const { NODE_OPTIONS: _options, ...env } = process.env;
  const run = spawnSync("pnpm", ["--filter", name, "typecheck"], { cwd: fileURLToPath(new URL("../../..", import.meta.url)), encoding: "utf8", maxBuffer: 1 << 28, env });
  expect(run.status, `${run.error ?? ""}\n${(run.stdout ?? "").slice(-6_000)}\n${(run.stderr ?? "").slice(-3_000)}`).toBe(0);
}, 1_800_000);
