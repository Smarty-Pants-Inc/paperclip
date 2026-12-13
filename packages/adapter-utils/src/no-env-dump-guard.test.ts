import { spawn } from "node:child_process";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { prepareGitHubOperationLaunchers } from "./execution-target.js";
import { NO_ENV_DUMP_GUARD, NO_ENV_DUMP_GUARD_FILE } from "./no-env-dump-guard.js";

// Made-up values only. Every shell below starts from `env -i`, so a guard that failed could print nothing real.
const MADE_UP = {
  FAKE_GUARD_PROBE: "zzmadeupvalue",
  FAKE_GUARD_LIST: "zzline1\nzzline2",
  PAPERCLIP_FAKE_BEARER: "zzbearer",
  BOAT_FAKE_KEY: "zzkey",
  PI_FAKE_TOKEN: "zztoken",
};

type Result = { code: number | null; stdout: string; stderr: string };

/** Run a command in a clean environment. Stdin is ignored, as Pi's shell tool does: bash with a socket for stdin
 * and no SHLVL takes itself for an rshd shell and skips BASH_ENV (bash shell.c, run_startup_files). */
function clean(command: string, args: string[], env: Record<string, string>): Promise<Result> {
  return new Promise((resolve, reject) => {
    const child = spawn("/usr/bin/env", ["-i", ...Object.entries(env).map(([key, value]) => `${key}=${value}`), command, ...args],
      { stdio: ["ignore", "pipe", "pipe"] });
    let stdout = "", stderr = "";
    child.stdout.on("data", (chunk) => { stdout += chunk; });
    child.stderr.on("data", (chunk) => { stderr += chunk; });
    child.on("error", reject);
    child.on("close", (code) => resolve({ code, stdout, stderr }));
  });
}

const bash = (bashEnv: string, script: string, extra: Record<string, string> = {}) =>
  clean("/bin/bash", ["-c", script], { PATH: "/usr/bin:/bin", ...MADE_UP, ...extra, BASH_ENV: bashEnv });

/** Lines of output that hold any part of a made-up value. Only counted; a value is never asserted on. */
const valueLines = (result: Result) => `${result.stdout}\n${result.stderr}`.split("\n").filter((line) => line.includes("zz")).length;

// The six commands, then the forms found in review: redirections, an assignment in front, a changed IFS, a file
// read back, chained env, and common filtered forms (the last seven entries).
const DUMPS = [
  "env", "printenv", "set", "export -p", "declare -x", "declare -p",
  "env | sort", "env -0", "env -u PATH", "command env", "/usr/bin/env", "\\env", "typeset -p", "declare", "export",
  "declare -px", "builtin declare -p", 'x=$(declare -p); echo "$x"', "f(){ declare -p; }; f", "(set)", "bash -c env",
  "env 2>&1", "env 2>&1 | grep -i fake", "env 2>/dev/null | sort", "printenv 2>&1", "set 2>&1 | grep FAKE",
  "declare -p 2>&1", "export -p 2>/dev/null", "FOO=1 env", "IFS=$'\\n\\t'; declare -p", "IFS=$'\\n\\t'; env -0",
  "IFS=$'\\n\\t'; export -p", "IFS=:; env", 'env > "$HOME/f"; cat "$HOME/f"', "env</dev/null", "env |& cat",
  "env env", "env FOO=1 printenv", "env -- printenv", "time env", "(exec env)", "env <<<x",
  "env | cut -d= -f1", 'env | grep -i -E "^(PAPERCLIP|PI_)"', "env | grep -i token", 'env | grep -i -E "bearer|broker"',
  'env | grep -i -E "^(PAPERCLIP|BOAT|PI_)" | sed "/KEY/d" | cut -c1-150',
];

describe("guard against whole-environment prints", () => {
  const roots: string[] = [];
  afterEach(async () => { await Promise.all(roots.splice(0).map((root) => rm(root, { recursive: true, force: true }))); });
  async function guardFile() {
    const root = await mkdtemp(path.join(os.tmpdir(), "env-guard-"));
    roots.push(root);
    const file = path.join(root, NO_ENV_DUMP_GUARD_FILE);
    await writeFile(file, NO_ENV_DUMP_GUARD, { mode: 0o600 });
    return { root, file };
  }

  it("prints names and no value for every dump form, and each form prints values without the guard", async () => {
    const { root, file } = await guardFile();
    for (const command of DUMPS) {
      const guarded = await bash(file, command, { HOME: root });
      expect(valueLines(guarded), command).toBe(0);
      if (!/grep -i (-E|token)/.test(command)) expect(guarded.stdout.split("\n"), command).toContain("FAKE_GUARD_PROBE");
      const bare = await bash("/dev/null", command, { HOME: root });
      expect(valueLines(bare), `${command} without the guard`).toBeGreaterThan(0);
    }
  }, 120_000);

  it("keeps values out of an env print under the launcher .bashrc", async () => {
    const root = await mkdtemp(path.join(os.tmpdir(), "env-guard-launcher-"));
    roots.push(root);
    const env = await prepareGitHubOperationLaunchers({ runId: "env-guard", target: null, cwd: root, env: { PATH: "/usr/bin:/bin" } });
    const dump = await clean("/bin/bash", ["-c", "env | sort"], { ...MADE_UP, PATH: env.PATH!, BASH_ENV: env.BASH_ENV!, HOME: root });
    expect(valueLines(dump)).toBe(0);
  });
});
