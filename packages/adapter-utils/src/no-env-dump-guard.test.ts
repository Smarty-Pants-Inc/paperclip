import { spawn } from "node:child_process";
import { mkdtemp, readFile, rm, unlink, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { buildDuplexGatewayLaunchArgv, prepareGitHubOperationLaunchers } from "./execution-target.js";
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
// read back, chained env, and the seven reported incident commands (the last seven entries).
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

  it("leaves ordinary commands, named reads and shell state as they were", async () => {
    const { file } = await guardFile();
    const same = async (script: string, expected: string) => {
      const result = await bash(file, script);
      expect(result.stdout, script).toBe(expected);
      expect(result.stderr, script).toBe("");
    };
    await same("compgen -e | grep -cx FAKE_GUARD_PROBE", "1\n");
    await same('[ -n "$FAKE_GUARD_PROBE" ] && echo set', "set\n");
    await same("env FAKE_NEW=ok /bin/bash -c 'echo \"$FAKE_NEW\"'", "ok\n");
    await same("env -u FAKE_GUARD_PROBE /bin/bash -c 'echo \"[${FAKE_GUARD_PROBE-unset}]\"'", "[unset]\n");
    await same('env FAKE_M="a b" /bin/echo ran 2>&1 | cat', "ran\n");
    await same('set -- a b c; echo "$#:$2"', "3:b\n");
    await same('f(){ local -; set -f; echo ran; }; f; [[ $- == *f* ]] && echo leaked || echo restored', "ran\nrestored\n");
    await same('f(){ declare -A m=([k]=v); local l=1; declare d=2; echo "${m[k]}$l$d"; }; f; echo "[${d-}]"', "v12\n[]\n");
    await same("export FAKE_X=1; /bin/bash -c 'echo \"$FAKE_X\"'", "1\n");
    await same("printenv FAKE_GUARD_PROBE | grep -c zz; declare -p FAKE_GUARD_PROBE | grep -c zz", "1\n1\n");
    await same('[[ abc =~ b(c) ]]; echo "${BASH_REMATCH[1]} reset env"', "c reset env\n");
    await same('echo a b >/dev/null; echo "$_ env"', "b env\n");
    await same('false; echo "$? env"; true | false | true; echo "${PIPESTATUS[*]} set"', "1 env\n0 1 0 set\n");
    await same("command -v env", "/usr/bin/env\n");
    // A stopped dump's own redirections are not made; its names go to the shell's stdout and the next command runs.
    const after = await bash(file, "env >/dev/null; echo after $?");
    expect(after.stdout.trim().split("\n").at(-1)).toBe("after 0");
    expect(valueLines(after)).toBe(0);
    const traced = await bash(file, "set -x; echo env one");
    const plain = await bash("/dev/null", "set -x; echo env one");
    expect(traced.stderr).toBe(plain.stderr);
  }, 60_000);

  it("says once on stderr why a dump printed names, and stops nothing it cannot read", async () => {
    const { file } = await guardFile();
    const stopped = await bash(file, "env >/dev/null");
    expect(stopped.stderr.split("\n").filter((line) => line.startsWith("guard:"))).toHaveLength(1);
    // An expansion the guard cannot read runs as written (here it names a command).
    const runs = await bash(file, "env $(echo /bin/echo) ran");
    expect(runs.stdout).toBe("ran\n");
    // A command text over 4096 characters runs unread, at once (the character scan is not linear in bash).
    const started = Date.now();
    const long = await bash(file, `X='${"a".repeat(20_000)} set env'; echo \${#X}`);
    expect(long.stdout).toBe("20008\n");
    expect(Date.now() - started).toBeLessThan(2_000);
  });

  it("runs the duplex gateway's exec env launch unchanged", async () => {
    const { file } = await guardFile();
    const argv = buildDuplexGatewayLaunchArgv({ shellCommand: "bash", remoteEntrypoint: "gateway-started", nodeCommand: "/bin/echo",
      env: { PAPERCLIP_FAKE_PORT: "1", PAPERCLIP_FAKE_NONCE: "zz-nonce" } });
    expect(argv[0]).toBe("bash");
    const result = await clean("/bin/bash", argv.slice(1), { PATH: "/usr/bin:/bin", BASH_ENV: file });
    expect(result.stdout).toBe("gateway-started\n");
    expect(result.stderr).toBe("");
  });

  it("is staged beside the launcher .bashrc, reaches bash only, and a missing file leaves the shell working", async () => {
    const root = await mkdtemp(path.join(os.tmpdir(), "env-guard-launcher-"));
    roots.push(root);
    const env = await prepareGitHubOperationLaunchers({ runId: "env-guard", target: null, cwd: root, env: { PATH: "/usr/bin:/bin" } });
    const directory = env.PAPERCLIP_GITHUB_LAUNCHER_DIR!;
    expect(env.BASH_ENV).toBe(`${directory}/.bashrc`);
    expect(await readFile(path.join(directory, NO_ENV_DUMP_GUARD_FILE), "utf8")).toBe(NO_ENV_DUMP_GUARD);
    const profile = await readFile(path.join(directory, ".profile"), "utf8");
    for (const name of [".zshenv", ".zprofile", ".zshrc", ".bash_profile"]) {
      expect(await readFile(path.join(directory, name), "utf8"), name).toBe(profile);
    }
    const bashrc = await readFile(path.join(directory, ".bashrc"), "utf8");
    expect(bashrc.startsWith(profile)).toBe(true);
    expect(bashrc.slice(profile.length).trim().split("\n")).toHaveLength(1);
    expect(profile).not.toContain(NO_ENV_DUMP_GUARD_FILE);

    const launched = { ...MADE_UP, PATH: env.PATH!, BASH_ENV: env.BASH_ENV!, HOME: root };
    const dump = await clean("/bin/bash", ["-c", "env | sort"], launched);
    expect(valueLines(dump)).toBe(0);
    expect(dump.stdout.split("\n")).toContain("FAKE_GUARD_PROBE");
    // sh (dash) reads the same .bashrc without error and without the guard.
    const sh = await clean("/bin/sh", ["-c", `. ${env.BASH_ENV}; command -v __pcg_dump || echo no-guard`], launched);
    expect(sh.stdout).toBe("no-guard\n");
    expect(sh.stderr).toBe("");
    await unlink(path.join(directory, NO_ENV_DUMP_GUARD_FILE));
    const missing = await clean("/bin/bash", ["-c", "echo ran"], launched);
    expect(missing).toEqual({ code: 0, stdout: "ran\n", stderr: "" });
  });
});
