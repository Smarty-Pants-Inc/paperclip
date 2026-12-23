import { spawn } from "node:child_process";
import { copyFile, mkdir, mkdtemp, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { createRemoteRunnerProcessLauncher, REMOTE_RUNNER_PROCESS_STDERR_FILE } from "./native-session-executor.js";

/**
 * Who does the kernel end when a sandbox runs out of memory? The real launcher starts a stand-in Runner the way a sandbox
 * does: as an ordinary user, in a scope of that user's real `systemd --user`. A throwaway user is that user, and its slice
 * has a small memory limit, so the kernel can only choose among its processes. The Runner, Pi and the tool are stand-ins.
 *
 * It adds a user and a sudo rule, so it runs on CI's disposable Linux machines, or where PAPERCLIP_TEST_OOM_USER=1 asks for it.
 */
const enabled = process.platform === "linux" && (process.env.GITHUB_ACTIONS === "true" || process.env.PAPERCLIP_TEST_OOM_USER === "1");
const USER = "pcoomprobe", SUDOERS = `/etc/sudoers.d/${USER}`;

type Result = { exitCode: number | null; signal: NodeJS.Signals | null; stdout: string; stderr: string };
const run = (command: string, args: string[]) => new Promise<Result>((resolve, reject) => {
  const child = spawn(command, args, { stdio: ["ignore", "pipe", "pipe"] });
  let stdout = "", stderr = "";
  child.stdout.on("data", data => { stdout += data; });
  child.stderr.on("data", data => { stderr += data; });
  child.once("error", reject);
  child.once("close", (exitCode, signal) => resolve({ exitCode, signal, stdout, stderr }));
});
const root = async (script: string, ...args: string[]) => {
  const result = await run("sudo", ["-n", "bash", "-euc", script, "root", ...args]);
  if (result.exitCode !== 0) throw new Error(`${script}\n${result.stderr}`);
  return result.stdout.trim();
};

// The stand-in for the Runner starts Pi, and Pi starts one tool, which raises itself as a tool shell of a current pack does.
// Each reports its pid to a FIFO once it stands. On SIGUSR2 Pi starts helpers of its own that aren't tool shells.
const RUNNER = `#!/bin/sh
here=$(dirname "$0"); "$here/node" "$here/pi.cjs" & echo "runner $$" > "$here/events"; wait; exec sleep 600
`;
const PI = `
const { spawn } = require("node:child_process"), { appendFileSync } = require("node:fs"), { join } = require("node:path");
const held = Buffer.alloc(60 << 20, 1), tell = line => appendFileSync(join(__dirname, "events"), line + "\\n");
const tool = spawn("bash", ["-c", "echo 1000 > /proc/self/oom_score_adj; echo up; exec sleep 600"], { stdio: ["ignore", "pipe", "ignore"] });
tool.stdout.once("data", () => { tell("pi " + process.pid); tell("tool " + tool.pid); });
process.on("SIGUSR2", () => spawn("bash", [join(__dirname, "load.sh")], { stdio: "ignore" }).once("exit", () => tell("loaded " + held.length)));
setInterval(() => {}, 60_000);
`;
// Twenty processes of 25 MB, each held in dd's buffer. The next one starts when this one holds its memory, or was ended.
const LOAD = `for i in $(seq 20); do
  exec {one}< <(dd if=/dev/zero bs=25M count=1 2>/dev/null | { head -c 1 >/dev/null; echo up; exec sleep 600; })
  read -r _ <&$one || :
done
`;

describe.skipIf(!enabled)("a sandbox that runs out of memory keeps its Runner", () => {
  let uid = "", base = "";
  const scoreOf = (pid: string) => root('cat "/proc/$1/oom_score_adj"', pid).then(Number);
  const alive = (pid: string) => root('test -d "/proc/$1" && ! grep -q "^State:.Z" "/proc/$1/status" && echo yes || echo no', pid).then(out => out === "yes");
  // Waits for lines in the box's FIFO. The limit is a hang guard only.
  const events = (folder: string, count: number) => root('timeout 60 head -n "$2" <> "$1/events"', folder, String(count));

  beforeAll(async () => {
    await root('id "$1" >/dev/null 2>&1 || useradd --create-home --shell /bin/bash "$1"', USER);
    uid = (await run("id", ["-u", USER])).stdout.trim();
    base = await root('mktemp -d "/home/$1/oom-XXXXXX"', USER);
    await root('chmod 755 "/home/$1"; chmod 777 "$2"', USER, base);
  }, 60_000);
  afterAll(async () => {
    await root('systemctl stop "user@$2.service" "user-$2.slice" || :; rm -f "$3"; userdel --remove "$1"', USER, uid, SUDOERS);
  }, 60_000);

  /** A fresh service manager for the user, then the launcher as the server uses it. */
  async function launch(options: { sudo?: boolean; pack?: "raises its tools" | "does not"; outsideManager?: boolean; managerAt?: number; runnerAt?: number } = {}) {
    const folder = await mkdtemp(join(base, "box-")), pack = join(folder, "pack"), binary = join(folder, "paperclip-runnerd");
    await mkdir(join(pack, "cli"), { recursive: true });
    await writeFile(join(pack, "cli/proxy.cjs"), options.pack === "does not" ? "" : "echo 1000 > /proc/self/oom_score_adj");
    await copyFile(process.execPath, join(folder, "node"));
    await writeFile(binary, RUNNER, { mode: 0o755 });
    await writeFile(join(folder, "pi.cjs"), PI);
    await writeFile(join(folder, "load.sh"), LOAD);
    await root(`systemctl stop "user@$2.service"; rm -f "$3"; if test "$4" = true; then echo "$1 ALL=(root) NOPASSWD: ALL" > "$3"; chmod 440 "$3"; fi
      mkfifo "$5/events"; chown -R "$1" "$5"; systemctl start "user@$2.service"; systemctl set-property --runtime "user-$2.slice" MemoryMax=400M MemorySwapMax=0
      if test -n "$6"; then for p in $(cat "/sys/fs/cgroup/user.slice/user-$2.slice/user@$2.service/init.scope/cgroup.procs"); do echo "$6" > "/proc/$p/oom_score_adj"; done; fi`,
    USER, uid, SUDOERS, String(options.sudo !== false), folder, String(options.managerAt ?? ""));
    const manager = await root('systemctl show "user@$1.service" --property MainPID --value', uid);
    const execute: CommandManagedRuntimeRunner["execute"] = async request => {
      const command = [`XDG_RUNTIME_DIR=/run/user/${uid}`, `PATH=${folder}:/usr/bin:/bin`, request.command, ...(request.args ?? [])];
      // The score the sandbox gives a command: 0, or the row's.
      const start = `echo ${options.runnerAt ?? 0} > /proc/self/oom_score_adj; cd "$1"; user=$2; shift 2; exec `;
      const place = request.args?.[2] !== "paperclip-runner-launch" ? 'sudo -n -u "$user" env "$@"' : options.outsideManager
        ? `systemd-run --quiet --scope --collect --unit=${USER} --uid="$user" env "$@"`
        : 'sudo -n -u "$user" env XDG_RUNTIME_DIR="/run/user/$(id -u "$user")" systemd-run --user --quiet --scope --collect -p OOMPolicy=continue env "$@"';
      const result = await run("sudo", ["-n", "bash", "-euc", start + place, "box", folder, USER, ...command]);
      return { ...result, timedOut: false, pid: null, startedAt: null };
    };
    const standing = events(folder, 3);
    const handle = createRemoteRunnerProcessLauncher({
      target: { kind: "remote", transport: "sandbox", environmentId: "environment", leaseId: "lease", remoteCwd: folder } as never,
      runner: { execute }, remoteBinary: binary, processIdentityPath: join(folder, "identity"), stateDirectory: join(folder, "state"),
      diagnosticsDirectory: join(folder, "diagnostics"), runnerInstanceId: "runner-oom", toolScoreSource: () => pack,
    })({ command: binary, args: ["--runner-id", "runner-oom"], cwd: folder, environment: {} });
    const pids = Object.fromEntries((await standing).split("\n").map(line => line.split(" ")));
    const { runner, pi, tool } = pids as { runner: string; pi: string; tool: string };
    return {
      folder, manager, runner, pi, tool,
      scores: async () => ({ manager: await scoreOf(manager), runner: await scoreOf(runner), pi: await scoreOf(pi), tool: await scoreOf(tool) }),
      living: async () => ({ manager: await alive(manager), runner: await alive(runner), pi: await alive(pi) }),
      log: () => root('cat "$1"', join(folder, "diagnostics", REMOTE_RUNNER_PROCESS_STDERR_FILE)),
      end: async () => { await root('systemctl stop "user@$1.service"; systemctl stop "$2.scope" 2>/dev/null || :', uid, USER); await handle.completion; },
    };
  }
  type Box = Awaited<ReturnType<typeof launch>>;
  const TODAY = { runner: 0, pi: 0, tool: 1000 };

  it.each([
    ["the service manager and the Runner go down together", {}, { manager: -400, runner: -400, pi: -400, tool: 1000 }],
    ["sudo is refused: as before", { sudo: false }, { manager: 100, ...TODAY }],
    ["the Runner isn't under the user's service manager: as before, never the Runner alone", { outsideManager: true }, { manager: 100, ...TODAY }],
    ["the pack's tools don't raise themselves: as before", { pack: "does not" }, { manager: 100, ...TODAY }],
    ["lower scores that are there already stay", { managerAt: -600, runnerAt: -500 }, { manager: -600, runner: -500, pi: -500, tool: 1000 }],
  ] as const)("%s", async (_name, options, expected) => {
    const box = await launch(options);
    try {
      expect(await box.scores()).toEqual(expected);
      expect(await box.log()).toBe("");
    } finally { await box.end(); }
  }, 120_000);

  /** Another service's processes at score 0, as a container's are. */
  const container = (box: Box) => root('systemd-run --quiet --wait --collect -p OOMPolicy=continue --slice="user-$1.slice" bash "$2/load.sh"', uid, box.folder);
  /** The same from Pi itself. It is over when Pi says so, or is gone. */
  const helpersOfPi = (box: Box) => root('{ timeout 60 tail --pid="$1" -f /dev/null; echo gone > "$2/events"; } & kill -USR2 "$1"; timeout 60 head -n 1 <> "$2/events"',
    box.pi, box.folder);

  it.each([
    ["a container", container, { manager: true, runner: true, pi: true }],
    ["helpers of Pi that aren't tools", helpersOfPi, { manager: true, runner: true, pi: false }],
  ] as const)("both at -400, memory filled by %s: the Runner lives", async (_name, fill, expected) => {
    const box = await launch();
    try {
      await fill(box);
      expect(await box.living()).toEqual(expected);
    } finally { await box.end(); }
  }, 180_000);

  // Why the script never lowers the Runner alone. These two hold for the kernel and systemd, with or without the script.
  it.each([
    ["a container", container],
    ["helpers of Pi that aren't tools", helpersOfPi],
  ] as const)("the Runner alone at -400, memory filled by %s: the manager goes and takes the Runner along", async (_name, fill) => {
    const box = await launch();
    try {
      await root('echo 100 > "/proc/$1/oom_score_adj"; echo -400 > "/proc/$2/oom_score_adj"; echo -400 > "/proc/$3/oom_score_adj"', box.manager, box.runner, box.pi);
      await fill(box);
      await root('timeout 60 tail --pid="$1" -f /dev/null; timeout 60 tail --pid="$2" -f /dev/null', box.manager, box.runner);
      expect(await box.living()).toEqual({ manager: false, runner: false, pi: false });
    } finally { await box.end(); }
  }, 180_000);
});
