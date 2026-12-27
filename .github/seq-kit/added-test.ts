import { spawn } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { copyFile, mkdir, mkdtemp, readFile, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { fakeCodexAppServer, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { createRunnerdCodexTransport, defaultCapabilityRunnerdBinary, type DurablePrpControlPlane } from "../../vendor/paperclip-runner/index.js";
import { createRemoteRunnerProcessLauncher, REMOTE_RUNNER_PROCESS_STDERR_FILE } from "./native-session-executor.js";

/**
 * Who does the kernel end when a sandbox runs out of memory? The real launcher starts a stand-in Runner the way a sandbox
 * does: as an ordinary user, in a scope of that user's real `systemd --user`. A throwaway user is that user, and its slice
 * has a small memory limit, so the kernel can only choose among its processes. The Runner, Pi and the tool are stand-ins,
 * but for the last case: there the real Runner runs a turn.
 *
 * It adds a user and a sudo rule, so it runs on CI's disposable Linux machines, or where PAPERCLIP_TEST_OOM_USER=1 asks for
 * it. The user's name is new each time, and only a user that this file created is ever changed or removed.
 */
const enabled = process.platform === "linux" && (process.env.GITHUB_ACTIONS === "true" || process.env.PAPERCLIP_TEST_OOM_USER === "1");
const USER = `pcoom-${randomBytes(5).toString("hex")}`, SUDOERS = `/etc/sudoers.d/${USER}`;

type Result = { exitCode: number | null; signal: NodeJS.Signals | null; stdout: string; stderr: string };
const run = (command: string, args: string[], environment: Record<string, string> = {}) => new Promise<Result>((resolve, reject) => {
  const child = spawn(command, args, { env: { ...process.env, ...environment }, stdio: ["ignore", "pipe", "pipe"] });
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

// What a stand-in pack does about its tools' score. Only on the first two is the tool really raised.
type Pack = "raises" | "reworded" | "old" | "comment" | "unused" | "kept";

// The stand-in for the Runner starts the pack's Pi, and Pi starts one tool. Each reports its pid to a FIFO once it stands.
const RUNNER = `#!/bin/sh
here=$(dirname "$0"); "$here/pack/start-pi" "$here" & echo "runner $$" > "$here/events"; wait; exec sleep 600
`;
const START_PI = `#!/bin/sh
cd "$(dirname "$0")" && exec ../node pi.cjs "$1"
`;
const FIRST_VICTIM = 'const firstVictim = "echo 1000 > /proc/self/oom_score_adj";';
// The text that a tool's shell reads before its command. The reworded pack makes it from other arguments, with another
// comment and with other lines around the raise.
const beforeEachTool = (pack: Pack) => pack === "reworded" ? `const beforeEachTool = (paths, { also, mask = "022" }) => \`umask \${mask}
export PATH="\${paths.join(":")}:$PATH"
# A later version says this differently
\${firstVictim}
\${also ? "source " + also : ""}
\`;` : `const beforeEachTool = also => ["# Read by each tool of this stand-in", ${pack === "raises" || pack === "kept" ? "firstVictim, " : ""}also ? "source " + also : ""].join("\\n");`;
// Pi hands that text to its tool in a file. On SIGUSR2 it starts helpers of its own that aren't tool shells.
const piOf = (pack: Pack = "raises") => `
const fs = require("node:fs"), { spawn } = require("node:child_process"), box = process.argv[2] + "/";
${pack === "old" ? "" : pack === "comment" ? "// " + FIRST_VICTIM : FIRST_VICTIM}
${beforeEachTool(pack)}
const already = process.env.BASH_ENV, readFirst = box + "read-first.sh";
fs.writeFileSync(readFirst, beforeEachTool(${pack === "reworded" ? '["/opt/tools"], { also: already }' : "already"}));
const held = Buffer.alloc(60 << 20, 1), tell = line => fs.appendFileSync(box + "events", line + "\\n");
const tool = spawn("bash", ["-c", "echo up; exec sleep 600"], { stdio: ["ignore", "pipe", "ignore"], env: ${pack === "kept" ? "process.env" : "{ ...process.env, BASH_ENV: readFirst }"} });
tool.stdout.once("data", () => { tell("pi " + process.pid); tell("tool " + tool.pid); });
process.on("SIGUSR2", () => spawn("bash", [box + "load.sh"], { stdio: "ignore" }).once("exit", () => tell("loaded " + held.length)));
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
    // Fails if the name or its home is taken, and then nothing is removed at the end.
    await root('test ! -e "/home/$1"; useradd --create-home --home-dir "/home/$1" --shell /bin/bash "$1"', USER);
    uid = (await run("id", ["-u", USER])).stdout.trim();
    base = await root('mktemp -d "/home/$1/oom-XXXXXX"', USER);
    await root('chmod 755 "/home/$1"; chmod 777 "$2"', USER, base);
  }, 60_000);
  afterAll(async () => {
    if (!uid) return;
    // The memory limit belongs to the user's number, not to the user: the next user with that number would get it.
    await root('systemctl stop "user@$2.service" "user-$2.slice" || :; rm -f "$3"; userdel --remove "$1"; systemctl revert "user-$2.slice"', USER, uid, SUDOERS);
  }, 60_000);

  type Options = { sudo?: boolean; pack?: Pack; ssh?: boolean; outsideManager?: boolean; managerAt?: number; runnerAt?: number };
  /** A fresh service manager for the user, and the launcher as the server uses it. */
  async function sandbox(options: Options, runnerInstanceId: string, files: Record<string, string>, copies: Record<string, string>,
    records?: string) {
    const folder = await mkdtemp(join(base, "box-")), pack = join(folder, "pack"), binary = join(folder, "paperclip-runnerd");
    await mkdir(pack, { recursive: true });
    await mkdir(join(folder, "filesystem/codex-home"), { recursive: true });
    const program = piOf(options.pack);
    const driver = { path: join(pack, "pi.cjs"), sha256: `sha256:${createHash("sha256").update(program).digest("hex")}`, packDigest: `pack ${options.pack}` };
    await writeFile(driver.path, program);
    await writeFile(join(pack, "start-pi"), START_PI, { mode: 0o755 });
    for (const [name, source] of Object.entries({ node: process.execPath, ...copies })) await copyFile(source, join(folder, name));
    for (const [name, text] of Object.entries({ "load.sh": LOAD, ...files })) await writeFile(join(folder, name), text, { mode: 0o755 });
    await root(`systemctl stop "user@$2.service"; rm -f "$3"; if test "$4" = true; then echo "$1 ALL=(root) NOPASSWD: ALL" > "$3"; chmod 440 "$3"; fi
      mkfifo "$5/events"; chmod -R a+rX "$5"; chown -R "$1" "$5"; systemctl start "user@$2.service"; systemctl set-property --runtime "user-$2.slice" MemoryMax=400M MemorySwapMax=0
      if test -n "$6"; then for p in $(cat "/sys/fs/cgroup/user.slice/user-$2.slice/user@$2.service/init.scope/cgroup.procs"); do echo "$6" > "/proc/$p/oom_score_adj"; done; fi`,
    USER, uid, SUDOERS, String(options.sudo !== false), folder, String(options.managerAt ?? ""));
    const manager = await root('systemctl show "user@$1.service" --property MainPID --value', uid);
    const execute: CommandManagedRuntimeRunner["execute"] = async request => {
      // The Runner's sign-in ticket is in the environment. sudo logs its arguments, so they carry the names only.
      const environment = Object.fromEntries(Object.entries(request.env ?? {}).filter(([name, value]) => name !== "PATH" && value !== undefined));
      const keep = `--preserve-env=${Object.keys(environment).join(",")}`;
      const command = [`XDG_RUNTIME_DIR=/run/user/${uid}`, `PATH=${folder}:/usr/bin:/bin`, request.command, ...(request.args ?? [])];
      // The score the sandbox gives a command: 0, or the row's.
      const start = `echo ${options.runnerAt ?? 0} > /proc/self/oom_score_adj; cd "$1"; user=$2; keep=$3; shift 3; exec `;
      const place = request.args?.[2] !== "paperclip-runner-launch" ? 'sudo -n "$keep" -u "$user" env "$@"' : options.outsideManager
        ? `systemd-run --quiet --scope --collect --unit=${USER} --uid="$user" env "$@"`
        : 'sudo -n "$keep" -u "$user" env XDG_RUNTIME_DIR="/run/user/$(id -u "$user")" systemd-run --user --quiet --scope --collect -p OOMPolicy=continue env "$@"';
      const result = await run("sudo", ["-n", keep, "bash", "-euc", start + place, "box", folder, USER, keep, ...command], environment);
      return { ...result, timedOut: false, pid: null, startedAt: null };
    };
    const launcher = createRemoteRunnerProcessLauncher({
      target: { kind: "remote", transport: options.ssh ? "ssh" : "sandbox", environmentId: "environment", leaseId: "lease", remoteCwd: folder } as never,
      runner: { execute }, remoteBinary: binary, processIdentityPath: join(records ?? folder, "identity"), stateDirectory: join(records ?? folder, "state"),
      diagnosticsDirectory: join(records ?? folder, "diagnostics"), runnerInstanceId, toolScoreSource: () => driver,
    });
    return { folder, binary, manager, launcher,
      stop: () => root('systemctl stop "user@$1.service"; systemctl stop "$2.scope" 2>/dev/null || :', uid, USER) };
  }

  /** The launcher starts the stand-ins. */
  async function launch(options: Options = {}) {
    const { folder, binary, manager, launcher, stop } = await sandbox(options, "runner-oom", { "paperclip-runnerd": RUNNER }, {});
    const standing = events(folder, 3);
    const handle = launcher({ command: binary, args: ["--runner-id", "runner-oom"], cwd: folder, environment: {} });
    // Its verdict on a stand-in that is being killed isn't what these rows ask; they look at the processes themselves.
    const over = handle.completion.catch(() => undefined);
    const pids = Object.fromEntries((await standing).split("\n").map(line => line.split(" ")));
    const { runner, pi, tool } = pids as { runner: string; pi: string; tool: string };
    {
      const t = async (what: string, command: string, args: string[]) => { const at = Date.now(), r = await run(command, args); console.log("PROBE", what, Date.now() - at, "ms, exit", r.exitCode, JSON.stringify((r.stdout + r.stderr).slice(0, 700))); };
      await t("root sudo", "sudo", ["-n", "true"]);
      await t("the user's sudo", "sudo", ["-n", "-u", USER, "sudo", "-n", "true"]);
      await t("the user's sudo again", "sudo", ["-n", "-u", USER, "sudo", "-n", "id"]);
      await t("the user's sudo, bounded as in the script", "sudo", ["-n", "-u", USER, "timeout", "-k", "0.1", "1", "sudo", "-n", "true"]);
      await t("cgroup of the runner", "sudo", ["-n", "cat", `/proc/${runner}/cgroup`]);
      await t("manager's scope", "sudo", ["-n", "bash", "-c", `cat /sys/fs/cgroup/user.slice/user-${uid}.slice/user@${uid}.service/init.scope/cgroup.procs; uptime; nproc; hostname; time getent hosts $(hostname)`]);
      await t("the script's own act, with its words", "sudo", ["-n", "-u", USER, "env", `XDG_RUNTIME_DIR=/run/user/${uid}`, "systemd-run", "--user", "--quiet", "--scope", "--collect", "sh", "-c",
        'unit="/user@$(id -u).service"; while IFS= read -r line; do case "$line" in "0::"*"$unit/"*) cgroup=${line#0::} ;; esac; done < /proc/self/cgroup; echo "cgroup=$cgroup"; f="/sys/fs/cgroup${cgroup%%"$unit/"*}$unit/init.scope/cgroup.procs"; echo "$f"; timeout -k 0.1 1 sudo -n sh -c \'set -eu; while read -r pid; do echo "pid $pid $(cat /proc/$pid/oom_score_adj)"; echo -400 > /proc/$pid/oom_score_adj; echo "now $(cat /proc/$pid/oom_score_adj)"; done < "$1"\' x "$f"; echo "exit $?"']);
    }
    return {
      folder, runner, pi, manager,
      scores: async () => ({ manager: await scoreOf(manager), runner: await scoreOf(runner), pi: await scoreOf(pi), tool: await scoreOf(tool) }),
      living: async () => ({ manager: await alive(manager), runner: await alive(runner), pi: await alive(pi) }),
      log: () => root('cat "$1"', join(folder, "diagnostics", REMOTE_RUNNER_PROCESS_STDERR_FILE)),
      end: async () => { await stop(); await over; },
    };
  }
  type Box = Awaited<ReturnType<typeof launch>>;
  const TODAY = { runner: 0, pi: 0, tool: 1000 };

  it.each([
    ["the service manager and the Runner go down together", {}, { manager: -400, runner: -400, pi: -400, tool: 1000 }],
    ["the same, on a pack with other arguments, another comment and other lines", { pack: "reworded" }, { manager: -400, runner: -400, pi: -400, tool: 1000 }],
    ["over SSH: as before", { ssh: true }, { manager: 100, ...TODAY }],
    ["sudo is refused: as before", { sudo: false }, { manager: 100, ...TODAY }],
    ["the Runner isn't under the user's service manager: as before, never the Runner alone", { outsideManager: true }, { manager: 100, ...TODAY }],
    ["an old pack: as before", { pack: "old" }, { manager: 100, runner: 0, pi: 0, tool: 0 }],
    ["the pack only mentions the raise in a comment", { pack: "comment" }, { manager: 100, runner: 0, pi: 0, tool: 0 }],
    ["the pack defines the raise but never uses it", { pack: "unused" }, { manager: 100, runner: 0, pi: 0, tool: 0 }],
    ["the pack writes the raise into a file, but doesn't hand it to Pi", { pack: "kept" }, { manager: 100, runner: 0, pi: 0, tool: 0 }],
    ["lower scores that are there already stay", { managerAt: -600, runnerAt: -500 }, { manager: -600, runner: -500, pi: -500, tool: 1000 }],
  ] as const)("%s", async (_name, options, expected) => {
    const box = await launch(options);
    try {
      expect(await box.scores()).toEqual(expected);
      expect(await box.log()).toBe("");
    } finally { await box.end(); }
  }, 120_000);

  /** Another service's processes at score 0, as a container's are. */
  const container = (box: { folder: string }) => root('systemd-run --quiet --wait --collect -p OOMPolicy=continue --slice="user-$1.slice" bash "$2/load.sh"', uid, box.folder);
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

  // The real Runner with its real event journal, connected to the server's real control plane. The provider is the fake
  // Codex app server. Its turn calls a tool of the server's, and a container's load fills the memory before the answer.
  realProcessIt("a turn of the real Runner goes on while a container's load fills the memory, and its record is whole", async () => {
    // The record of the run, the server's, the Runner's and the provider's, is written outside the user's home. Nothing here removes it.
    const controller = await mkdtemp(join(tmpdir(), "runner-oom-turn-")), runnerInstanceId = "runner-oom-turn";
    const records = await root('d=$(mktemp -d /var/tmp/runner-oom-turn-XXXXXX); chown "$1" "$d"; echo "$d"', USER);
    const box = await sandbox({}, runnerInstanceId, {}, { "paperclip-runnerd": defaultCapabilityRunnerdBinary(), codex: fakeCodexAppServer }, records);
    let core!: DurablePrpControlPlane, handle: ReturnType<typeof box.launcher> | undefined, tools = 0, runner = "";
    const server = createServer();
    const errors: unknown[] = [];
    const cleanup: Array<() => unknown> = [async () => {
      try {
        await box.stop();
      } catch (error) {
        errors.push(error);
        // The Runner may still be alive. Stop the disposable user's slice or move on to detach without waiting.
        await root('systemctl stop "user-$1.slice"', uid);
      }
      // The launcher still reads diagnostics and state as the test user. Let it finish before afterAll removes that user.
      await handle?.completion;
    }];
    try {
      server.on("upgrade", (request, socket, head) => core.handleUpgrade(request, socket, "/runner", head));
      await once(server.listen(0, "127.0.0.1"), "listening");
      const { port } = server.address() as { port: number };
      const bundle = createRunnerdCodexTransport({ runnerBinary: box.binary, runnerStateDirectory: join(records, "state"), stateDirectory: controller,
        runnerFilesystemRoot: join(box.folder, "filesystem"), sourceCodexHome: join(controller, "no-sign-in"),
        codexCommand: join(box.folder, "codex"), codexArgs: ["--state-file", join(records, "provider.json"), "--emit-tool-call"],
        runnerProcessLauncher: spec => {
          if (handle) throw new Error("The Runner was lost in the middle of the turn");
          return handle = box.launcher(spec);
        },
        prpIdentity: { runnerInstanceId, environmentLeaseId: "lease", runId: randomUUID(), normalizedSessionId: "session", turnId: "turn", itemId: "item" },
        controlPlaneRegistration: async authority => { core = authority; return { connectUrl: `ws://127.0.0.1:${port}/runner`, release: () => undefined }; },
      });
      // The fixture, not the transport, stops the process. Detach its controller first so close doesn't try
      // to suspend a Runner whose service manager we have just stopped.
      cleanup.push(() => bundle.detachControllerForRestart(), () => bundle.transport.close());
      bundle.transport.setServerRequestHandler(async () => {
        tools += 1;
        runner = await root('sed -n 2p "$1/identity"', records);
        await container(box);
        return { success: true, contentItems: [{ type: "inputText", text: JSON.stringify({ ok: true, task: { id: "task-1" } }) }] };
      });
      await bundle.transport.request("thread/start", { cwd: box.folder, dynamicTools: [{ name: "get_task_context", description: "Read the task.",
        inputSchema: { type: "object", properties: {}, additionalProperties: false } }] });
      await bundle.transport.request("turn/start", { input: [{ type: "text", text: "Read this task once." }] });
      let end: unknown;
      for await (const notice of bundle.transport.notifications()) if (notice.method === "turn/completed") { end = notice; break; }
      expect(end).toMatchObject({ params: { turn: { status: "completed" } } });
      // The server's stored journal of the run: no event is missing, and it ends with the turn's own end.
      const { committedEvents: events } = JSON.parse(await readFile(core.store.path, "utf8")) as typeof core.store.state;
      const types = events.map(event => event.eventType);
      expect(events.map(event => event.sourceSeq)).toEqual(events.map((_event, index) => index + 1));
      expect(types.filter(type => type.startsWith("semantic_tool.") || type.startsWith("turn.")))
        .toEqual(["turn.accepted", "turn.started", "semantic_tool.input", "semantic_tool.result", "turn.completed"]);
      expect(types.at(-1)).toBe("turn.completed");
      expect([tools, await alive(runner), await alive(box.manager)]).toEqual([1, true, true]);
      expect(await scoreOf(runner)).toBe(-400);
    } catch (error) {
      errors.push(error);
    } finally {
      // Close the transport and listener even if stopping fails. Report the first failure, including the turn itself.
      cleanup.push(
        () => server.closeAllConnections(),
        () => new Promise<void>((resolve, reject) => server.close(error => error ? reject(error) : resolve())),
      );
      for (const step of cleanup) {
        try { await step(); } catch (error) { errors.push(error); }
      }
    }
    if (errors.length) throw errors[0];
  }, 180_000);
});
