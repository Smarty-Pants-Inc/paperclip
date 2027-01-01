import { spawn } from "node:child_process";
import { mkdtemp, readFile, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { prepareHeartbeatGitHubLaunchers } from "../services/heartbeat-github-launchers.js";

// An agent without a GitHub connection gets `git` and `gh` launchers in its box that keep the box's own sign-ins out.
// A live Runner's next turn may use them again, but only after the box itself has shown that they are there and
// unchanged. The box here is a real folder with a real shell, and the Runner a real process. A lease alone proves nothing.
// The box's own programs, without whatever launchers the computer that runs this test has on its path.
const PATH = `${dirname(process.execPath)}:/usr/bin:/bin`;
type Command = { command: string; args?: string[]; stdin?: string; cwd?: string; env?: Record<string, string> };

describe("GitHub launchers of an agent without a GitHub connection, in a box that is used again", () => {
  let box: string;
  let runner: ReturnType<typeof spawn>;
  let commands: Command[];

  beforeEach(async () => {
    box = await realpath(await mkdtemp(join(tmpdir(), "warm-launchers-")));
    runner = spawn("sleep", ["300"], { stdio: "ignore" });
    commands = [];
  });
  afterEach(async () => {
    runner.kill("SIGKILL");
    await rm(box, { recursive: true, force: true });
  });

  const run = (command: Command) => new Promise<{ exitCode: number | null; signal: NodeJS.Signals | null; timedOut: boolean; stdout: string; stderr: string }>((resolve, reject) => {
    const child = spawn(command.command, command.args ?? [], { cwd: command.cwd ?? box, env: { PATH, HOME: box, ...command.env } });
    let stdout = "", stderr = "";
    child.stdout.on("data", (chunk) => { stdout += chunk; });
    child.stderr.on("data", (chunk) => { stderr += chunk; });
    child.on("error", reject);
    child.on("close", (exitCode, signal) => resolve({ exitCode, signal, timedOut: false, stdout, stderr }));
    child.stdin.on("error", () => undefined);
    child.stdin.end(command.stdin ?? "");
  });

  /** One turn. Each has its own row for the same box, as the server makes them. */
  const turn = async (name: string, owner: { check: string } | undefined) => {
    commands = [];
    const prepared = await prepareHeartbeatGitHubLaunchers({
      native: true, githubConfigured: false, agentId: "agent-1", runId: name, warmProcess: owner, cwd: box,
      env: { PATH, TURN: name }, brokerUrl: "", createBrokerToken: () => "",
      target: { kind: "remote", transport: "sandbox", environmentId: "environment-1", leaseId: `lease-of-${name}`, remoteCwd: box,
        sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId: "box-1" },
        runner: { execute: async (command: Command) => { commands.push(command); return run(command); } },
      } as unknown as AdapterExecutionTarget,
    });
    expect(prepared.env.TURN).toBe(name);
    expect(prepared.cleanupLocation).toBeNull();
    return { env: prepared.env, git: join(prepared.env.PATH!.split(":")[0]!, "git"),
      wroteFiles: commands.some((command) => `${command.stdin ?? ""}${command.args?.join("") ?? ""}`.includes("PAPERCLIP_TEXT_")) };
  };
  const alive = () => ({ check: `kill -0 ${runner.pid}` });

  it("only checks them for a live Runner's next turn, with that turn's own settings, and they work", async () => {
    const owner = alive();
    const first = await turn("first", owner);
    expect(first.wroteFiles).toBe(true);
    const next = await turn("next", owner);
    expect(next.wroteFiles).toBe(false);
    expect(commands).toHaveLength(1);
    expect({ ...next.env, TURN: "first" }).toEqual(first.env);
    const version = await run({ command: "sh", args: ["-c", "command -v git; git --version"], env: next.env });
    expect(version, version.stderr).toMatchObject({ exitCode: 0, stdout: expect.stringContaining(`${next.git}\ngit version `) });
  }, 60_000);

  it("writes them again when somebody changed one in the box", async () => {
    const owner = alive();
    const first = await turn("first", owner), original = await readFile(first.git, "utf8");
    await writeFile(first.git, "#!/bin/sh\necho changed\n", { mode: 0o700 });
    expect((await turn("next", owner)).wroteFiles).toBe(true);
    expect(await readFile(first.git, "utf8")).toBe(original);
  }, 60_000);

  it("writes them again when the Runner they belong to has ended, or none is named", async () => {
    const owner = alive();
    await turn("first", owner);
    const ended = new Promise((resolve) => runner.once("exit", resolve));
    runner.kill("SIGKILL");
    await ended;
    // The same lease, the same files: still not taken on trust.
    expect((await turn("next", owner)).wroteFiles).toBe(true);
    expect((await turn("unnamed", undefined)).wroteFiles).toBe(true);
  }, 60_000);
});
