// Fork-only guards (Smarty-Pants-Inc/paperclip). Upstream's execution-target
// test files stay byte for byte; fork guards for execution-target.ts live here.
//
// Guards: 7e618120 "Keep controller environment out of remote adapter commands"
// and 617d575f "Keep explicit guest bindings in adapter preparation", as merged
// with upstream 1a9ef40a "give remote commands only the run's own environment".
//
// After 1a9ef40a the adapters pass the run's own environment (from
// adapterExecutionTargetSetupEnv) to remote command checks, hello probes and
// version checks, without a separate localEnv. That map is isolated: it holds
// no copy of the controller's environment, so an explicit PATH or HOME in it is
// a guest binding even when it equals the controller's value, and it must reach
// the sandbox or SSH command. Untagged maps keep the legacy compatibility
// filter (controller-equal identity entries are dropped). The SSH client lookup
// stays upstream's: it resolves `ssh` on the controller with the controller PATH.
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const serverUtilsMock = vi.hoisted(() => ({
  runChildProcess: vi.fn(),
  ensureCommandResolvable: vi.fn(),
}));

vi.mock("./server-utils.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("./server-utils.js")>();
  return {
    ...actual,
    runChildProcess: serverUtilsMock.runChildProcess,
    ensureCommandResolvable: serverUtilsMock.ensureCommandResolvable,
  };
});

import {
  adapterExecutionTargetSetupEnv,
  ensureAdapterExecutionTargetCommandResolvable,
  runAdapterExecutionTargetProcess,
  type AdapterExecutionTarget,
  type AdapterSandboxExecutionTarget,
} from "./execution-target.js";

const CONTROLLER_PATH = "/controller/bin:/usr/bin:/bin";
const CONTROLLER_HOME = "/home/controller";

function okResult() {
  return {
    exitCode: 0,
    signal: null,
    timedOut: false,
    stdout: "/usr/local/bin/pi\n",
    stderr: "",
    pid: null,
    startedAt: new Date().toISOString(),
  };
}

function sandboxTarget(): { target: AdapterSandboxExecutionTarget; execute: ReturnType<typeof vi.fn> } {
  const execute = vi.fn(async () => okResult());
  return {
    execute,
    target: { kind: "remote", transport: "sandbox", remoteCwd: "/workspace", timeoutMs: 30_000, runner: { execute } },
  };
}

const sshTarget: AdapterExecutionTarget = {
  kind: "remote",
  transport: "ssh",
  remoteCwd: "/srv/work",
  spec: {
    host: "guest.example",
    port: 22,
    username: "agent",
    remoteWorkspacePath: "/srv/work",
    remoteCwd: "/srv/work",
    privateKey: null,
    knownHosts: null,
    strictHostKeyChecking: true,
  },
};

// The run's own bindings: explicit PATH and HOME equal to the controller's.
function ownEnv(): Record<string, string> {
  return { PATH: CONTROLLER_PATH, HOME: CONTROLLER_HOME, PI_PROFILE: "guest" };
}

function hostMergedEnv(): Record<string, string> {
  return { ...process.env as Record<string, string>, ...ownEnv() };
}

describe("fork guard: explicit PATH/HOME equal to the controller's survive isolated remote maps", () => {
  beforeEach(() => {
    vi.stubEnv("PATH", CONTROLLER_PATH);
    vi.stubEnv("HOME", CONTROLLER_HOME);
    serverUtilsMock.runChildProcess.mockReset().mockResolvedValue(okResult());
    serverUtilsMock.ensureCommandResolvable.mockReset().mockResolvedValue(undefined);
  });

  afterEach(() => {
    vi.unstubAllEnvs();
  });

  it("sandbox command check: the isolated setup map keeps explicit PATH and HOME", async () => {
    const { target, execute } = sandboxTarget();
    const setupEnv = await adapterExecutionTargetSetupEnv(target, ownEnv(), hostMergedEnv());

    await ensureAdapterExecutionTargetCommandResolvable("pi", target, "/local/cwd", setupEnv);

    expect(execute).toHaveBeenCalledTimes(1);
    expect(execute.mock.calls[0]![0]).toMatchObject({
      command: "sh",
      args: ["-c", "command -v 'pi'"],
      env: { PATH: CONTROLLER_PATH, HOME: CONTROLLER_HOME, PI_PROFILE: "guest" },
    });
  });

  it("sandbox hello/version probe: the isolated setup map keeps explicit PATH and HOME", async () => {
    const { target, execute } = sandboxTarget();
    const setupEnv = await adapterExecutionTargetSetupEnv(target, ownEnv(), hostMergedEnv());

    await runAdapterExecutionTargetProcess("run-hello", target, "pi", ["--version"], {
      cwd: "/local/cwd",
      env: setupEnv as Record<string, string>,
      timeoutSec: 20,
      graceSec: 5,
      onLog: async () => {},
    });

    expect(execute).toHaveBeenCalledTimes(1);
    expect(execute.mock.calls[0]![0].env).toMatchObject({ PATH: CONTROLLER_PATH, HOME: CONTROLLER_HOME, PI_PROFILE: "guest" });
  });

  it("ssh hello/version probe: the isolated setup map keeps explicit PATH and HOME", async () => {
    const setupEnv = await adapterExecutionTargetSetupEnv(sshTarget, ownEnv(), hostMergedEnv());

    await runAdapterExecutionTargetProcess("run-ssh", sshTarget, "pi", ["--version"], {
      cwd: "/local/cwd",
      env: setupEnv as Record<string, string>,
      timeoutSec: 20,
      graceSec: 5,
      onLog: async () => {},
    });

    expect(serverUtilsMock.runChildProcess).toHaveBeenCalledTimes(1);
    expect(serverUtilsMock.runChildProcess.mock.calls[0]![3].env).toMatchObject({
      PATH: CONTROLLER_PATH,
      HOME: CONTROLLER_HOME,
      PI_PROFILE: "guest",
    });
  });

  it("ssh command check keeps upstream's controller-side SSH client lookup", async () => {
    const setupEnv = await adapterExecutionTargetSetupEnv(sshTarget, ownEnv(), hostMergedEnv());

    await ensureAdapterExecutionTargetCommandResolvable("pi", sshTarget, "/local/cwd", setupEnv);

    expect(serverUtilsMock.ensureCommandResolvable).toHaveBeenCalledTimes(1);
    const [command, , lookupEnv, opts] = serverUtilsMock.ensureCommandResolvable.mock.calls[0]!;
    expect(command).toBe("pi");
    expect(lookupEnv).toEqual({ PATH: CONTROLLER_PATH });
    expect(opts.remoteExecution).toMatchObject({ host: "guest.example" });
  });

  it("a caller-supplied localEnv still selects the empty baseline (7e618120)", async () => {
    const { target, execute } = sandboxTarget();

    await ensureAdapterExecutionTargetCommandResolvable("pi", target, "/local/cwd", ownEnv(), {
      localEnv: hostMergedEnv(),
    });

    expect(execute.mock.calls[0]![0].env).toMatchObject({ PATH: CONTROLLER_PATH, HOME: CONTROLLER_HOME });
  });

  it("an untagged map without localEnv keeps the legacy filter for controller-equal identity entries", async () => {
    const { target, execute } = sandboxTarget();

    await ensureAdapterExecutionTargetCommandResolvable("pi", target, "/local/cwd", ownEnv());
    await runAdapterExecutionTargetProcess("run-legacy", target, "pi", ["--version"], {
      cwd: "/local/cwd",
      env: ownEnv(),
      timeoutSec: 20,
      graceSec: 5,
      onLog: async () => {},
    });

    for (const call of execute.mock.calls) {
      expect(call[0].env).toEqual({ PI_PROFILE: "guest" });
    }
  });

  it("a local target still receives the host-merged map unchanged", async () => {
    const local = hostMergedEnv();
    const setupEnv = await adapterExecutionTargetSetupEnv(null, ownEnv(), local);
    expect(setupEnv).toBe(local);

    await runAdapterExecutionTargetProcess("run-local", null, "pi", ["--version"], {
      cwd: "/local/cwd",
      env: setupEnv as Record<string, string>,
      timeoutSec: 20,
      graceSec: 5,
      onLog: async () => {},
    });

    expect(serverUtilsMock.runChildProcess.mock.calls[0]![3].env).toBe(local);
  });
});
