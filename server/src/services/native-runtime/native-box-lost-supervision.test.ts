import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { createRemoteRunnerProcessLauncher } from "./native-session-executor.js";

// R0d RED4 stall, at the source: with the connection gone, the supervision probe's Boat call failed (404). A 404 from
// a command call is NOT proof the box is gone (a missing command answers the same), so only the provider's exact
// inspection of the lease's box (deleted, or stopped: it runs nothing) may make it a box loss; anything else keeps the
// original supervision failure.
function launch(sandboxState: (() => Promise<string | undefined>) | undefined) {
  let nonce = "";
  const ok = { exitCode: 0, signal: null, timedOut: false, stdout: "", stderr: "" };
  const execute = vi.fn(async (input: { args?: string[] }) => {
    const label = input.args?.[2];
    if (label === "paperclip-runner-launch") { nonce = input.args![4]!; return ok; }
    if (label === "paperclip-runner-process-identity") return { ...ok, stdout: `${nonce}\n4321\n2026-09-06T00:00:00.000Z\nrunner-remote\n` };
    throw new Error("Boat API call failed (404)");
  });
  const handle = createRemoteRunnerProcessLauncher({
    target: { kind: "remote", transport: "sandbox", environmentId: "environment", leaseId: "lease", remoteCwd: "/workspace",
      ...(sandboxState ? { inspectRunnerSandbox: sandboxState } : {}) } as never,
    runner: { execute } as never, remoteBinary: "/runtime/runnerd", processIdentityPath: "/runtime/identity",
    stateDirectory: "/runtime", diagnosticsDirectory: "/runtime/diagnostics", runnerInstanceId: "runner-remote",
  })({ command: "/controller/runnerd", args: [], cwd: "/controller", environment: {}, isRunnerConnected: () => false });
  const outcome = handle.completion.then(() => null, (error: Error) => error);
  const failure = (async () => { await vi.advanceTimersByTimeAsync(60_000); return outcome; })();
  return { handle, failure };
}

describe("supervision of a runner whose connection is gone", () => {
  beforeEach(() => { vi.useFakeTimers(); });
  afterEach(() => { vi.useRealTimers(); });

  it.each([["destroyed"], ["stopped"]])("names the box lost when the provider's inspection says its box is %s", async state => {
    const inspect = vi.fn(async () => state);
    const { handle, failure } = launch(inspect);
    const error = await failure;
    expect(error?.message).toMatch(/^runner_sandbox_lost: /);
    expect((error as { code?: string }).code).toBe("runner_sandbox_lost");
    expect(inspect).toHaveBeenCalledTimes(1);
    expect(handle.isExitConfirmed?.()).toBe(false);
  });

  it.each([["active"], ["unknown"], [undefined]])("keeps the supervision failure when the box is %s", async state => {
    const { failure } = launch(async () => state);
    expect((await failure)?.message).not.toMatch(/runner_sandbox_lost/);
  });

  it("keeps the supervision failure when the inspection fails or there is none", async () => {
    expect((await launch(async () => { throw new Error("plugin down"); }).failure)?.message).not.toMatch(/runner_sandbox_lost/);
    expect((await launch(undefined).failure)?.message).not.toMatch(/runner_sandbox_lost/);
  });
});
