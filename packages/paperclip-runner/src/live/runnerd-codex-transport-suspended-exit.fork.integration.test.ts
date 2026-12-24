import { spawn } from "node:child_process";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it, vi } from "vitest";
import type * as durableControlPlane from "../control-plane/durable-prp-control-plane.js";
import { createCapabilityRunnerdCodexTransport } from "./runnerd-codex-transport.js";
import { defaultCapabilityRunnerdBinary, fakeCodex, fakeCodexArgs } from "../../test/support/runnerd-transport.js";

/**
 * A Boat runner is launched and supervised by the server's remote process
 * launcher. That handle reports every process exit with `code: null` and the
 * durable lifecycle in stderr (`runner_remote_process_exited lifecycle=...`),
 * and has no in-place restart. This fixture keeps the real runnerd and the
 * loopback control plane, but gives the transport that remote handle shape.
 */
it("keeps a suspended close from failing the next Boat-style attempt", async () => {
  const root = await mkdtemp(join(tmpdir(), "runnerd-boat-suspended-exit-"));
  const runnerPath = join(root, "runner", "runner-state.json");
  const identity = {
    runnerInstanceId: "boat-suspended-runner",
    environmentLeaseId: "boat-suspended-lease",
    runId: "boat-suspended-run",
    normalizedSessionId: "boat-suspended-session",
    turnId: "boat-suspended-turn",
    itemId: "boat-suspended-item",
  };
  const remoteHandleLauncher = (spec: durableControlPlane.RunnerProcessLaunchSpec) => {
    const child = spawn(spec.command, [...spec.args], {
      cwd: spec.cwd,
      env: spec.environment,
      stdio: "ignore",
    });
    let exited = false;
    const completion = new Promise<durableControlPlane.RunnerProcessResult>((resolveExit, rejectExit) => {
      child.once("error", rejectExit);
      child.once("exit", async () => {
        exited = true;
        let lifecycle = "unavailable";
        try {
          lifecycle = String(JSON.parse(await readFile(runnerPath, "utf8")).lifecycle ?? lifecycle);
        } catch { /* A real probe reports unavailable when the state cannot be read. */ }
        resolveExit({
          code: null,
          signal: null,
          stdout: "",
          stderr: `runner_remote_process_exited lifecycle=${lifecycle}`,
        });
      });
    });
    return {
      child,
      completion,
      isExitConfirmed: () => exited,
      requestExitVerification: () => undefined,
    };
  };
  const options = {
    runnerBinary: defaultCapabilityRunnerdBinary(),
    codexCommand: fakeCodex,
    codexArgs: fakeCodexArgs(root),
    stateDirectory: root,
    readRunnerState: async () => JSON.parse(await readFile(runnerPath, "utf8")),
    runnerProcessLauncher: remoteHandleLauncher,
    // A Boat runner uses the sandbox provider-ingress transport; its startup
    // failure code is runner_ingress_unavailable. The loopback core still
    // carries the real runner and durable journals for this fixture.
    controlPlaneRegistration: async (authority: durableControlPlane.DurablePrpControlPlane) => {
      await authority.start();
      return {
        connectUrl: authority.connectUrl,
        startupFailureCode: "runner_ingress_unavailable" as const,
        release: () => undefined,
      };
    },
  };
  const kill = (pid: number | null | undefined) => {
    if (!pid) return;
    try { process.kill(pid, "SIGKILL"); } catch (error) { if ((error as NodeJS.ErrnoException).code !== "ESRCH") throw error; }
  };
  const first = createCapabilityRunnerdCodexTransport({ ...options, prpIdentity: identity });
  let resumed: ReturnType<typeof createCapabilityRunnerdCodexTransport> | undefined;
  try {
    const opened = await first.transport.request("thread/start", { cwd: tmpdir(), dynamicTools: [] });
    const openedThread = opened.thread as { id: string; sessionId: string };
    const thread = { id: openedThread.id, sessionId: openedThread.sessionId };
    await first.transport.close();

    // Freeze right after the runner journaled the suspend; the controller has
    // not observed its result. The next attempt's runner settles it and exits
    // with lifecycle=suspended before accepting any command of this attempt.
    const controlPath = join(root, "control-plane", "control-plane-state.json");
    const control = JSON.parse(await readFile(controlPath, "utf8"));
    const suspend = control.commands.findLast((command: { type: string }) => command.type === "runner.suspend");
    expect(suspend).toMatchObject({ status: "completed" });
    Object.assign(suspend, { status: "pending", result: null });
    await writeFile(controlPath, JSON.stringify(control));
    const runner = JSON.parse(await readFile(runnerPath, "utf8"));
    runner.processedCommands[suspend.commandId] = {
      ...runner.processedCommands[suspend.commandId],
      status: "pending",
      result: { code: "execution_indeterminate", message: "command was journaled before its effect" },
    };
    runner.lifecycle = "ready";
    runner.pendingTerminalDelivery = null;
    await writeFile(runnerPath, JSON.stringify(runner));

    resumed = createCapabilityRunnerdCodexTransport({
      ...options,
      prpIdentity: identity,
      resumeProviderSession: { driverSessionId: thread.id, providerSessionId: thread.sessionId },
    });
    const read = await resumed.transport.request("thread/read", {});
    expect(read.thread).toMatchObject(thread);
  } finally {
    await Promise.allSettled([first.transport.close(), resumed?.transport.close()]);
    for (const bundle of [first, resumed]) {
      const evidence = bundle?.evidence();
      kill(evidence?.runnerPid);
      kill(evidence?.providerPid);
    }
    await vi.waitFor(() => undefined);
    await rm(root, { recursive: true, force: true });
  }
}, 60_000);
