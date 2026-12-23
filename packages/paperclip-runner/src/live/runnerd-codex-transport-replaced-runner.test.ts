// Fork-only: after an in-run recovery the controller learns how the replaced
// runnerd ended as bounded fields, never its output, and only once the
// replacement is watched.
import { spawn } from "node:child_process";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it, vi } from "vitest";
import type { RunnerProcessLaunchSpec, RunnerProcessResult } from "../control-plane/durable-prp-control-plane.js";
import { createCapabilityRunnerdCodexTransport, type CapabilityRunnerdCodexTransportOptions } from "./runnerd-codex-transport.js";
import { defaultCapabilityRunnerdBinary, fakeCodex, fakeCodexArgs } from "../../test/support/runnerd-transport.js";

const RESTORED = "runner process restored its durable PRP session";

async function withRecoveringRunner(
  stderr: string,
  onRunnerReplaced: NonNullable<CapabilityRunnerdCodexTransportOptions["onRunnerReplaced"]>,
  body: (runner: { kill(index: number): void; restored(): number; diagnostics(): readonly string[]; failure(): unknown }) => Promise<void>,
): Promise<void> {
  const directory = await mkdtemp(join(tmpdir(), "runnerd-replaced-runner-"));
  const children: ReturnType<typeof spawn>[] = [];
  const exits: Promise<void>[] = [];
  const launch = vi.fn((spec: RunnerProcessLaunchSpec) => {
    const child = spawn(spec.command, [...spec.args], { cwd: spec.cwd, env: spec.environment, stdio: "ignore" });
    children.push(child);
    exits.push(new Promise(resolveExit => child.once("exit", () => resolveExit())));
    return {
      child,
      completion: new Promise<RunnerProcessResult>((resolveExit, rejectExit) => {
        child.once("error", rejectExit);
        child.once("exit", (code, signal) => resolveExit({ code, signal, stdout: "", stderr }));
      }),
      isExitConfirmed: () => child.exitCode !== null || child.signalCode !== null,
    };
  });
  const bundle = createCapabilityRunnerdCodexTransport({
    runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: fakeCodex,
    codexArgs: fakeCodexArgs(directory), stateDirectory: directory,
    lifecyclePolicy: { mode: "warm", idleTimeoutMs: 60_000 },
    runnerReconnectGraceMs: 5_000, runnerProcessLauncher: launch, onRunnerReplaced,
  });
  let failure: unknown = null;
  try {
    await bundle.transport.request("thread/start", { cwd: directory });
    void (async () => {
      for await (const _event of bundle.transport.notifications()) {}
    })().catch(error => { failure = error; });
    await body({
      kill: index => children[index]!.kill("SIGKILL"),
      restored: () => bundle.evidence().diagnostics.filter(line => line === RESTORED).length,
      diagnostics: () => bundle.evidence().diagnostics,
      failure: () => failure,
    });
  } finally {
    const providerPid = bundle.evidence().codexPid;
    if (providerPid) { try { process.kill(providerPid, "SIGKILL"); } catch {} }
    await bundle.transport.detachControllerForRestart!();
    for (const child of children) child.kill("SIGKILL");
    await Promise.all(exits);
    await rm(directory, { recursive: true, force: true });
  }
}

it("gives the controller how a replaced runnerd ended, never what it wrote", async () => {
  const registered = "registered-opaque-value-5d81c0e2";
  const replaced = vi.fn();
  await withRecoveringRunner(`paperclip-runnerd: Codex provider failed: ${registered}`, replaced, async runner => {
    runner.kill(0);
    await vi.waitFor(() => expect(replaced).toHaveBeenCalledTimes(1), { timeout: 4_000 });
    expect(runner.restored()).toBe(1);
    expect(replaced.mock.calls).toEqual([[{ code: null, signal: "SIGKILL" }]]);
    expect(JSON.stringify(replaced.mock.calls)).not.toContain(registered);
    // Its output takes the run-log path every Runner diagnostic takes.
    expect(runner.diagnostics().some(line => line.includes(registered))).toBe(true);
    expect(runner.failure()).toBeNull();
  });
}, 20_000);

it("keeps watching the replacement when reporting how its predecessor ended throws", async () => {
  let reports = 0;
  await withRecoveringRunner("", () => { reports += 1; throw new Error("reporting failed"); }, async runner => {
    runner.kill(0);
    await vi.waitFor(() => expect(reports).toBe(1), { timeout: 4_000 });
    // Only a watched replacement is recovered when it is lost in turn.
    runner.kill(1);
    await vi.waitFor(() => expect(runner.restored()).toBe(2), { timeout: 4_000 });
    expect(reports).toBe(2);
    expect(runner.failure()).toBeNull();
  });
}, 20_000);
