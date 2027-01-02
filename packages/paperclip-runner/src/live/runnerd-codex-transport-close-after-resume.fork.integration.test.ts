// Fork: a Runner is closed in order, and the same run goes on with a new one over the same journal. Then the host stops the sandbox
// before the next close reaches that Runner, as in an Emergency STOP. Who starts next lets go of such a session only if the close
// says that no order to suspend has reached it. The Runner is a real process; only the sandbox and the model are stand-ins.
import { spawn } from "node:child_process";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it } from "vitest";
import { NativeSessionCloseUnrecoverableError } from "../contracts/native-session-backend.js";
import type { RunnerProcessLaunchSpec, RunnerProcessResult } from "../control-plane/durable-prp-control-plane.js";
import { defaultCapabilityRunnerdBinary, expectTurnStarted, fakeCodex, fakeCodexArgs } from "../../test/support/runnerd-transport.js";
import { createCapabilityRunnerdCodexTransport } from "./runnerd-codex-transport.js";

it.each(["was closed in order once before", "had no close before"])("names no finished order for a Runner whose sandbox was stopped before its close (%s)", async history => {
  const directory = await mkdtemp(join(tmpdir(), "runnerd-close-after-resume-"));
  const children: ReturnType<typeof spawn>[] = [];
  const signal = (name: NodeJS.Signals) => { for (const { pid } of children) try { process.kill(pid!, name); } catch { /* already gone */ } };
  let stopped = false;
  const open = (resumeProviderSession?: { driverSessionId: string; providerSessionId: string }) => {
    const { transport } = createCapabilityRunnerdCodexTransport({
      runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: fakeCodex, codexArgs: fakeCodexArgs(directory), stateDirectory: directory,
      prpIdentity: { runnerInstanceId: "runner", environmentLeaseId: "lease", runId: "run", normalizedSessionId: "session", turnId: "turn", itemId: "item" },
      lifecyclePolicy: { mode: "warm", idleTimeoutMs: 60_000 },
      runnerProcessLauncher: (spec: RunnerProcessLaunchSpec) => {
        const child = spawn(spec.command, [...spec.args], { cwd: spec.cwd, env: spec.environment, stdio: "ignore" });
        children.push(child);
        return { child, isExitConfirmed: () => child.exitCode !== null || child.signalCode !== null,
          completion: new Promise<RunnerProcessResult>((resolve, reject) => {
            child.once("error", reject).once("exit", (code, exitSignal) => resolve({ code, signal: exitSignal, stdout: "", stderr: "" }));
          }) };
      },
      readRunnerState: async () => {
        if (stopped) throw Object.assign(new Error("the sandbox is stopped"), { sandboxStopConfirmed: true });
        return JSON.parse(await readFile(join(directory, "runner", "runner-state.json"), "utf8")) as Record<string, unknown>;
      },
      ...(resumeProviderSession ? { resumeProviderSession } : {}),
    });
    transport.setServerRequestHandler(async () => ({ success: true, contentItems: [] }));
    return transport;
  };
  const suspends = async () => (JSON.parse(await readFile(join(directory, "control-plane", "control-plane-state.json"), "utf8")) as { commands: { type: string; status: string }[] })
    .commands.filter(({ type }) => type === "runner.suspend").map(({ status }) => status);
  try {
    let transport = open();
    const { id, sessionId } = (await transport.request("thread/start", { cwd: directory, dynamicTools: [] })).thread as { id: string; sessionId: string };
    if (history === "was closed in order once before") {
      await transport.close("the run is interrupted");
      transport = open({ driverSessionId: id, providerSessionId: sessionId });
      await transport.request("thread/read", {});
    }
    await transport.request("turn/start", { input: [{ type: "text", text: "Go on." }] });
    await expectTurnStarted(transport.notifications()[Symbol.asyncIterator]());
    expect(await suspends(), "the order that ended the first Runner").toEqual(history === "was closed in order once before" ? ["completed"] : []);

    stopped = true;
    signal("SIGSTOP");
    const error = await transport.close("the warm session ends", { retainUnsettledRemoteRunner: true }).then(() => null, (reason: unknown) => reason);
    expect(error).toBeInstanceOf(NativeSessionCloseUnrecoverableError);
    const { settlement } = error as NativeSessionCloseUnrecoverableError;
    expect(settlement).toMatchObject({ runnerRetained: true, runnerSuspended: false });
    expect((settlement?.suspensionState as { commandStatus?: string | null }).commandStatus ?? "no order").toMatch(/^(no order|pending)$/);
  } finally {
    signal("SIGCONT");
    signal("SIGKILL");
    await rm(directory, { recursive: true, force: true });
  }
}, 60_000);
