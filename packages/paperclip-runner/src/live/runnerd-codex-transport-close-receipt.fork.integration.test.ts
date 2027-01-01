import { spawn } from "node:child_process";
import { mkdtemp, readFile, rename, rm } from "node:fs/promises";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it, vi } from "vitest";
import type { DurablePrpControlPlane, RunnerProcessLaunchSpec, RunnerProcessResult } from "../control-plane/durable-prp-control-plane.js";
import { createCapabilityRunnerdCodexTransport } from "./runnerd-codex-transport.js";
import { defaultCapabilityRunnerdBinary, expectTurnStarted, fakeCodex, fakeCodexArgs } from "../../test/support/runnerd-transport.js";

// The receipt of a close (onCloseSettled) lets another controller take the conversation up at once, so it may only be given
// when the Runner suspended, the settled checkpoint is saved and the Runner is gone. Real Runner, real PRP socket; the provider
// is a fixture. A close without it may still say that the Runner is gone (onRunnerGone), unless its checkpoint can be saved again.
const closes = {
  "after a completed turn": { provider: [], receipts: 1, gone: 0 },
  "after a Runner that confirmed its last events only once it was asked to suspend": { provider: [], receipts: 1, gone: 0 },
  "after a failed turn": { provider: ["--fail-turn-immediately"], receipts: 1, gone: 0 },
  "after a checkpoint that was saved only the second time": { provider: [], receipts: 1, gone: 0 },
  "after a checkpoint that was never saved": { provider: [], receipts: 0, gone: 0 },
  "after the Runner was lost in its turn": { provider: ["--linger-after-turn-start"], receipts: 0, gone: 1 },
  "that could not release its route, while its controller still wrote its journal": { provider: [], receipts: 0, gone: 0 },
  "that could not release its route, and nothing else": { provider: [], receipts: 0, gone: 1 },
  "after a Runner that stopped answering, whose stop was refused": { provider: [], receipts: 0, gone: 0 },
  "that keeps the state in the caller's directory, without checkpoints": { provider: [], receipts: 1, gone: 0 },
  "that keeps the state only in its own temporary directory, which it removes": { provider: [], receipts: 0, gone: 1 },
} as const;
const refusedRelease = "that could not release its route";
const lateAnswer: keyof typeof closes = "after a Runner that confirmed its last events only once it was asked to suspend";
const refusedStop: keyof typeof closes = "after a Runner that stopped answering, whose stop was refused";

it.skipIf(process.platform === "win32").each(Object.keys(closes) as (keyof typeof closes)[])("gives a close its receipt only with a suspended Runner and a saved checkpoint: %s", async close => {
  const checkpoints = !close.startsWith("that keeps the state");
  const root = await mkdtemp(join(tmpdir(), "runner-close-receipt-"));
  const steps: string[] = [];
  let commands = () => [] as readonly { type: string }[];
  let refusedSaves = close === "after a checkpoint that was saved only the second time" ? 1
    : close === "after a checkpoint that was never saved" ? Number.POSITIVE_INFINITY : 0;
  const bundle = createCapabilityRunnerdCodexTransport({
    runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: fakeCodex, codexArgs: fakeCodexArgs(root, ...closes[close].provider),
    stateDirectory: close === "that keeps the state only in its own temporary directory, which it removes" ? undefined : root,
    controlPlaneRegistration: !checkpoints ? undefined : async authority => {
      await authority.start();
      commands = () => authority.store.state.commands;
      return {
        release: async () => {
          if (!close.startsWith(refusedRelease)) return;
          if (closes[close].gone === 0) authority.drainPendingConnectionProcessing = () => new Promise(() => {});
          throw new Error("fixture: route release failed");
        },
        checkpoint: async settlement => {
          if (settlement === "settled" && refusedSaves-- > 0) { steps.push("save refused"); throw new Error("fixture: checkpoint storage unavailable"); }
          steps.push(`saved ${settlement}`);
        },
        ...(close === refusedStop ? { retireRunner: async () => false } : {}),
      };
    },
    onCloseSettled: () => { steps.push("receipt"); },
    onRunnerGone: () => { steps.push("gone"); },
    onCloseTimings: () => { steps.push("timings"); },
  });
  const { transport } = bundle;
  const receipts = () => steps.filter(step => step === "receipt").length;
  let runnerPid: number | null = null;
  try {
    transport.setServerRequestHandler(async () => ({ success: true, contentItems: [] }));
    await transport.request("initialize", {});
    await transport.request("thread/start", { cwd: tmpdir(), dynamicTools: [] });
    await transport.request("turn/start", { input: [{ type: "text", text: "Finish the task." }] });
    const notifications = transport.notifications()[Symbol.asyncIterator]();
    await expectTurnStarted(notifications);
    runnerPid = bundle.evidence().runnerPid;
    expect(runnerPid).not.toBeNull();
    if (close === "after the Runner was lost in its turn") {
      process.kill(runnerPid!, "SIGKILL");
      await vi.waitFor(() => expect(bundle.evidence().runnerExited).toBe(true), { timeout: 5_000, interval: 20 });
    } else {
      for (let ended = false; !ended;) {
        const next = await notifications.next();
        expect(next.done).not.toBe(true);
        ended = next.value.method === "turn/completed";
      }
    }
    expect(steps).toEqual([]);
    if (close === refusedStop) process.kill(runnerPid!, "SIGSTOP");
    if (close === lateAnswer) process.kill(runnerPid!, "SIGSTOP");
    const closing = transport.close().then(() => "closed", error => String(error));
    if (close === lateAnswer) {
      await vi.waitFor(() => expect(commands().some(command => command.type === "runner.suspend")).toBe(true), { timeout: 20_000, interval: 5 });
      process.kill(runnerPid!, "SIGCONT");
    }
    const first = await closing;
    if (refusedSaves > 0 || close === "after a checkpoint that was saved only the second time") {
      expect(first).toContain("fixture: checkpoint storage unavailable");
      expect(receipts()).toBe(0);
      const second = await transport.close().then(() => "closed", error => String(error));
      if (refusedSaves > 0) expect(second).toContain("fixture: checkpoint storage unavailable");
      else expect(second).toBe("closed");
    } else if (close.startsWith(refusedRelease)) {
      expect(first).toContain(closes[close].gone ? "fixture: route release failed" : "Controller journal drain timed out");
      expect(bundle.evidence().runnerExited).toBe(true);
    } else expect(first).toBe("closed");
    expect(receipts()).toBe(closes[close].receipts);
    // Told just after the close, which does not wait for it.
    if (closes[close].gone) await vi.waitFor(() => expect(steps).toContain("gone"), { timeout: 5_000, interval: 10 });
    else {
      // A probe that would tell it has long answered by then.
      if (close.startsWith(refusedRelease)) await new Promise(resolve => setTimeout(resolve, 1_000));
      expect(steps).not.toContain("gone");
    }
    if (receipts() && checkpoints) expect(steps.slice(0, steps.indexOf("receipt"))).toContain("saved settled");
    else if (close !== "that could not release its route, and nothing else") expect(steps).not.toContain("saved settled");
    // What a crash stop reports as well, and why it is no receipt.
    if (close === "after the Runner was lost in its turn") expect(steps).toContain("timings");
    if (close === refusedStop) expect(bundle.evidence().runnerExited).toBe(false);
  } finally {
    refusedSaves = 0;
    if (close === lateAnswer && runnerPid) try { process.kill(runnerPid, "SIGCONT"); } catch { /* already gone */ }
    if (close === refusedStop && runnerPid) { process.kill(runnerPid, "SIGCONT"); process.kill(runnerPid, "SIGTERM"); }
    await transport.close().catch(() => {});
    await rm(root, { recursive: true, force: true });
  }
}, 45_000);

// A controller that took a Runner over has no handle to wait on. It can only probe, and its stop signal can fail to arrive.
const takenOver = { "that ended": 1, "that still lives": 0, "that cannot be probed any more": 0 } as const;

it.skipIf(process.platform === "win32").each(Object.keys(takenOver) as (keyof typeof takenOver)[])("gives the close of a Runner taken over from another controller its receipt only when it is gone: %s", async end => {
  const root = await mkdtemp(join(tmpdir(), "runner-adopted-receipt-"));
  let authority: DurablePrpControlPlane | null = null;
  const server = createServer();
  server.on("upgrade", (request, socket, head) => {
    if (authority) authority.handleUpgrade(request, socket, "/runner", head);
    else socket.destroy();
  });
  await new Promise<void>(listening => server.listen(0, "127.0.0.1", listening));
  const steps: string[] = [];
  let pid = 0, takenOverBy: DurablePrpControlPlane | null = null, suspended = false;
  const alive = () => { try { process.kill(pid, 0); return true; } catch { return false; } };
  const options = {
    runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: fakeCodex, codexArgs: fakeCodexArgs(root),
    stateDirectory: root, prpIdentity: { runnerInstanceId: "runner-taken-over", environmentLeaseId: "lease-taken-over",
      runId: "run-taken-over", normalizedSessionId: "session-taken-over", turnId: "turn-taken-over", itemId: "item-taken-over" },
    lifecyclePolicy: { mode: "warm" as const, idleTimeoutMs: 60_000 },
    controlPlaneRegistration: async (next: DurablePrpControlPlane) => {
      authority = next;
      if (pid) {
        takenOverBy = next;
        // The suspension is durable here, and the Runner has not yet ended.
        next.onRunnerExitCommitted(() => { suspended = true; if (end === "that still lives") process.kill(pid, "SIGSTOP"); });
      }
      return { connectUrl: `ws://127.0.0.1:${(server.address() as AddressInfo).port}/runner`,
        release: async () => { if (authority === next) authority = null; },
        checkpoint: async (settlement: "settled" | "unsettled") => { steps.push(`saved ${settlement}`); } };
    },
  };
  const first = createCapabilityRunnerdCodexTransport(options);
  let adopted: ReturnType<typeof createCapabilityRunnerdCodexTransport> | null = null;
  try {
    const { thread } = await first.transport.request("thread/start", { cwd: tmpdir(), dynamicTools: [] }) as { thread: { id: string; sessionId: string } };
    const startedAt = first.transport.processInfo!().startedAt;
    await first.detachControllerForRestart();
    pid = first.evidence().runnerPid!;
    expect(alive()).toBe(true);
    adopted = createCapabilityRunnerdCodexTransport({ ...options, resumeDynamicTools: [],
      resumeProviderSession: { driverSessionId: thread.id, providerSessionId: thread.sessionId },
      runnerProcessLauncher: () => { throw new Error("duplicate runner spawn attempted"); },
      adoptExistingRunner: { pid, processGroupId: pid, startedAt, signal: () => false, isAlive: () => {
        if (suspended && end === "that cannot be probed any more") throw new Error("fixture: probe unavailable");
        return alive();
      } },
      onCloseSettled: () => { steps.push("receipt"); }, onRunnerGone: () => { steps.push("gone"); } });
    await adopted.transport.request("thread/read", {});
    expect(takenOverBy).not.toBeNull();
    steps.length = 0;
    await adopted.transport.close();
    expect(suspended).toBe(true);
    expect(JSON.parse(await readFile(join(root, "runner", "runner-state.json"), "utf8")).lifecycle).toBe("suspended");
    expect(steps).toEqual(takenOver[end] ? ["saved settled", "receipt"] : ["saved settled"]);
    if (end === "that still lives") expect(alive()).toBe(true);
  } finally {
    await adopted?.transport.close().catch(() => {});
    if (pid) { try { process.kill(pid, "SIGCONT"); process.kill(pid, "SIGKILL"); } catch { /* already gone */ } }
    server.closeAllConnections();
    await new Promise<void>(closed => server.close(() => closed()));
    await rm(root, { recursive: true, force: true });
  }
}, 60_000);

// The controller of a failed close may still wait for a tool. Its answer belongs to the agent, whoever controls the Runner by then.
it.skipIf(process.platform === "win32").each(["saved", "journal unavailable", "its database write failed", "saved only by the recovery", "not saved by the recovery either"])(
  "reports retirement only after saving the tool's answer that comes after a failed close: %s", async outcome => {
  const root = await mkdtemp(join(tmpdir(), "runner-late-answer-"));
  const readTask = { name: "get_task_context", description: "Read the task", inputSchema: { type: "object", properties: {}, additionalProperties: false } };
  let authority: DurablePrpControlPlane | null = null, runner: ReturnType<typeof spawn> | undefined;
  const server = createServer().on("upgrade", (request, socket, head) => void (authority ? authority.handleUpgrade(request, socket, "/runner", head) : socket.destroy()));
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  const steps: string[] = [], recovered: string[] = [], byRecovery = outcome === "saved only by the recovery", unsaved = outcome === "not saved by the recovery either";
  let databaseFails = false;
  const april = { success: true, contentItems: [{ type: "inputText", text: "The task is about April." }] };
  const options = {
    runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: fakeCodex, codexArgs: fakeCodexArgs(root, "--emit-tool-call"), stateDirectory: root,
    prpIdentity: { runnerInstanceId: "runner-late", environmentLeaseId: "lease-late", runId: "run-late", normalizedSessionId: "session-late", turnId: "turn-late", itemId: "item-late" },
    runnerReconnectGraceMs: 60_000, runnerProcessReconnectGraceMs: null,
    controlPlaneRegistration: async (next: DurablePrpControlPlane) => {
      authority = next;
      if (outcome === "its database write failed") next.setCheckpointPersistence(async () => { if (databaseFails) throw new Error("fixture: database unavailable"); });
      return { connectUrl: `ws://127.0.0.1:${(server.address() as AddressInfo).port}/runner`, release: async () => { if (authority === next) authority = null; } };
    },
    onFailedCloseWriterRetired: () => { steps.push("stopped writing"); },
    onDiagnostic: (message: string) => {
      if (message.includes("failed close: journal retirement unconfirmed")) steps.push("not confirmed");
    },
  };
  const first = createCapabilityRunnerdCodexTransport({ ...options, closeGraceMs: 600,
    recoverSemanticToolInput: () => unsaved ? new Promise(resolve => { answer = result => resolve({ result }); }) : Promise.resolve({ result: april }), runnerProcessLauncher: (spec: RunnerProcessLaunchSpec) => {
    const child = runner = spawn(spec.command, [...spec.args], { cwd: spec.cwd, env: spec.environment, stdio: "ignore", detached: true });
    return { child, isExitConfirmed: () => child.exitCode !== null || child.signalCode !== null,
      completion: new Promise<RunnerProcessResult>((resolve, reject) => {
        child.once("error", reject).once("exit", (code, signal) => resolve({ code, signal, stdout: "", stderr: "" }));
      }) };
  } }).transport;
  let answer!: (result: Record<string, unknown>) => void, next: typeof first | undefined;
  let reject!: (error: Error) => void;
  first.setServerRequestHandler(() => new Promise((resolve, refuse) => { steps.push("called"); answer = resolve; reject = refuse; }));
  try {
    const { thread } = await first.request("thread/start", { cwd: tmpdir(), dynamicTools: [readTask] }) as { thread: { id: string; sessionId: string } };
    await first.request("turn/start", { input: [{ type: "text", text: "Read the task" }] });
    await vi.waitFor(() => expect(steps).toEqual(["called"]), { timeout: 5_000 });
    const pid = runner!.pid!, { startedAt } = first.processInfo!()!;
    if (byRecovery) {
      // An answer that is no JSON can't be queued. The recovery then queues one, and the Runner is lost before it confirms it.
      answer({ success: true, contentItems: [], size: 1n });
      await expect.poll(() => authority!.semanticToolSettlementDiagnostics(), { timeout: 5_000 }).toMatchObject({ failures: [{ stage: "persist_result" }], deliveries: [] });
    }
    process.kill(pid, "SIGSTOP");
    if (unsaved) {
      // The call is rejected, so nobody knows its effect. The recovery is asked, and its answer comes only after the close.
      answer = undefined as never;
      reject(new Error("fixture: the tool's answer was lost"));
      await expect.poll(() => authority!.semanticToolSettlementDiagnostics(), { timeout: 5_000 }).toMatchObject({ failures: [{ stage: "dispatch" }], deliveries: [] });
      first.setServerRequestHandler(async () => ({ success: true, contentItems: [] }));
      await expect.poll(() => answer, { timeout: 5_000 }).toBeTruthy();
    }
    if (byRecovery) {
      first.setServerRequestHandler(async () => ({ success: true, contentItems: [] }));
      await expect.poll(() => authority!.semanticToolSettlementDiagnostics().deliveries, { timeout: 5_000 }).toHaveLength(1);
    }
    await expect(first.close("native session execution complete", { retainUnsettledRemoteRunner: true })).rejects.toThrow();
    process.kill(pid, "SIGCONT");
    // The close released the controller route, but the tool is still running, unless the recovery answered for it.
    expect(authority).toBeNull();
    if (!byRecovery) expect(steps).toEqual(["called"]);
    const journal = join(root, "control-plane");
    if (outcome === "journal unavailable" || unsaved) await rename(journal, journal + ".offline");
    databaseFails = outcome === "its database write failed";
    if (!byRecovery) answer(april);
    if (outcome === "journal unavailable" || databaseFails || unsaved) {
      // The command cannot be queued on disk, or its write fails after that. A prior successful write is not its receipt.
      await expect.poll(() => steps.at(-1), { timeout: 5_000 }).not.toBe("called");
      expect(steps).toEqual(["called", "not confirmed"]);
      if (!unsaved) return;
      // The journal still holds the call without an answer. The next controller of this Runner asks for it again.
      await rm(journal, { recursive: true, force: true });
      await rename(journal + ".offline", journal);
    } else await vi.waitFor(() => expect(steps).toEqual(["called", "stopped writing"]), { timeout: 5_000 });

    next = createCapabilityRunnerdCodexTransport({ ...options, resumeDynamicTools: [readTask], resumeProviderSession: { driverSessionId: thread.id, providerSessionId: thread.sessionId },
      recoverSemanticToolInput: async call => { recovered.push(call.callId); return unsaved ? { result: april } : { isError: true, result: { success: false, contentItems: [] } }; },
      runnerProcessLauncher: () => { throw new Error("the Runner is still there"); },
      adoptExistingRunner: { pid, processGroupId: pid, startedAt, signal: () => true, isAlive: () => runner!.exitCode === null && runner!.signalCode === null } }).transport;
    next.setServerRequestHandler(async () => ({ success: true, contentItems: [] }));
    await next.request("thread/read", {});
    const got = async () => {
      const state = JSON.parse(await readFile(join(journal, "control-plane-state.json"), "utf8")) as {
        commands: { type: string; status: string; payload: unknown }[];
      };
      return state.commands.filter(command => command.type === "semantic_tool.result" && command.status === "completed")
        .map(command => JSON.stringify(command.payload));
    };
    await expect.poll(got, { timeout: 10_000 }).toEqual([expect.stringContaining("The task is about April.")]);
    expect(recovered).toHaveLength(unsaved ? 1 : 0);
  } finally {
    await next?.close().catch(() => {});
    if (runner?.pid) try { process.kill(-runner.pid, "SIGKILL"); } catch { /* already gone */ }
    server.closeAllConnections();
    await new Promise<void>(resolve => server.close(() => resolve()));
    await rm(root, { recursive: true, force: true });
  }
}, 60_000);

// The Runner is lost, and the command that starts it again is slow. The close runs out of time, and that Runner can still come up.
it.skipIf(process.platform === "win32").each(["", ", when the close keeps a Runner that did not settle"])("reports retirement only once no start of the Runner is on its way any more%s", async kept => {
  const root = await mkdtemp(join(tmpdir(), "runner-late-start-"));
  const steps: string[] = [], runners: ReturnType<typeof spawn>[] = [];
  let arrive!: () => void, launches = 0;
  const arrived = new Promise<void>(resolve => { arrive = resolve; });
  const { transport } = createCapabilityRunnerdCodexTransport({
    runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: fakeCodex, codexArgs: fakeCodexArgs(root), stateDirectory: root,
    closeGraceMs: 600, runnerReconnectGraceMs: 1_000,
    controlPlaneRegistration: async authority => { await authority.start(); return { release: async () => {} }; },
    onFailedCloseWriterRetired: () => { steps.push("stopped writing"); },
    runnerProcessLauncher: (spec: RunnerProcessLaunchSpec) => {
      const late = ++launches > 1, child: { pid?: number; exitCode: number | null; signalCode: NodeJS.Signals | null; kill: () => boolean } =
        { pid: undefined, exitCode: null, signalCode: null, kill: () => true };
      let ended = false;
      const start = () => new Promise<RunnerProcessResult>((resolve, reject) => {
        const runner = spawn(spec.command, [...spec.args], { cwd: spec.cwd, env: spec.environment, stdio: "ignore" });
        runners.push(runner);
        child.pid = runner.pid;
        runner.once("error", reject).once("exit", (code, signal) => { ended = true; resolve({ code, signal, stdout: "", stderr: "" }); });
      });
      return { child, isExitConfirmed: () => ended, completion: late ? arrived.then(start) : start() };
    },
  });
  try {
    await transport.request("thread/start", { cwd: tmpdir(), dynamicTools: [] });
    runners[0]!.kill("SIGKILL");
    await vi.waitFor(() => expect(launches).toBe(2), { timeout: 5_000 });
    // The transport gives up while that start is still on its way.
    await expect(transport.request("thread/read", {})).rejects.toThrow("runner_process_termination_unconfirmed");
    await expect(kept ? transport.close("native session execution complete", { retainUnsettledRemoteRunner: true }) : transport.close()).rejects.toThrow(kept ? /./ : "timed out");
    // The slow command arrives after all. Whoever took the first Runner's end for the last word would now have two.
    arrive();
    await vi.waitFor(() => expect(runners).toHaveLength(2), { timeout: 5_000 });
    runners[1]!.once("exit", () => { steps.push("the late Runner is gone"); }).kill("SIGKILL");
    await vi.waitFor(() => expect(steps).toContain("stopped writing"), { timeout: 5_000 });
    expect(steps).toEqual(["the late Runner is gone", "stopped writing"]);
  } finally {
    arrive();
    for (const runner of runners) runner.kill("SIGKILL");
    await transport.close().catch(() => {});
    await rm(root, { recursive: true, force: true });
  }
}, 60_000);
