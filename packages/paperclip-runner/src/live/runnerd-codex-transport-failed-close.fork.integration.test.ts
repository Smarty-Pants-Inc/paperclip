import { spawn } from "node:child_process";
import { mkdtemp, readFile, rename, rm } from "node:fs/promises";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it, vi } from "vitest";
import type { DurablePrpControlPlane, RunnerProcessLaunchSpec, RunnerProcessResult } from "../control-plane/durable-prp-control-plane.js";
import { createCapabilityRunnerdCodexTransport } from "./runnerd-codex-transport.js";
import { defaultCapabilityRunnerdBinary, fakeCodex, fakeCodexArgs } from "../../test/support/runnerd-transport.js";

// After a close that failed for good another controller may go on from the journal once this one writes nothing more and starts no
// Runner (onFailedCloseWriterRetired). Real Runner, real PRP socket, the journal on the disk; the provider is a fixture.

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
