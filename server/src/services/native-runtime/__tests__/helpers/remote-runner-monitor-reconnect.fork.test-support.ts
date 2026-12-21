import { spawn } from "node:child_process";
import { createServer } from "node:http";
import { randomUUID } from "node:crypto";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { fakeCodexAppServer } from "../../../../__tests__/helpers/native-restart.js";
import { createRunnerdCodexTransport, defaultCapabilityRunnerdBinary, type DurablePrpControlPlane } from "../../../../vendor/paperclip-runner/index.js";
import { createRemoteRunnerProcessLauncher } from "../../native-session-executor.js";

export type MonitorReconnectScenario = "reconnect" | "pending probe" | "unknown" | "archived" | "different lease" | "reassigned" | "unreadable binding"
  | "refused exit" | "changed exit" | "missing exit" | "verified exit" | "persistence failure" | "expiry";

// Execute the real remote launcher, identity reads and PID probes in a local sandbox. Only the
// monitor's reply is lost. Never drop or repeat the launch or the provider's tool command.
const execute: CommandManagedRuntimeRunner["execute"] = request => new Promise((resolve, reject) => {
  const child = spawn(request.command, request.args ?? [], { cwd: request.cwd, env: { ...process.env, ...request.env },
    stdio: ["ignore", "pipe", "pipe"] });
  let stdout = "", stderr = "";
  child.stdout.on("data", data => { stdout += data; });
  child.stderr.on("data", data => { stderr += data; });
  child.once("error", reject);
  child.once("close", (exitCode, signal) => resolve({ exitCode, signal, stdout, stderr, timedOut: false, pid: child.pid ?? null, startedAt: null }));
});

export async function runMonitorReconnectScenario(scenario: MonitorReconnectScenario): Promise<void> {
  const root = await mkdtemp(join(tmpdir(), "runner-monitor-"));
  const server = createServer();
  const runnerBinary = defaultCapabilityRunnerdBinary(), runnerInstanceId = `monitor-${scenario.replace(" ", "-")}`;
  // A command refused with an unclassified conflict has the same message as a timeout,
  // even if the box is archived. The host's allocation observation distinguishes them.
  const failure = "Boat command result_unconfirmed, evidence=unknown (possibly ran).";
  const runId = randomUUID();
  let core!: DurablePrpControlPlane;
  let inspections = 0, bindingReads = 0;
  const exitProbe = scenario.endsWith(" exit");
  let exitReported = false, restartAttempts = 0;
  let refused!: () => void, restarted!: () => void;
  const refusal = new Promise<void>(resolve => { refused = resolve; });
  const restart = new Promise<void>(resolve => { restarted = resolve; });
  let before: unknown, outcome: unknown;
  const trace = process.env.PAPERCLIP_TEST_MONITOR_TRACE === "1";
  // Export only this synthetic turn's events and result. The journal header contains lease credentials.
  const readBack = async () => {
    const state = JSON.parse(await readFile(core.store.path, "utf8")) as typeof core.store.state;
    return { identity: state.identity, connections: state.connectionCount, pid: handle?.child.pid,
      providerPid: bundle.evidence().codexPid, events: state.committedEvents,
      results: state.commands.filter(command => command.type === "semantic_tool.result") };
  };
  let markVerified!: () => void;
  const verified = new Promise<void>(resolve => { markVerified = resolve; });
  let offline = false, sawTail = false, reconnects = 0, launches = 0, tools = 0, lost = 0, nextWindow = false;
  let disconnectedAt = 0;
  let releaseLateRead!: () => void;
  const lateRead = new Promise<void>(resolve => { releaseLateRead = resolve; });
  let reverified!: () => void, authenticatedDuringProbe = false;
  const freshRead = new Promise<void>(resolve => { reverified = resolve; });
  server.on("upgrade", (request, socket, head) => {
    if (offline) { socket.destroy(); return; }
    if (lost) {
      reconnects++;
      if (scenario === "refused exit") socket.once("close", () => { if (bindingReads) refused(); });
    }
    core.handleUpgrade(request, socket, "/runner", head);
  });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("missing test listener");
  const stateDirectory = join(root, "runner");
  const target = {
    kind: "remote", transport: "sandbox", environmentId: "test", leaseId: "lease", remoteCwd: root,
    sandboxLeaseAcquisition: { outcome: "created", providerLeaseId: "box" },
    async inspectRunnerAllocation() {
      inspections++;
      if (scenario === "unknown") throw new Error("Observation unavailable");
      return { providerLeaseId: scenario === "different lease" ? "replacement" : "box",
        state: scenario === "archived" ? "stopped" as const : "active" as const };
    },
    async readRunnerProviderLeaseId() {
      bindingReads++;
      if (scenario === "unreadable binding") throw new Error("Host unavailable");
      if (scenario === "missing exit") return null;
      // The first refusal stands even if a later read would see the original id again.
      if (scenario === "refused exit") return bindingReads === 1 ? "replacement" : "box";
      return nextWindow && (scenario === "reassigned" || scenario === "changed exit") ? "replacement" : "box";
    },
  } as const;
  const launch = createRemoteRunnerProcessLauncher({
    target,
    remoteBinary: runnerBinary, processIdentityPath: join(root, "identity"), stateDirectory,
    diagnosticsDirectory: join(root, "diagnostics"), runnerInstanceId,
    runner: { async execute(request) {
      const kind = request.args?.[2];
      if (kind === "paperclip-runner-launch") launches++;
      const result = await execute(request);
      if (kind === "paperclip-runner-monitor" && result.exitCode === 0) {
        if (!offline) {
          if (authenticatedDuringProbe) reverified();
          markVerified();
          return result;
        }
        // Stop withholding at the next observation window. The last attempts of the first
        // window have the remaining budget, not the full per-command allowance.
        if (sawTail && request.timeoutMs === 10_000) {
          nextWindow = true;
          if (exitProbe) {
            // Hold this in-flight reply across a rejected real reconnect, or let it arrive first.
            // A negative PID read from another allocation says nothing about the original PID.
            if (scenario === "refused exit") { offline = false; await refusal; }
            exitReported = true;
            return { ...result, exitCode: 45 };
          }
          if (scenario !== "expiry" && scenario !== "persistence failure") {
            offline = false;
            if (scenario === "pending probe") await lateRead;
            return result;
          }
          // An add-on may still be inspecting its command history after the requested
          // timeout. A late successful read must neither extend grace nor restart work.
          if (scenario === "expiry") { await lateRead; return result; }
        }
        if (request.timeoutMs! < 10_000) sawTail = true;
        lost++;
        throw new Error(failure);
      }
      return result;
    } },
  });
  let handle: ReturnType<typeof launch> | undefined;
  const bundle = createRunnerdCodexTransport({ runnerBinary, runnerStateDirectory: stateDirectory, stateDirectory: root,
    codexCommand: fakeCodexAppServer, codexArgs: ["--state-file", join(root, "provider.json"), "--emit-tool-call", "--call-log", join(root, "calls.log")],
    runnerProcessLauncher: spec => {
      if (exitProbe && handle) {
        // Count entry to the real transport's restart path without starting a duplicate process.
        restartAttempts++;
        restarted();
        throw new Error("Test stopped the replacement launch");
      }
      return handle = launch(spec);
    }, runnerReconnectGraceMs: 120_000, runnerProcessReconnectGraceMs: null,
    prpIdentity: { runnerInstanceId, environmentLeaseId: "lease", runId, normalizedSessionId: "monitor-session",
      turnId: "monitor-turn", itemId: "monitor-item" },
    onAccountingEvent: async event => {
      if (scenario !== "pending probe" || event.eventType !== "semantic_tool.result") return;
      // Keep the turn open after the real reconnect. A new PID check must be serviced
      // while the old monitor reply is still held, not after its deadline kills the turn.
      authenticatedDuringProbe = nextWindow && core.activeRunnerConnectionCount() === 1;
      handle!.requestExitVerification!();
      await Promise.race([freshRead, lateRead]);
    },
    controlPlaneRegistration: async authority => {
      core = authority;
      return { connectUrl: `ws://127.0.0.1:${address.port}/runner`, release: () => undefined };
    },
  });
  bundle.transport.setServerRequestHandler(async () => {
    tools++;
    expect(core.activeRunnerConnectionCount()).toBe(1);
    if (trace) before = await readBack();
    offline = true;
    disconnectedAt = Date.now();
    // An unserializable result reaches the real persistence refusal, which drops the connection itself.
    if (scenario === "persistence failure") return { success: true, invalid: 1n };
    core.disconnectActiveRunner();
    return { success: true, contentItems: [{ type: "inputText", text: JSON.stringify({ ok: true, task: { id: "task-1" } }) }] };
  });
  try {
    await bundle.transport.request("thread/start", { cwd: root, dynamicTools: [{ name: "get_task_context", description: "Read the task.",
      inputSchema: { type: "object", properties: {}, additionalProperties: false } }] });
    await Promise.race([verified, handle!.completion]);
    const pid = handle!.child.pid, providerPid = bundle.evidence().codexPid;
    expect(pid).toEqual(expect.any(Number));
    expect(providerPid).toEqual(expect.any(Number));
    await bundle.transport.request("turn/start", { input: [{ type: "text", text: "Read this task once." }] });
    const terminal = async () => {
      for await (const notice of bundle.transport.notifications()) {
        if (notice.method === "turn/completed") return notice;
      }
      throw new Error("Runner ended without a terminal");
    };
    const observed = terminal().then(notice => { outcome = notice; return notice; }, error => {
      outcome = { failure: error.message };
      throw error;
    });
    if (exitProbe) {
      const result = await Promise.race([observed, restart.then(() => "restart requested" as const)])
        .catch(error => error as Error);
      outcome = result instanceof Error ? { failure: result.message } : result;
      expect(exitReported).toBe(true);
      if (scenario === "verified exit") {
        expect(result).toBe("restart requested");
        expect([handle!.isExitConfirmed?.(), restartAttempts]).toEqual([true, 1]);
      } else {
        expect([handle!.isExitConfirmed?.(), restartAttempts]).toEqual([false, 0]);
        expect(result).toMatchObject({ message: expect.stringContaining("runner_process_termination_unconfirmed"),
          cause: { code: "runner_remote_process_identity_unavailable",
            remoteRunnerRecovery: { stage: "process_verification", reason: "probe_failed" } } });
      }
      if (scenario !== "verified exit") expect(bindingReads).toBe(1);
      expect([launches, tools, core.activeRunnerConnectionCount()]).toEqual([1, 1, 0]);
      expect(await readFile(join(root, "calls.log"), "utf8")).not.toContain("tool-response:");
      return;
    }
    if (scenario !== "reconnect" && scenario !== "unknown" && scenario !== "pending probe") {
      let guard: ReturnType<typeof setTimeout> | undefined;
      try {
        await expect(Promise.race([observed, new Promise<never>((_, reject) => {
          guard = setTimeout(() => reject(new Error("Monitor still waiting past its deadline")), 125_000);
        })])).rejects.toThrow(`runner_process_termination_unconfirmed: runnerd process supervision failed: ${failure}`);
      } finally {
        clearTimeout(guard);
      }
      const refusedReconnect = scenario === "reassigned" || scenario === "unreadable binding";
      expect(nextWindow).toBe(scenario === "expiry" || refusedReconnect);
      expect(inspections).toBe(scenario === "persistence failure" ? 0 : 1);
      if (refusedReconnect) {
        expect(reconnects).toBeGreaterThan(0);
        expect(bindingReads).toBeGreaterThan(0);
        expect(core.activeRunnerConnectionCount()).toBe(0);
        expect(await readFile(join(root, "calls.log"), "utf8")).not.toContain("tool-response:");
      }
      if (scenario === "expiry") {
        const elapsed = Date.now() - disconnectedAt;
        expect(elapsed).toBeGreaterThanOrEqual(115_000);
        expect(elapsed).toBeLessThan(125_000);
      }
      if (scenario === "persistence failure") expect(core.semanticToolSettlementDiagnostics()).toMatchObject({
        persistenceFailed: true, failures: [{ stage: "persist_result" }],
      });
      expect([launches, tools, handle!.isExitConfirmed?.()]).toEqual([1, 1, false]);
      return;
    }
    expect(await observed).toMatchObject({ params: { turn: { status: "completed" } } });
    if (scenario === "pending probe") expect(authenticatedDuringProbe).toBe(true);
    expect(inspections).toBe(1);
    expect(bindingReads).toBeGreaterThan(0);
    expect(lost).toBeGreaterThan(0);
    expect(reconnects).toBeGreaterThan(0);
    expect(core.activeRunnerConnectionCount()).toBe(1);
    expect(core.semanticToolResultsSettled()).toBe(true);
    expect([launches, tools, handle!.child.pid, bundle.evidence().codexPid]).toEqual([1, 1, pid, providerPid]);
    expect((await readFile(join(root, "calls.log"), "utf8")).split("\n").filter(line => line.startsWith("tool-response:"))).toHaveLength(1);
  } finally {
    try {
      if (trace && before) await writeFile(join(tmpdir(), `${runnerInstanceId}.json`), JSON.stringify({
        runId, runnerInstanceId, scenario, pid: handle?.child.pid, providerPid: bundle.evidence().codexPid,
        launches, tools, lost, reconnects, inspections, bindingReads, authenticatedDuringProbe, exitReported,
        exitConfirmed: handle?.isExitConfirmed?.(), restartAttempts, elapsedMs: Date.now() - disconnectedAt,
        calls: await readFile(join(root, "calls.log"), "utf8"), before, after: await readBack(), outcome,
      }), { mode: 0o600, flag: "wx" });
    } finally {
      releaseLateRead();
      offline = false;
      await bundle.transport.close().catch(() => undefined);
      if (handle && (exitReported || !handle.isExitConfirmed?.())) handle.child.kill("SIGKILL");
      server.closeAllConnections();
      await new Promise<void>(resolve => server.close(() => resolve()));
      await rm(root, { recursive: true, force: true });
    }
  }
}
