import { spawn } from "node:child_process";
import { createServer } from "node:http";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { fakeCodexAppServer, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { createRunnerdCodexTransport, defaultCapabilityRunnerdBinary, type DurablePrpControlPlane } from "../../vendor/paperclip-runner/index.js";
import { createRemoteRunnerProcessLauncher } from "./native-session-executor.js";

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

realProcessIt.each(["reconnect", "archived", "persistence failure", "expiry"] as const)(
  "a live Runner loses its connection and monitor reply at tool return: %s", async scenario => {
  const root = await mkdtemp(join(tmpdir(), "runner-monitor-"));
  const server = createServer();
  const runnerBinary = defaultCapabilityRunnerdBinary(), runnerInstanceId = `monitor-${scenario.replace(" ", "-")}`;
  const failure = "Boat command result_unconfirmed, evidence=unknown (possibly ran)." + (scenario === "archived" ? " Boat box archived." : "");
  let core!: DurablePrpControlPlane;
  let markVerified!: () => void;
  const verified = new Promise<void>(resolve => { markVerified = resolve; });
  let offline = false, sawTail = false, reconnects = 0, launches = 0, tools = 0, lost = 0, nextWindow = false;
  let disconnectedAt = 0;
  let releaseLateRead!: () => void;
  const lateRead = new Promise<void>(resolve => { releaseLateRead = resolve; });
  server.on("upgrade", (request, socket, head) => {
    if (offline) { socket.destroy(); return; }
    if (lost) reconnects++;
    core.handleUpgrade(request, socket, "/runner", head);
  });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("missing test listener");
  const stateDirectory = join(root, "runner");
  const launch = createRemoteRunnerProcessLauncher({
    target: { kind: "remote", transport: "sandbox", environmentId: "test", leaseId: "lease", remoteCwd: root },
    remoteBinary: runnerBinary, processIdentityPath: join(root, "identity"), stateDirectory,
    diagnosticsDirectory: join(root, "diagnostics"), runnerInstanceId,
    runner: { async execute(request) {
      const kind = request.args?.[2];
      if (kind === "paperclip-runner-launch") launches++;
      const result = await execute(request);
      if (kind === "paperclip-runner-monitor" && result.exitCode === 0) {
        if (!offline) { markVerified(); return result; }
        // Stop withholding at the next observation window. The last attempts of the first
        // window have the remaining budget, not the full per-command allowance.
        if (sawTail && request.timeoutMs === 10_000) {
          nextWindow = true;
          if (scenario === "reconnect") { offline = false; return result; }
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
    runnerProcessLauncher: spec => handle = launch(spec), runnerReconnectGraceMs: 120_000, runnerProcessReconnectGraceMs: null,
    prpIdentity: { runnerInstanceId, environmentLeaseId: "lease", runId: "monitor-run", normalizedSessionId: "monitor-session",
      turnId: "monitor-turn", itemId: "monitor-item" },
    controlPlaneRegistration: async authority => {
      core = authority;
      return { connectUrl: `ws://127.0.0.1:${address.port}/runner`, release: () => undefined };
    },
  });
  bundle.transport.setServerRequestHandler(async () => {
    tools++;
    expect(core.activeRunnerConnectionCount()).toBe(1);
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
    if (scenario !== "reconnect") {
      let guard: ReturnType<typeof setTimeout> | undefined;
      try {
        await expect(Promise.race([terminal(), new Promise<never>((_, reject) => {
          guard = setTimeout(() => reject(new Error("Monitor still waiting past its deadline")), 125_000);
        })])).rejects.toThrow(`runner_process_termination_unconfirmed: runnerd process supervision failed: ${failure}`);
      } finally {
        clearTimeout(guard);
      }
      expect(nextWindow).toBe(scenario === "expiry");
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
    expect(await terminal()).toMatchObject({ params: { turn: { status: "completed" } } });
    expect(lost).toBeGreaterThan(0);
    expect(reconnects).toBeGreaterThan(0);
    expect(core.activeRunnerConnectionCount()).toBe(1);
    expect(core.semanticToolResultsSettled()).toBe(true);
    expect([launches, tools, handle!.child.pid, bundle.evidence().codexPid]).toEqual([1, 1, pid, providerPid]);
    expect((await readFile(join(root, "calls.log"), "utf8")).split("\n").filter(line => line.startsWith("tool-response:"))).toHaveLength(1);
  } finally {
    releaseLateRead();
    offline = false;
    await bundle.transport.close().catch(() => undefined);
    if (handle && !handle.isExitConfirmed?.()) handle.child.kill("SIGKILL");
    server.closeAllConnections();
    await new Promise<void>(resolve => server.close(() => resolve()));
    await rm(root, { recursive: true, force: true });
  }
}, 170_000);
