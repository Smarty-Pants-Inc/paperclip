import { EventEmitter } from "node:events";
import { describe, expect, it, vi } from "vitest";
import WebSocket from "ws";
import type { RunnerProviderLaunchRequirements } from "@paperclipai/paperclip-runner";
import { type RunnerProcessLaunchSpec } from "../../vendor/paperclip-runner/index.js";
import { createPluginRunnerTaskOwner } from "./plugin-runner-task.js";

const sockets = vi.hoisted(() => ({ create: null as (() => unknown) | null }));
vi.mock("ws", async importOriginal => {
  const actual = await importOriginal<typeof import("ws")>();
  const ActualWebSocket = actual.default;
  return {
    ...actual,
    default: Object.assign(
      function MockableWebSocket(this: unknown, ...args: ConstructorParameters<typeof ActualWebSocket>) {
        if (sockets.create) return sockets.create();
        return new ActualWebSocket(...args);
      },
      {
        CONNECTING: ActualWebSocket.CONNECTING,
        OPEN: ActualWebSocket.OPEN,
        CLOSING: ActualWebSocket.CLOSING,
        CLOSED: ActualWebSocket.CLOSED,
      },
    ),
  };
});
const ingress = vi.hoisted(() => ({ connect: vi.fn() }));
vi.mock("../../realtime/runner-prp-outbound.js", () => ({ connectRunnerPrpIngress: ingress.connect }));

class FakeSocket extends EventEmitter {
  readyState: number = WebSocket.CONNECTING;
  send = vi.fn();
  ping = vi.fn();
  terminate = vi.fn(() => {
    if (this.readyState === WebSocket.CLOSED) return;
    this.readyState = WebSocket.CLOSED;
    this.emit("close", 1006, Buffer.alloc(0));
  });
  close = vi.fn((code?: number) => {
    if (this.readyState === WebSocket.CLOSED) return;
    this.readyState = WebSocket.CLOSED;
    this.emit("close", code ?? 1000, Buffer.alloc(0));
  });
}

function launchSpec(): RunnerProcessLaunchSpec {
  return { command: "unused", args: [], cwd: "/unused", environment: {}, nativeRunner: {
    identity: { runnerInstanceId: "runner", environmentLeaseId: "lease", runId: "run",
      normalizedSessionId: "session", turnId: "turn", itemId: "item" }, ticket: "synthetic-ticket",
    diagnosticsDirectory: "/controller/private/diagnostics",
    stateDirectory: "/state", runnerVersion: "fixture", runnerDigest: `sha256:${"a".repeat(64)}`,
    maxOutboxBytes: 262144, p0ReserveBytes: 65536, lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null },
  } };
}

const requirements: RunnerProviderLaunchRequirements = {
  schema: "paperclip.runner.launch-requirements.v1", identity: launchSpec().nativeRunner!.identity,
  provider: "codex", model: "fixture", instructions: "Core policy", runtimeContext: null,
  settings: {}, approvalPolicy: "never", readOnly: false, preparedConversation: false,
  includeCollaborationModeInstructions: false,
};
function launchRequirements(harness: string): RunnerProviderLaunchRequirements {
  return harness === "claude" || harness === "antigravity"
    ? { ...requirements, provider: "acpx", settings: { acpxAgent: harness } }
    : requirements;
}
async function prepare(owner: ReturnType<typeof createPluginRunnerTaskOwner>, current = requirements) {
  await owner.driver.prepareLaunch!(current);
}
function provider() {
  let stopped = false;
  const task = vi.fn(async (operation: any): Promise<unknown> => {
    if (operation.kind === "check_project_auth") return { kind: "project_auth", taskId: "task", allowed: true,
      provider: operation.provider, configurationId: operation.configurationId };
    if (operation.kind === "prepare") return { kind: "prepared", taskId: "task", launch: {
      configurationId: "configuration", requirementsDigest: `sha256:${"a".repeat(64)}`, provider: { kind: "codex" },
    } };
    if (operation.kind === "read_state") return { kind: "state", taskId: "task", state: {
      schema: "paperclip.runner.durable.state.v1", ...operation.identity, lifecycle: "suspended",
    } };
    if (operation.kind === "stop") stopped = true;
    if (operation.kind === "status") return { kind: "status", taskId: "task", phase: stopped ? "cancelled" : "running", executionStopped: stopped, sessionStateAvailable: stopped };
    if (operation.kind === "connection") return { kind: "connection", taskId: "task", endpoint: {
      kind: "authenticated_websocket", websocketUrl: "wss://fixture.example.test/connect", generation: "fixture", secretHeaders: [],
    } };
    return { kind: "accepted", taskId: "task" };
  });
  return { task };
}

// A plugin-backed conversation whose computer dies mid-turn: the connection is lost, the reconnect status probe finds the
// Runner process ended. The conversation's connection episode must end as failed, once, so the chat stops showing
// "reconnecting". A Stop, a quiesce or a clean completion reports no failure.
describe("plugin Runner connection events when the process exits during a lost connection", () => {
  type Mode = "running" | "crashed" | "completed";
  async function lostConnection(opts: { exit: Mode; before?: (registration: any, handle: any) => void | Promise<void> }) {
    const actualOutbound = await vi.importActual<typeof import("../../realtime/runner-prp-outbound.js")>("../../realtime/runner-prp-outbound.js");
    const { task } = provider();
    const perform = task.getMockImplementation()!;
    let mode: Mode = "running";
    task.mockImplementation(async operation => {
      if (operation.kind === "status" && mode === "crashed")
        return { kind: "status", taskId: "task", phase: "failed", exitCode: 137, executionStopped: true, sessionStateAvailable: false };
      if (operation.kind === "status" && mode === "completed")
        return { kind: "status", taskId: "task", phase: "completed", exitCode: 0, executionStopped: true, sessionStateAvailable: true };
      return perform(operation);
    });
    const createdSockets: FakeSocket[] = [];
    sockets.create = () => {
      const socket = new FakeSocket();
      createdSockets.push(socket);
      queueMicrotask(() => {
        if (socket.readyState !== WebSocket.CONNECTING) return;
        socket.readyState = WebSocket.OPEN;
        socket.emit("open");
      });
      return socket;
    };
    let allowAuth = true;
    const authority = {
      connectionLeaseFailure: null,
      attachWireConnection: vi.fn(() => {
        const authenticated = allowAuth;
        return { isAuthenticated: () => authenticated };
      }),
    };
    ingress.connect.mockReset().mockImplementation((options: any) => actualOutbound.connectRunnerPrpIngress(options));
    const transport: Array<[string, string | null]> = [];
    const owner = createPluginRunnerTaskOwner({ taskId: "task", projectAuthCheckVersion: 1, task, projectIds: [], harness: "antigravity",
      pollMs: 1, onTransportState: (state, code) => { transport.push([state, code ?? null]); } });
    await prepare(owner, launchRequirements("antigravity"));
    const registration = await owner.registration(authority as never, "run");
    void registration.failure.catch(() => undefined);
    const handle = owner.launcher(launchSpec());
    try {
      registration.activate();
      await registration.ready();
      await opts.before?.(registration, handle);
      // The computer dies: the Runner never authenticates again, and the status probe reports the process outcome.
      mode = opts.exit;
      allowAuth = false;
      createdSockets[0]!.terminate();
      await vi.waitFor(() => expect(task.mock.calls.filter(([op]) => op.kind === "status").length).toBeGreaterThan(1));
      await new Promise(resolve => setTimeout(resolve, 20));
      return { transport, handle };
    } finally {
      sockets.create = null;
      await registration.release().catch(() => undefined);
    }
  }

  it("ends the lost connection's episode as failed, once, when the Runner process is confirmed to have exited", async () => {
    const { transport, handle } = await lostConnection({ exit: "crashed" });
    await expect(handle.completion).resolves.toMatchObject({ code: 137 });
    const failed = transport.filter(([state]) => state === "failed");
    expect(failed, JSON.stringify(transport)).toEqual([["failed", "native_runner_process_exited"]]);
    expect(transport.findIndex(([state]) => state === "failed"),
      JSON.stringify(transport)).toBeGreaterThan(transport.findIndex(([state]) => state === "reconnecting"));
  });

  it("control: a clean completion while the connection is lost reports no failure", async () => {
    const { transport, handle } = await lostConnection({ exit: "completed" });
    await expect(handle.completion).resolves.toMatchObject({ code: 0 });
    expect(transport.filter(([state]) => state === "failed"), JSON.stringify(transport)).toEqual([]);
  });

  it("control: after a quiesce, a confirmed exit reports no failure", async () => {
    const { transport } = await lostConnection({ exit: "crashed", before: registration => { registration.quiesce(); } });
    expect(transport.filter(([state]) => state === "failed"), JSON.stringify(transport)).toEqual([]);
  });

  it("control: after a Stop, a confirmed exit reports no failure", async () => {
    const { transport } = await lostConnection({ exit: "crashed", before: (_registration, handle) => { handle.child.kill(); } });
    expect(transport.filter(([state]) => state === "failed"), JSON.stringify(transport)).toEqual([]);
  });
});
