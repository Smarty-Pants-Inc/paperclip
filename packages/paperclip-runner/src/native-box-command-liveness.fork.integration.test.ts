/**
 * Box-command liveness tests through the shipped HarnessDriverBackend and a
 * scripted HarnessDriver provider (real runtime provider path, no boundary mock).
 * Events drive every assertion; no fixed sleeps.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { ControlPlanePort } from "./contracts/control-plane-port.js";
import type { NativeExecutionInputV1 } from "./contracts/native-execution.js";
import type {
  HarnessDriver,
  HarnessDriverDescriptor,
  HarnessSession,
  HarnessSessionRecoveryResult,
  OpenHarnessSessionInput,
  PersistedHarnessSession,
} from "./contracts/harness-driver.js";
import type {
  NativeBoxCommandProbeInput,
  NativeSessionBoxCommandProbeAnswer,
  PersistedNativeSession,
} from "./contracts/native-session-backend.js";
import type { PrpEvent, PrpStructuredRunResult, PrpTerminalState } from "./protocol/replay-contract.js";
import { HarnessDriverBackend } from "./backends/harness-driver-backend.js";
import { executeNativeSession } from "./native-session-runtime.js";

const identity = {
  runId: "run-box-liveness",
  sessionId: "session-box-liveness",
  companyId: "company-box-liveness",
  issueId: "issue-box-liveness",
  agentId: "agent-box-liveness",
};

const result: PrpStructuredRunResult = {
  schema: "paperclip.run_result.v1",
  reportedWorkDisposition: "done",
  summary: "Command finished and the task is done.",
  completionClaim: {
    contractRevision: "1",
    objectiveSatisfied: true,
    criteria: [{ criterionId: "objective", status: "satisfied", evidenceRefs: [] }],
    remainingWork: [],
  },
  evidence: [],
  verification: [{ commandOrCheck: "bash", status: "passed" }],
  attentionRequests: [],
  artifacts: [],
};

const terminal: PrpTerminalState = {
  schema: "paperclip.prp.terminal.v1",
  turnTerminalState: "completed",
  runTerminalState: "succeeded",
  reportedWorkDisposition: "done",
};

const input: NativeExecutionInputV1 = {
  schema: "paperclip.native-execution-input.v1",
  binding: {
    companyId: identity.companyId,
    runId: identity.runId,
    issueId: identity.issueId,
    agentId: identity.agentId,
    executionWorkspaceId: "workspace-box-liveness",
  },
  provider: { kind: "codex", model: null },
  task: { identifier: "TEST-1", title: "Run a command", description: null, prompt: "Run it.", workMode: "standard" },
  workspace: { cwd: "/tmp", repoUrl: null, repoRef: null, branchName: null },
  session: {
    normalizedSessionId: identity.sessionId,
    driverKind: "codex_app_server",
    protocolVersion: 1,
    lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null },
  },
  completionContract: {
    id: "contract-box-liveness",
    sha256: "contract-box-liveness-sha",
    schemaVersion: "paperclip.completion-contract.v1",
    contract: {
      revision: "1",
      objective: "Run a command",
      criteria: [{ id: "objective", requirement: "Run it." }],
    },
  },
  interactionResponses: [],
  credentialBindings: [],
};

const toolPayload = (status: "running" | "completed" | "failed") => ({
  schema: "paperclip.tool.execution.v1",
  executionId: "tool-bash-1",
  name: "bash",
  transport: "builtin",
  operation: "execute",
  status,
  output: null,
  outputBytes: 0,
  outputTruncated: false,
  outputDigest: null,
});

function prpEvent(
  seq: number,
  eventType: PrpEvent["eventType"],
  payload: Record<string, unknown>,
  turnId: string,
): PrpEvent {
  return {
    schema: "paperclip.prp.event.v1",
    sourceEventId: `runner-box-liveness:${identity.runId}:${seq}`,
    sourceSeq: seq,
    sourceInstanceId: "runner-box-liveness",
    sourceKind: "runner",
    runId: identity.runId,
    normalizedSessionId: identity.sessionId,
    turnId,
    eventType,
    schemaVersion: 1,
    priority: 0,
    emittedAt: "2026-12-21T00:00:00.000Z",
    payload,
  } as PrpEvent;
}

interface ScriptedSessionOptions {
  turnId?: string;
  onStart?: (session: ScriptedHarnessSession, turnId: string) => void;
  probe?: (input: NativeBoxCommandProbeInput) => Promise<NativeSessionBoxCommandProbeAnswer>;
  recoverySnapshot?: PersistedHarnessSession;
  recoveredEvents?: (session: ScriptedHarnessSession) => AsyncIterable<PrpEvent> | Iterable<PrpEvent>;
}

class ScriptedHarnessSession implements HarnessSession {
  readonly #queue: Array<PrpEvent | "end"> = [];
  #wake: (() => void) | null = null;
  #sequence = 0;
  #closed = false;
  #turnId: string | null = null;
  #semanticResult: PrpStructuredRunResult | null = null;
  #terminal: PrpTerminalState | null = null;
  readonly probeCalls: NativeBoxCommandProbeInput[] = [];
  readonly steers: string[] = [];
  readonly startedTurns: string[] = [];
  readonly #recoverySnapshot: PersistedHarnessSession | undefined;
  readonly #recoveredEvents: ScriptedSessionOptions["recoveredEvents"];

  constructor(private readonly options: ScriptedSessionOptions) {
    this.#recoverySnapshot = options.recoverySnapshot;
    this.#recoveredEvents = options.recoveredEvents;
  }

  ids() {
    return {
      driverSessionId: `driver-${identity.sessionId}`,
      providerSessionId: "provider-session",
      displayId: identity.sessionId,
    };
  }

  turnControlCapabilities() {
    return { steering: true, queuedFollowUp: false };
  }

  makeEvent(eventType: PrpEvent["eventType"], payload: Record<string, unknown>, turnId = this.#turnId ?? "turn-1") {
    if (eventType === "run.result.proposed") this.#semanticResult = result;
    if (eventType === "turn.completed") this.#terminal = terminal;
    this.#sequence += 1;
    return prpEvent(this.#sequence, eventType, payload, turnId);
  }

  push(eventType: PrpEvent["eventType"], payload: Record<string, unknown>, turnId = this.#turnId ?? "turn-1") {
    this.#queue.push(this.makeEvent(eventType, payload, turnId));
    this.#wake?.();
  }

  async *events(): AsyncIterable<PrpEvent> {
    if (this.#recoveredEvents && this.#sequence === 0) {
      for await (const event of this.#recoveredEvents(this)) {
        yield event;
      }
    }
    while (true) {
      const next = this.#queue.shift();
      if (next === "end") return;
      if (next) {
        yield next;
        continue;
      }
      if (this.#closed) return;
      await new Promise<void>((resolve) => { this.#wake = resolve; });
      this.#wake = null;
    }
  }

  async startTurn(): Promise<{ turnId: string }> {
    const turnId = this.options.turnId ?? "turn-1";
    this.#turnId = turnId;
    this.startedTurns.push(turnId);
    this.#semanticResult = null;
    this.#terminal = null;
    this.push("turn.started", { status: "inProgress" }, turnId);
    this.options.onStart?.(this, turnId);
    return { turnId };
  }

  async steer(value: { turnId: string; message: { role: "user"; text: string } }) {
    this.steers.push(value.message.text);
  }

  async probeBoxCommand(probeInput: NativeBoxCommandProbeInput) {
    this.probeCalls.push(probeInput);
    if (!this.options.probe) throw new Error("probe unavailable");
    return this.options.probe(probeInput);
  }

  async result() {
    if (!this.#semanticResult || !this.#terminal) return null;
    return { result: this.#semanticResult, terminal: this.#terminal, turnId: this.#turnId ?? "turn-1" };
  }

  async snapshot(): Promise<PersistedHarnessSession> {
    if (this.#recoverySnapshot && this.#turnId === null) return structuredClone(this.#recoverySnapshot);
    const base = this.#recoverySnapshot
      ? structuredClone(this.#recoverySnapshot)
      : {
          driverKind: "codex_app_server",
          driverSessionId: `driver-${identity.sessionId}`,
          providerSessionId: "provider-session",
          runId: identity.runId,
          normalizedSessionId: identity.sessionId,
          activeTurnId: null,
          lastSourceSequence: 0,
          semanticResult: null,
          terminalTurns: [],
          pendingRuntimeRequests: [],
          lineage: [],
        } as PersistedHarnessSession;
    return {
      ...base,
      activeTurnId: this.#turnId ?? base.activeTurnId,
      lastSourceSequence: Math.max(base.lastSourceSequence ?? 0, this.#sequence),
      semanticResult: this.#semanticResult
        ? { result: this.#semanticResult, fingerprint: JSON.stringify(this.#semanticResult), turnId: this.#turnId ?? "turn-1" }
        : base.semanticResult ?? null,
      terminalTurns: this.#terminal
        ? [
            ...(base.terminalTurns ?? []),
            { turnId: this.#turnId ?? "turn-1", fingerprint: JSON.stringify({ terminalState: "completed", result: this.#semanticResult, error: null }) },
          ]
        : base.terminalTurns ?? [],
    };
  }

  async close() {
    this.#closed = true;
    this.#queue.push("end");
    this.#wake?.();
  }
}

function scriptedDriver(options: ScriptedSessionOptions & { recovered?: boolean }) {
  const session = new ScriptedHarnessSession(options);
  const descriptor: HarnessDriverDescriptor = {
    kind: "test-provider",
    displayName: "Scripted deterministic provider",
    version: "1",
    protocolVersion: "prp.v1",
    capabilities: {
      resume: true,
      typedEvents: true,
      steering: true,
      interruption: true,
      structuredResult: true,
    },
  };
  const driver: HarnessDriver = {
    async descriptor() { return descriptor; },
    async openSession(_input: OpenHarnessSessionInput) { return session; },
    ...(options.recovered
      ? {
          async recoverSession(): Promise<HarnessSessionRecoveryResult> {
            return { recovered: true, session };
          },
        }
      : {}),
  };
  return { driver, backend: new HarnessDriverBackend(driver), session };
}

function controlPlane(): ControlPlanePort {
  return {
    async openRun() {},
    async checkpointSession() {},
    async appendEvent(event) {
      const prp = event as PrpEvent;
      return { cursor: prp.sourceSeq, highestContiguousSourceSeq: prp.sourceSeq, disposition: "committed" };
    },
    async replayEvents() { return { events: [], highestContiguousSourceSeq: 0 }; },
    async completeRun() {},
  };
}

async function flushTimers(ms: number) {
  await vi.advanceTimersByTimeAsync(ms);
  await Promise.resolve();
  await Promise.resolve();
}

describe("optional box-command liveness probe guards", () => {
  beforeEach(() => {
    process.env.PAPERCLIP_TOOL_COMMAND_LIVENESS_IDLE_MS = "100";
  });
  afterEach(() => {
    delete process.env.PAPERCLIP_TOOL_COMMAND_LIVENESS_IDLE_MS;
    delete process.env.PAPERCLIP_TOOL_COMMAND_LIVENESS_PROBE_TIMEOUT_MS;
    vi.useRealTimers();
  });

  it("does not mark completed between idle check and probe as lost", async () => {
    let completedProbe = false;
    const provider = scriptedDriver({
      onStart: (session, turnId) => {
        session.push("tool.execution.started", toolPayload("running"), turnId);
      },
      probe: async (probeInput) => {
        completedProbe = true;
        return { ...probeInput, result: "completed" };
      },
    });
    const execution = executeNativeSession({
      input,
      backend: provider.backend,
      controlPlane: controlPlane(),
      runnerInstanceId: "runner-box-liveness",
      controlPlaneInstanceId: "control-box-liveness",
      turnTimeoutMs: 0,
    });
    execution.catch(() => undefined);
    vi.useFakeTimers();
    try {
      await flushTimers(100);
      for (let i = 0; i < 100 && !completedProbe; i += 1) await Promise.resolve();
      expect(completedProbe).toBe(true);
      provider.session.push("run.result.proposed", result as unknown as Record<string, unknown>);
      provider.session.push("turn.completed", { status: "completed", error: null });
      await expect(execution).resolves.toMatchObject({ terminal: { runTerminalState: "succeeded" } });
      expect(provider.session.probeCalls).toHaveLength(1);
      expect(provider.session.steers).toHaveLength(0);
    } finally {
      await provider.session.close();
    }
  });

  it("fails open when the probe rejects and still accepts the completed command", async () => {
    let calls = 0;
    const provider = scriptedDriver({
      onStart: (session, turnId) => {
        session.push("tool.execution.started", toolPayload("running"), turnId);
      },
      probe: async () => {
        calls += 1;
        throw new Error("provider probe failed");
      },
    });
    const execution = executeNativeSession({
      input,
      backend: provider.backend,
      controlPlane: controlPlane(),
      runnerInstanceId: "runner-box-liveness",
      controlPlaneInstanceId: "control-box-liveness",
      turnTimeoutMs: 0,
    });
    execution.catch(() => undefined);
    vi.useFakeTimers();
    try {
      await flushTimers(100);
      expect(calls).toBe(1);
      await flushTimers(100);
      expect(calls, "a failed probe backs off instead of re-probing every idle window").toBe(1);
      await flushTimers(100);
      expect(calls).toBe(2);
      await flushTimers(400);
      provider.session.push("run.result.proposed", result as unknown as Record<string, unknown>);
      provider.session.push("turn.completed", { status: "completed", error: null });
      await expect(execution).resolves.toMatchObject({ terminal: { runTerminalState: "succeeded" } });
      expect(provider.session.steers).toHaveLength(0);
    } finally {
      await provider.session.close();
    }
  });

  it("ends with box_command_lost and tells the agent exactly once when the provider answers unknown", async () => {
    const provider = scriptedDriver({
      onStart: (session, turnId) => {
        session.push("tool.execution.started", toolPayload("running"), turnId);
      },
      probe: async (probeInput) => ({ ...probeInput, result: "unknown" }),
    });
    const execution = executeNativeSession({
      input,
      backend: provider.backend,
      controlPlane: controlPlane(),
      runnerInstanceId: "runner-box-liveness",
      controlPlaneInstanceId: "control-box-liveness",
      turnTimeoutMs: 0,
    });
    execution.catch(() => undefined);
    vi.useFakeTimers();
    try {
      await flushTimers(100);
      await expect(execution).rejects.toThrow(/box_command_lost/);
      expect(provider.session.probeCalls).toHaveLength(1);
      expect(provider.session.steers).toHaveLength(1);
      expect(provider.session.steers[0]).toContain("box_command_lost");
    } finally {
      await provider.session.close();
    }
  });

  it("keeps a long but live command running when the provider answers running", async () => {
    const provider = scriptedDriver({
      onStart: (session, turnId) => {
        session.push("tool.execution.started", toolPayload("running"), turnId);
      },
      probe: async (probeInput) => {
        queueMicrotask(() => {
          provider.session.push("tool.execution.progressed", toolPayload("running"));
          provider.session.push("tool.execution.completed", toolPayload("completed"));
          provider.session.push("run.result.proposed", result as unknown as Record<string, unknown>);
          provider.session.push("turn.completed", { status: "completed", error: null });
        });
        return { ...probeInput, result: "running" };
      },
    });
    const execution = executeNativeSession({
      input,
      backend: provider.backend,
      controlPlane: controlPlane(),
      runnerInstanceId: "runner-box-liveness",
      controlPlaneInstanceId: "control-box-liveness",
      turnTimeoutMs: 0,
    });
    execution.catch(() => undefined);
    vi.useFakeTimers();
    try {
      await flushTimers(100);
      await expect(execution).resolves.toMatchObject({ terminal: { runTerminalState: "succeeded" } });
      expect(provider.session.probeCalls).toHaveLength(1);
      expect(provider.session.steers).toHaveLength(0);
    } finally {
      await provider.session.close();
    }
  });

  it("never stacks a second probe while a hung provider call is still in flight", async () => {
    const never = new Promise<NativeSessionBoxCommandProbeAnswer>(() => undefined);
    const provider = scriptedDriver({
      onStart: (session, turnId) => {
        session.push("tool.execution.started", toolPayload("running"), turnId);
      },
      probe: () => never,
    });
    const execution = executeNativeSession({
      input,
      backend: provider.backend,
      controlPlane: controlPlane(),
      runnerInstanceId: "runner-box-liveness",
      controlPlaneInstanceId: "control-box-liveness",
      turnTimeoutMs: 0,
    });
    execution.catch(() => undefined);
    vi.useFakeTimers();
    try {
      await flushTimers(0);
      await flushTimers(100);
      expect(provider.session.probeCalls).toHaveLength(1);
      await flushTimers(5_100);
      await flushTimers(1_000);
      expect(provider.session.probeCalls, "one hung provider probe must remain the only probe in flight").toHaveLength(1);
    } finally {
      await provider.session.close();
    }
  });

  it("backs off with doubling and a cap after failed probes", async () => {
    let calls = 0;
    const provider = scriptedDriver({
      onStart: (session, turnId) => {
        session.push("tool.execution.started", toolPayload("running"), turnId);
      },
      probe: async () => {
        calls += 1;
        throw new Error("probe unavailable");
      },
    });
    const execution = executeNativeSession({
      input,
      backend: provider.backend,
      controlPlane: controlPlane(),
      runnerInstanceId: "runner-box-liveness",
      controlPlaneInstanceId: "control-box-liveness",
      turnTimeoutMs: 0,
    });
    execution.catch(() => undefined);
    vi.useFakeTimers();
    try {
      await flushTimers(100);
      expect(calls).toBe(1);
      for (const delay of [200, 400, 800, 1600, 3200, 6400, 12800, 25600, 51200, 102400, 204800, 300000, 300000]) {
        const before = calls;
        await flushTimers(delay - 1);
        expect(calls, `no probe before the ${delay} ms backoff elapses`).toBe(before);
        await flushTimers(1);
        expect(calls, `one probe after the ${delay} ms backoff`).toBe(before + 1);
      }
    } finally {
      await provider.session.close();
    }
  });

  it("uses the 60 s idle default when the env override is absent and the turn timeout is 0", async () => {
    delete process.env.PAPERCLIP_TOOL_COMMAND_LIVENESS_IDLE_MS;
    const provider = scriptedDriver({
      onStart: (session, turnId) => {
        session.push("tool.execution.started", toolPayload("running"), turnId);
      },
      probe: async (probeInput) => ({ ...probeInput, result: "running" }),
    });
    const execution = executeNativeSession({
      input,
      backend: provider.backend,
      controlPlane: controlPlane(),
      runnerInstanceId: "runner-box-liveness",
      controlPlaneInstanceId: "control-box-liveness",
      turnTimeoutMs: 0,
    });
    execution.catch(() => undefined);
    vi.useFakeTimers();
    try {
      await flushTimers(59_999);
      expect(provider.session.probeCalls, "default idle timer has not elapsed yet").toHaveLength(0);
      await flushTimers(1);
      expect(provider.session.probeCalls, "default 60 s idle bound is read by toolCommandLivenessIdleMs").toHaveLength(1);
    } finally {
      await provider.session.close();
    }
  });

  it("ignores an unknown answer carrying another execution or turn id", async () => {
    let calls = 0;
    const provider = scriptedDriver({
      onStart: (session, turnId) => {
        session.push("tool.execution.started", toolPayload("running"), turnId);
      },
      probe: async (probeInput) => {
        calls += 1;
        if (calls === 1) {
          return { turnId: "other-turn", executionId: "other-execution", result: "unknown" };
        }
        return { ...probeInput, result: "unknown" };
      },
    });
    const execution = executeNativeSession({
      input,
      backend: provider.backend,
      controlPlane: controlPlane(),
      runnerInstanceId: "runner-box-liveness",
      controlPlaneInstanceId: "control-box-liveness",
      turnTimeoutMs: 0,
    });
    execution.catch(() => undefined);
    vi.useFakeTimers();
    try {
      await flushTimers(100);
      expect(provider.session.probeCalls).toHaveLength(1);
      expect(provider.session.steers, "a foreign probe answer must not steer or fail this turn").toHaveLength(0);
      await flushTimers(200);
      await expect(execution).rejects.toThrow(/box_command_lost/);
      expect(provider.session.probeCalls).toHaveLength(2);
      expect(provider.session.steers).toHaveLength(1);
    } finally {
      await provider.session.close();
    }
  });

  it("drops an old turn's timer after a restart continuation starts the current turn", async () => {
    const oldFailure = { code: "provider_turn_lost_on_restore", recoverable: true };
    const checkpoint: PersistedNativeSession = {
      backendKind: "runner", driverKind: "codex_app_server", sessionId: identity.sessionId, identity,
      providerSessionId: "provider-session", cursor: "0", activeTurnId: "turn-old",
      terminalTurns: [], semanticResult: null, pendingRuntimeRequests: [], lineage: [],
    };
    const recoveredSnapshot: PersistedHarnessSession = {
      driverKind: "codex_app_server",
      driverSessionId: `driver-${identity.sessionId}`,
      providerSessionId: "provider-session",
      runId: identity.runId,
      normalizedSessionId: identity.sessionId,
      activeTurnId: null,
      lastSourceSequence: 0,
      semanticResult: null,
      terminalTurns: [{
        turnId: "turn-old",
        fingerprint: JSON.stringify({ terminalState: "failed", error: oldFailure, result: null }),
      }],
      pendingRuntimeRequests: [],
      lineage: [],
    };
    let releaseNewTurn!: () => void;
    const gate = new Promise<void>((resolve) => { releaseNewTurn = resolve; });
    const provider = scriptedDriver({
      recovered: true,
      turnId: "turn-new",
      recoverySnapshot: recoveredSnapshot,
      recoveredEvents: async function* (session) {
        yield session.makeEvent("tool.execution.started", toolPayload("running"), "turn-old");
        yield session.makeEvent("turn.failed", { status: "failed", error: oldFailure }, "turn-old");
        await gate;
        yield session.makeEvent("run.result.proposed", result as unknown as Record<string, unknown>, "turn-new");
        yield session.makeEvent("turn.completed", { status: "completed", error: null }, "turn-new");
      },
      probe: async (probeInput) => ({ ...probeInput, result: "unknown" }),
    });
    const execution = executeNativeSession({
      input, backend: provider.backend, controlPlane: controlPlane(), persistedSession: checkpoint,
      runnerInstanceId: "runner-box-liveness", controlPlaneInstanceId: "control-box-liveness",
      resumeInterruptedTurn: true, turnTimeoutMs: 0,
    });
    execution.catch(() => undefined);
    vi.useFakeTimers();
    try {
      await flushTimers(0);
      for (let i = 0; i < 100 && provider.session.startedTurns.length === 0; i += 1) {
        await Promise.resolve();
      }
      expect(provider.session.startedTurns).toEqual(["turn-new"]);
      await flushTimers(100);
      expect(provider.session.probeCalls, "the old turn's command must not probe after its restart continuation").toHaveLength(0);
      expect(provider.session.steers).toHaveLength(0);
      releaseNewTurn();
      await expect(execution).resolves.toMatchObject({ terminal: { runTerminalState: "succeeded" } });
    } finally {
      releaseNewTurn();
      await provider.session.close();
    }
  });
});
