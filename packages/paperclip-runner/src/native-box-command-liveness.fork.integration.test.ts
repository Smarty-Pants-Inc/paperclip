/**
 * Guard cases for the optional box-command liveness probe contract:
 * a completed answer or a failed probe never marks a command lost, while the
 * provider's string "unknown" answer ends the call with box_command_lost and
 * tells the agent on the same conversation.
 */
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import type { ControlPlanePort } from "./contracts/control-plane-port.js";
import type { NativeExecutionInputV1 } from "./contracts/native-execution.js";
import type {
  NativeSession,
  NativeSessionBackend,
  PersistedNativeSession,
} from "./contracts/native-session-backend.js";
import type { PrpEvent, PrpStructuredRunResult, PrpTerminalState } from "./protocol/replay-contract.js";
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

const toolPayload = (status: "running" | "completed" | "progressed" | "failed", extra: Record<string, unknown> = {}) => ({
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
  ...extra,
});

type HarnessScenario = {
  probe: () => Promise<"running" | "unknown" | "completed">;
  onStart?: (push: (eventType: PrpEvent["eventType"], payload: Record<string, unknown>) => void) => void;
};

function createHarness(scenario: HarnessScenario) {
  const queue: Array<PrpEvent | "end"> = [];
  let wake: (() => void) | null = null;
  let sequence = 0;
  let completed = false;
  const probeCalls: string[] = [];
  const messages: string[] = [];
  const committed: PrpEvent[] = [];

  const push = (eventType: PrpEvent["eventType"], payload: Record<string, unknown> = {}) => {
    if (eventType === "run.result.proposed") completed = true;
    sequence += 1;
    queue.push({
      schema: "paperclip.prp.event.v1",
      sourceEventId: `runner-box-liveness:${identity.runId}:${sequence}`,
      sourceSeq: sequence,
      sourceInstanceId: "runner-box-liveness",
      sourceKind: "runner",
      runId: identity.runId,
      normalizedSessionId: identity.sessionId,
      turnId: "turn-1",
      eventType,
      schemaVersion: 1,
      priority: 0,
      emittedAt: "2026-12-21T00:00:00.000Z",
      payload,
    });
    wake?.();
  };
  const session: NativeSession = {
    identity: () => identity,
    async capabilities() {
      return { resume: false, typedEvents: true, steering: true, interruption: true, structuredResult: true };
    },
    async *events() {
      while (true) {
        const next = queue.shift();
        if (next === "end") return;
        if (next) {
          yield next;
          continue;
        }
        await new Promise<void>(resolve => { wake = resolve; });
        wake = null;
      }
    },
    async startTurn() {
      push("turn.started", { status: "inProgress" });
      push("tool.execution.started", toolPayload("running"));
      scenario.onStart?.(push);
      return { turnId: "turn-1" };
    },
    async steer(value) {
      messages.push(value.message.text);
    },
    async probeBoxCommand({ executionId }) {
      probeCalls.push(executionId);
      return scenario.probe();
    },
    async result() {
      return completed ? { result, terminal, turnId: "turn-1" } : null;
    },
    async snapshot() {
      return {
        backendKind: "mock",
        sessionId: identity.sessionId,
        identity,
        providerSessionId: "provider-session",
        cursor: String(sequence),
        activeTurnId: null,
        terminalTurns: [],
        semanticResult: null,
        pendingRuntimeRequests: [],
        lineage: [],
      } as PersistedNativeSession;
    },
    async close() {
      queue.push("end");
      wake?.();
    },
  };
  const backend: NativeSessionBackend = {
    async descriptor() {
      return {
        kind: "mock",
        name: "box-liveness-fixture",
        version: "1",
        capabilities: { resume: false, typedEvents: true, steering: true, interruption: true, structuredResult: true },
      };
    },
    async openSession() {
      return session;
    },
  };
  const controlPlane: ControlPlanePort = {
    async openRun() {},
    async checkpointSession() {},
    async appendEvent(event) {
      const prp = event as PrpEvent;
      committed.push(prp);
      return { cursor: prp.sourceSeq, highestContiguousSourceSeq: prp.sourceSeq, disposition: "committed" };
    },
    async replayEvents(query) {
      const events = committed.filter(event => event.sourceInstanceId === query.sourceInstanceId);
      return {
        events: events.filter(event => event.sourceSeq > query.afterSourceSeq).slice(0, query.limit),
        highestContiguousSourceSeq: committed.length,
      };
    },
    async completeRun() {},
  };
  const execution = executeNativeSession({
    input,
    backend,
    controlPlane,
    runnerInstanceId: "runner-box-liveness",
    controlPlaneInstanceId: "control-box-liveness",
    turnTimeoutMs: 0,
  });
  execution.catch(() => undefined);
  return { execution, session, probeCalls, messages };
}

describe("optional box-command liveness probe guards", () => {
  beforeEach(() => {
    process.env.PAPERCLIP_TOOL_COMMAND_LIVENESS_IDLE_MS = "40";
  });
  afterEach(() => {
    delete process.env.PAPERCLIP_TOOL_COMMAND_LIVENESS_IDLE_MS;
  });

  it("does not mark completed between idle check and probe as lost", async () => {
    const harness = createHarness({
      probe: async () => "completed",
      onStart: (push) => {
        setTimeout(() => {
          push("tool.execution.progressed", toolPayload("progressed", { output: "done\n" }));
          push("tool.execution.completed", toolPayload("completed"));
          push("run.result.proposed", result as unknown as Record<string, unknown>);
          push("turn.completed", { status: "completed", error: null });
        }, 120);
      },
    });
    try {
      await expect(harness.execution).resolves.toMatchObject({
        terminal: { runTerminalState: "succeeded" },
      });
      expect(harness.probeCalls.length).toBeGreaterThan(0);
    } finally {
      await harness.session.close({ reason: "test cleanup" });
    }
  });

  it("fails open when the probe rejects and still accepts the completed command", async () => {
    const harness = createHarness({
      probe: async () => { throw new Error("provider probe failed"); },
      onStart: (push) => {
        setTimeout(() => {
          push("run.result.proposed", result as unknown as Record<string, unknown>);
          push("turn.completed", { status: "completed", error: null });
        }, 120);
      },
    });
    try {
      await expect(harness.execution).resolves.toMatchObject({
        terminal: { runTerminalState: "succeeded" },
      });
      expect(harness.probeCalls.length).toBeGreaterThanOrEqual(2);
    } finally {
      await harness.session.close({ reason: "test cleanup" });
    }
  });

  it("ends with box_command_lost and tells the agent when the provider answers unknown", async () => {
    const harness = createHarness({ probe: async () => "unknown" });
    try {
      await expect(harness.execution).rejects.toThrow(/box_command_lost/);
      expect(harness.probeCalls.length).toBeGreaterThan(0);
      expect(harness.messages.join("\n")).toContain("box_command_lost");
    } finally {
      await harness.session.close({ reason: "test cleanup" });
    }
  });
});
