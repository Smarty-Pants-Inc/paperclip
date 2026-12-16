// Ours (fork-only): a Pi (pi_rpc) turn lost when runnerd restores the provider.
// The Pi proxy restarts Pi on the same session file on thread/resume, and runnerd
// reports its lost turn as recoverable. The run continues that conversation once,
// as for Codex, ACPX and OpenCode, instead of ending native_provider_terminal_failed
// (which starts the next run in a fresh provider session).
import { describe, expect, it, vi } from "vitest";
import type { ControlPlanePort } from "./contracts/control-plane-port.js";
import type { NativeExecutionInputV1 } from "./contracts/native-execution.js";
import type { NativeSession, NativeSessionBackend, PersistedNativeSession } from "./contracts/native-session-backend.js";
import { PAPERCLIP_CONVERSATION_REPLY_INSTRUCTION } from "./contracts/runtime-context-prompts.js";
import type { PrpEvent, PrpStructuredRunResult, PrpTerminalState } from "./protocol/replay-contract.js";
import { executeNativeSession } from "./native-session-runtime.js";

const identity = {
  runId: "run-recovery",
  sessionId: "session-recovery",
  companyId: "company-recovery",
  issueId: "issue-recovery",
  agentId: "agent-recovery",
};

const result: PrpStructuredRunResult = {
  schema: "paperclip.run_result.v1",
  reportedWorkDisposition: "done",
  summary: "Recovered native work completed.",
  completionClaim: {
    contractRevision: "1",
    objectiveSatisfied: true,
    criteria: [{ criterionId: "objective", status: "satisfied", evidenceRefs: [] }],
    remainingWork: [],
  },
  evidence: [],
  verification: [{ commandOrCheck: "recovery", status: "passed" }],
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
    executionWorkspaceId: "workspace-recovery",
  },
  task: {
    identifier: "PAP-RECOVERY",
    title: "Recover native work",
    description: null,
    prompt: "# PAP-RECOVERY: Recover native work",
    workMode: "standard",
  },
  workspace: { cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
  session: {
    normalizedSessionId: identity.sessionId,
    driverKind: "pi_rpc",
    protocolVersion: 1,
    lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null },
  },
  provider: { kind: "pi_rpc", model: "openai/fixture" },
  completionContract: {
    id: "contract-recovery",
    sha256: "contract-recovery-sha",
    schemaVersion: "paperclip.completion-contract.v1",
    contract: {
      revision: "1",
      objective: "Recover native work",
      criteria: [{ id: "objective", requirement: "Complete after recovery" }],
    },
  },
  interactionResponses: [],
  credentialBindings: [],
};

function runnerEvent(sourceSeq: number, eventType: PrpEvent["eventType"], payload: Record<string, unknown> = {}): PrpEvent {
  return {
    schema: "paperclip.prp.event.v1",
    sourceEventId: `runner-recovery:${identity.runId}:${sourceSeq}`,
    sourceSeq,
    sourceInstanceId: "runner-recovery",
    sourceKind: "runner",
    runId: identity.runId,
    normalizedSessionId: identity.sessionId,
    turnId: "turn-recovery",
    eventType,
    schemaVersion: 1,
    priority: 0,
    emittedAt: "2026-08-09T00:00:00.000Z",
    payload,
  };
}

function expectRestartContinuationGuidance(text: string) {
  const events = String(JSON.parse(text).events);
  expect(events).toContain("This is a resumed session. The process running the previous turn was lost");
  expect(events).toContain("check the workspace for the outputs or artifacts");
  expect(events).toContain("If the expected output is missing, re-run the command.");
  expect(events).toContain("Reconcile any unfinished tool or command");
  expect(events).toContain("Before you repeat an action with external effects");
}

describe("a Pi turn lost when runnerd restores the provider", () => {
    it.each([
      { label: "a Pi task", provider: { kind: "pi_rpc" as const, model: "openai/fixture" }, finish: "Then invoke exactly one paperclip_finish or paperclip_block" },
      { label: "a Pi conversation", provider: { kind: "pi_rpc" as const, model: "openai/fixture", conversationMode: true as const }, finish: PAPERCLIP_CONVERSATION_REPLY_INSTRUCTION },
    ])("continues $label's own turn once when runnerd restores Pi mid-execution", async ({ provider, finish }) => {
      const executionInput = structuredClone(input);
      executionInput.provider = provider;
      const failure = { code: "provider_turn_lost_on_restore", recoverable: true };
      const interrupted: PersistedNativeSession = {
        backendKind: "runner", driverKind: "pi_rpc", sessionId: "thread-recovery", identity,
        providerSessionId: "provider-recovery", cursor: "0", activeTurnId: null, semanticResult: null,
        pendingRuntimeRequests: [], lineage: [],
        terminalTurns: [{ turnId: "turn-recovery", fingerprint: JSON.stringify({ terminalState: "failed", error: failure, result: null }) }],
      };
      let turnStarts = 0;
      const startTurn = vi.fn<NativeSession["startTurn"]>(async () => ({
        turnId: ++turnStarts === 1 ? "turn-recovery" : "turn-continuation",
      }));
      const session: NativeSession = {
        identity: () => identity,
        async capabilities() { return { resume: true, typedEvents: true, steering: false, interruption: true, structuredResult: true }; },
        async *events() {
          yield { ...runnerEvent(1, "turn.failed", { status: "failed", error: failure }), turnId: "turn-recovery" };
          if (startTurn.mock.calls.length < 2) return;
          yield { ...runnerEvent(2, "turn.completed", { status: "completed" }), turnId: "turn-continuation" };
        },
        startTurn,
        async result() { return startTurn.mock.calls.length > 1 ? { result, terminal, turnId: "turn-continuation" } : null; },
        async snapshot() { return startTurn.mock.calls.length ? structuredClone(interrupted) : { ...structuredClone(interrupted), terminalTurns: [] }; },
        async close() {},
      };
      const events: PrpEvent[] = [];
      const backend: NativeSessionBackend = {
        async descriptor() { return { kind: "runner", name: "pi-restore", version: "1", capabilities: await session.capabilities() }; },
        async openSession() { return session; },
        async recoverSession() { throw new Error("a fresh execution opens its own session"); },
      };
      const port: ControlPlanePort = {
        async openRun() {},
        async checkpointSession() {},
        async appendEvent(event: PrpEvent) { events.push(event); return { cursor: events.length, highestContiguousSourceSeq: event.sourceSeq, disposition: "committed" }; },
        async replayEvents() { return { events: [], highestContiguousSourceSeq: 0 }; },
        async completeRun() {},
      };
      const execution = executeNativeSession({
        input: executionInput, backend, controlPlane: port,
        runnerInstanceId: "runner-recovery", controlPlaneInstanceId: "control-recovery",
      });
      await expect(execution).resolves.toMatchObject({ result, turnId: "turn-continuation", terminal: { runTerminalState: "succeeded" } });
      // One continuation: the original turn and exactly one more, in the same session.
      expect(startTurn).toHaveBeenCalledTimes(2);
      const submitted = startTurn.mock.calls[1]![0] as Parameters<NativeSession["startTurn"]>[0];
      expect(submitted.continuation).toBe(true);
      expectRestartContinuationGuidance(submitted.message.text);
      expect(String(JSON.parse(submitted.message.text).events)).toContain(finish);
      // The continuation is a nudge, not the task again; nothing replays the lost turn's tool calls.
      expect(submitted.message.text).not.toContain(executionInput.task.prompt);
      expect(events.filter(event => event.eventType === "run.terminal")).toHaveLength(1);
    });


  // A second loss in the same execution: the continuation itself is lost to
  // another restore. The run keeps base's outcome (a failed run with a
  // needs_review result, which the server retries once in the same session),
  // not a permanent provider failure that starts the next run fresh.
  it("settles base's failed outcome, not a permanent failure, when the continuation is lost too", async () => {
    const failure = { code: "provider_turn_lost_on_restore", recoverable: true };
    const interrupted: PersistedNativeSession = {
      backendKind: "runner", driverKind: "pi_rpc", sessionId: "thread-recovery", identity,
      providerSessionId: "provider-recovery", cursor: "0", activeTurnId: null, semanticResult: null,
      pendingRuntimeRequests: [], lineage: [],
      terminalTurns: [{ turnId: "turn-recovery", fingerprint: JSON.stringify({ terminalState: "failed", error: failure, result: null }) }],
    };
    let turnStarts = 0;
    const startTurn = vi.fn<NativeSession["startTurn"]>(async () => ({
      turnId: ++turnStarts === 1 ? "turn-recovery" : "turn-continuation",
    }));
    const session: NativeSession = {
      identity: () => identity,
      async capabilities() { return { resume: true, typedEvents: true, steering: false, interruption: true, structuredResult: true }; },
      async *events() {
        yield { ...runnerEvent(1, "turn.failed", { status: "failed", error: failure }), turnId: "turn-recovery" };
        if (startTurn.mock.calls.length < 2) return;
        yield { ...runnerEvent(2, "turn.failed", { status: "failed", error: failure }), turnId: "turn-continuation" };
      },
      startTurn,
      async result() { return null; },
      async snapshot() { return startTurn.mock.calls.length ? structuredClone(interrupted) : { ...structuredClone(interrupted), terminalTurns: [] }; },
      async close() {},
    };
    const events: PrpEvent[] = [];
    const completed: unknown[] = [];
    const backend: NativeSessionBackend = {
      async descriptor() { return { kind: "runner", name: "pi-restore", version: "1", capabilities: await session.capabilities() }; },
      async openSession() { return session; },
      async recoverSession() { throw new Error("a fresh execution opens its own session"); },
    };
    const port: ControlPlanePort = {
      async openRun() {},
      async checkpointSession() {},
      async appendEvent(event: PrpEvent) { events.push(event); return { cursor: events.length, highestContiguousSourceSeq: event.sourceSeq, disposition: "committed" }; },
      async replayEvents() { return { events: [], highestContiguousSourceSeq: 0 }; },
      async completeRun(value) { completed.push(structuredClone(value)); },
    };
    const execution = executeNativeSession({
      input, backend, controlPlane: port,
      runnerInstanceId: "runner-recovery", controlPlaneInstanceId: "control-recovery",
    });
    await expect(execution).resolves.toMatchObject({
      turnId: "turn-continuation",
      result: { reportedWorkDisposition: "needs_review", summary: "The Pi run failed before it completed." },
      terminal: { turnTerminalState: "failed", runTerminalState: "failed", reportedWorkDisposition: "needs_review" },
    });
    // Still one continuation only: the second loss starts no third turn.
    expect(startTurn).toHaveBeenCalledTimes(2);
    expect(completed).toHaveLength(1);
    expect(completed[0]).toMatchObject({
      result: { completionClaim: { objectiveSatisfied: false, contractRevision: "1" } },
      terminal: { runTerminalState: "failed" },
    });
  });

  // A Pi turn the controller does not continue (an on-demand compaction) is lost
  // to a restore. Runnerd marks every Pi lost turn recoverable and withholds the failed
  // result, so the controller has to settle base's failed outcome itself: a permanent
  // provider failure would end the session and start the next run in a fresh one.
  it("settles base's failed outcome, not a permanent failure, when an on-demand compaction is lost on a Pi restore", async () => {
    const failure = { code: "provider_turn_lost_on_restore", recoverable: true };
    const checkpoint: PersistedNativeSession = {
      backendKind: "runner", driverKind: "pi_rpc", sessionId: "thread-recovery", identity,
      providerSessionId: "provider-recovery", cursor: "0", activeTurnId: "turn-recovery",
      terminalTurns: [], semanticResult: null, pendingRuntimeRequests: [], lineage: [],
    };
    const interrupted: PersistedNativeSession = {
      ...checkpoint, activeTurnId: null,
      terminalTurns: [{ turnId: "turn-recovery", fingerprint: JSON.stringify({ terminalState: "failed", error: failure, result: null }) }],
    };
    const startTurn = vi.fn<NativeSession["startTurn"]>(async () => ({ turnId: "turn-continuation" }));
    const session: NativeSession = {
      identity: () => identity,
      async capabilities() { return { resume: true, typedEvents: true, steering: false, interruption: true, structuredResult: true }; },
      async *events() { yield runnerEvent(1, "turn.failed", { status: "failed", error: failure }); },
      startTurn,
      async result() { return null; },
      async snapshot() { return structuredClone(interrupted); },
      async close() {},
    };
    const backend: NativeSessionBackend = {
      async descriptor() { return { kind: "runner", name: "pi-restore", version: "1", capabilities: await session.capabilities() }; },
      async openSession() { throw new Error("must preserve the provider session"); },
      async recoverSession() { return { recovered: true, session }; },
    };
    const completed: unknown[] = [];
    const port: ControlPlanePort = {
      async openRun() {},
      async checkpointSession() {},
      async appendEvent(event: PrpEvent) { return { cursor: event.sourceSeq, highestContiguousSourceSeq: event.sourceSeq, disposition: "committed" }; },
      async replayEvents() { return { events: [], highestContiguousSourceSeq: 0 }; },
      async completeRun(value) { completed.push(structuredClone(value)); },
    };
    await expect(executeNativeSession({
      input, backend, controlPlane: port, persistedSession: checkpoint,
      runnerInstanceId: "runner-recovery", controlPlaneInstanceId: "control-recovery",
      resumeInterruptedTurn: true, sessionCompaction: { requestId: "compact-1" },
    })).resolves.toMatchObject({
      turnId: "turn-recovery",
      result: { reportedWorkDisposition: "needs_review", summary: "The Pi run failed before it completed." },
      terminal: { turnTerminalState: "failed", runTerminalState: "failed", reportedWorkDisposition: "needs_review" },
    });
    // No continuation and no task work: the turn is settled, not restarted.
    expect(startTurn).not.toHaveBeenCalled();
    expect(completed).toHaveLength(1);
  });

  // The Pi driver prompts ONLY the continuation's `events` text (plus its own run
  // context); it ignores other fields. Mirrors the served Pi driver's extraction:
  // a paperclip.native-continuation.v1 message is prompted as `events`.
  function piDriverPromptedText(messageText: string): string {
    const value = JSON.parse(messageText) as { schema?: unknown; events?: unknown };
    expect(value.schema).toBe("paperclip.native-continuation.v1");
    expect(typeof value.events).toBe("string");
    return value.events as string;
  }

  // A person's steer that Pi accepted but never wrote to history before the loss
  // is not replayed inside the continuation (Pi prompts only its events text). The server is told
  // which steers Pi never took in and hands them back as input at the run's end.
  it("does not replay unread steered messages inside a Pi restart continuation", async () => {
    const failure = { code: "provider_turn_lost_on_restore", recoverable: true };
    const steers = [
      { id: "comment-b", text: "B: also update the changelog" },
      { id: "comment-c", text: "C: and skip the flaky test" },
    ];
    const interrupted: PersistedNativeSession = {
      backendKind: "runner", driverKind: "pi_rpc", sessionId: "thread-recovery", identity,
      providerSessionId: "provider-recovery", cursor: "0", activeTurnId: null, semanticResult: null,
      pendingRuntimeRequests: [], lineage: [],
      terminalTurns: [{ turnId: "turn-recovery", fingerprint: JSON.stringify({ terminalState: "failed", error: failure, result: null }) }],
    };
    let turnStarts = 0;
    const startTurn = vi.fn<NativeSession["startTurn"]>(async () => ({
      turnId: ++turnStarts === 1 ? "turn-recovery" : "turn-continuation",
    }));
    const session: NativeSession = {
      identity: () => identity,
      async capabilities() { return { resume: true, typedEvents: true, steering: false, interruption: true, structuredResult: true }; },
      async *events() {
        yield { ...runnerEvent(1, "turn.failed", { status: "failed", error: failure }), turnId: "turn-recovery" };
        if (startTurn.mock.calls.length < 2) return;
        yield { ...runnerEvent(2, "turn.completed", { status: "completed" }), turnId: "turn-continuation" };
      },
      startTurn,
      async result() { return startTurn.mock.calls.length > 1 ? { result, terminal, turnId: "turn-continuation" } : null; },
      async snapshot() { return startTurn.mock.calls.length ? structuredClone(interrupted) : { ...structuredClone(interrupted), terminalTurns: [] }; },
      async close() {},
    };
    const backend: NativeSessionBackend = {
      async descriptor() { return { kind: "runner", name: "pi-restore", version: "1", capabilities: await session.capabilities() }; },
      async openSession() { return session; },
      async recoverSession() { throw new Error("a fresh execution opens its own session"); },
    };
    const port: ControlPlanePort = {
      async openRun() {},
      async checkpointSession() {},
      async appendEvent(event: PrpEvent) { return { cursor: 1, highestContiguousSourceSeq: event.sourceSeq, disposition: "committed" }; },
      async replayEvents() { return { events: [], highestContiguousSourceSeq: 0 }; },
      async completeRun() {},
    };
    const getUnreadSteeredMessages = vi.fn(async () => structuredClone(steers));
    const recordUnheardSteers = vi.fn(async (_ids: string[]) => undefined);
    await expect(executeNativeSession({
      input, backend, controlPlane: port, getUnreadSteeredMessages, recordUnheardSteers,
      runnerInstanceId: "runner-recovery", controlPlaneInstanceId: "control-recovery",
    })).resolves.toMatchObject({ turnId: "turn-continuation" });
    expect(startTurn).toHaveBeenCalledTimes(2);
    const submitted = startTurn.mock.calls[1]![0] as Parameters<NativeSession["startTurn"]>[0];
    // Pi prompts only the continuation's `events` text (see piDriverPromptedText).
    const prompted = piDriverPromptedText(submitted.message.text);
    expectRestartContinuationGuidance(submitted.message.text);
    for (const steer of steers) {
      expect(prompted).not.toContain(steer.text);
      expect(submitted.message.text).not.toContain(steer.text);
    }
    expect(JSON.parse(submitted.message.text)).not.toHaveProperty("steeredMessages");
    // The server is told which steers Pi never took in, and hands them back as input at the run's end.
    expect(getUnreadSteeredMessages).toHaveBeenCalledTimes(1);
    expect(recordUnheardSteers).toHaveBeenCalledExactlyOnceWith(steers.map(steer => steer.id));
  });
});
