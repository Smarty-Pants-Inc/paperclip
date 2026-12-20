import { describe, expect, it, vi } from "vitest";
import type { ControlPlanePort } from "./contracts/control-plane-port.js";
import type { NativeExecutionInputV1 } from "./contracts/native-execution.js";
import type { NativeSession, NativeSessionBackend, PersistedNativeSession } from "./contracts/native-session-backend.js";
import type { PrpEvent } from "./protocol/replay-contract.js";
import { executeNativeSession } from "./native-session-runtime.js";

const identity = { runId: "run-start-cursor", sessionId: "session-start-cursor", companyId: "company-start-cursor",
  issueId: "issue-start-cursor", agentId: "agent-start-cursor" };

const input: NativeExecutionInputV1 = {
  schema: "paperclip.native-execution-input.v1",
  binding: { companyId: identity.companyId, runId: identity.runId, issueId: identity.issueId, agentId: identity.agentId,
    executionWorkspaceId: "workspace-start-cursor" },
  task: { identifier: "PAP-CURSOR", title: "Compact a Pi session", description: null, prompt: "# PAP-CURSOR", workMode: "standard" },
  workspace: { cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
  session: { normalizedSessionId: identity.sessionId, driverKind: "pi_rpc", protocolVersion: 1,
    lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
  provider: { kind: "pi_rpc", model: "fixture-model" },
  completionContract: { id: "contract-start-cursor", sha256: "contract-start-cursor-sha", schemaVersion: "paperclip.completion-contract.v1",
    contract: { revision: "1", objective: "Compact", criteria: [{ id: "objective", requirement: "Compact" }] } },
  interactionResponses: [],
  credentialBindings: [],
};

function runnerEvent(sourceSeq: number, eventType: PrpEvent["eventType"], payload: Record<string, unknown> = {}): PrpEvent {
  return { schema: "paperclip.prp.event.v1", sourceEventId: `runner-start-cursor:${identity.runId}:${sourceSeq}`, sourceSeq,
    sourceInstanceId: "runner-start-cursor", sourceKind: "runner", runId: identity.runId, normalizedSessionId: identity.sessionId,
    turnId: "turn-start-cursor", eventType, schemaVersion: 1, priority: 0, emittedAt: "2026-12-20T00:00:00.000Z", payload };
}

/**
 * Ours: Pi maintenance keeps its run's start cursor (the event boundary its journal reads from) on every checkpoint.
 * Upstream's checkpoint now also carries the disposition-recovery fields; the two were merged into one checkpoint
 * object. Each checkpoint of a Pi maintenance run must hold the saved start cursor, alone or beside those fields.
 */
describe("a Pi maintenance run's checkpoints keep its start cursor", () => {
  const capabilities = { resume: true, typedEvents: true, steering: false, interruption: true, structuredResult: true };
  const sessionSnapshot = (): PersistedNativeSession => ({ backendKind: "mock", sessionId: "driver-start-cursor",
    identity, providerSessionId: "provider-start-cursor", cursor: "12", activeTurnId: "turn-start-cursor",
    pendingRuntimeRequests: [], lineage: [] });
  // A restart while the compaction turn is still active: the run waits on its own turn.
  function compactingSession(): NativeSession {
    return {
      identity: () => identity,
      async capabilities() { return capabilities; },
      // This run's journal starts after the saved start cursor (7).
      async *events() {
        yield runnerEvent(8, "turn.started");
        yield runnerEvent(9, "context.compacted", { schema: "paperclip.context.compacted.v1", compactionId: "cmp_start_cursor",
          reason: "manual", preTokens: 1200, postTokens: null, sameSession: true });
        yield runnerEvent(10, "turn.completed");
      },
      startTurn: vi.fn(async () => ({ turnId: "turn-start-cursor" })),
      async result() { return null; },
      async snapshot() { return sessionSnapshot(); },
      close: vi.fn(async () => {}),
    };
  }

  it.each([
    { name: "alone", disposition: false },
    { name: "beside an inherited disposition-recovery turn", disposition: true },
  ])("holds the saved start cursor $name", async ({ disposition }) => {
    const checkpoints: Record<string, unknown>[] = [];
    // The run's durable journal: what was appended is what replays (the Pi maintenance journal reads it).
    const journal: PrpEvent[] = [];
    const port: ControlPlanePort = {
      async openRun() {},
      async checkpointSession(snapshot) { checkpoints.push(structuredClone(snapshot) as unknown as Record<string, unknown>); },
      async appendEvent(event) {
        const prp = event as PrpEvent;
        if (prp.sourceKind === "runner" && !journal.some(saved => saved.sourceSeq === prp.sourceSeq)) journal.push(structuredClone(prp));
        return { cursor: prp.sourceSeq, highestContiguousSourceSeq: prp.sourceSeq, disposition: "committed" };
      },
      async replayEvents(request) {
        const events = journal.filter(event => event.runId === request.runId && event.sourceInstanceId === request.sourceInstanceId
          && event.sourceSeq > request.afterSourceSeq).slice(0, request.limit);
        return { events, highestContiguousSourceSeq: journal.at(-1)?.sourceSeq ?? 0 };
      },
      async completeRun() {},
    };
    const session = compactingSession();
    const backend: NativeSessionBackend = {
      async descriptor() { return { kind: "mock", name: "pi-start-cursor", version: "1", capabilities }; },
      async openSession() { throw new Error("fresh session must not be opened"); },
      async recoverSession() { return { recovered: true, session }; },
    };
    const persistedSession = { ...sessionSnapshot(), runStartCursor: "7",
      ...(disposition ? { dispositionRecoveryTurnId: "turn-disposition", dispositionRecoveryRunId: identity.runId } : {}) };
    const completed = await executeNativeSession({ input, backend, controlPlane: port, runnerInstanceId: "runner-start-cursor",
      controlPlaneInstanceId: "control-start-cursor", persistedSession: persistedSession as PersistedNativeSession,
      requireSessionCloseBeforeReturn: true, sessionCompaction: { requestId: "compact-start-cursor" } });
    expect(completed.result).toMatchObject({ summary: "Context compacted on request." });
    expect(checkpoints.length).toBeGreaterThan(0);
    expect(checkpoints.map(checkpoint => ({ runStartCursor: checkpoint.runStartCursor,
      dispositionRecoveryTurnId: checkpoint.dispositionRecoveryTurnId, dispositionRecoveryRunId: checkpoint.dispositionRecoveryRunId })))
      .toEqual(checkpoints.map(() => ({ runStartCursor: "7",
        dispositionRecoveryTurnId: disposition ? "turn-disposition" : undefined,
        dispositionRecoveryRunId: disposition ? identity.runId : undefined })));
  });
});
