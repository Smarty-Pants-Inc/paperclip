import { describe, expect, it } from "vitest";
import { parseNativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import {
  buildNativeExecutionWithCheckpoint,
  nativeToolContractFingerprintForTarget,
  rebindNativeSessionCheckpoint,
  type StoredNativeExecutionInputRefusal,
} from "./native-session-resume.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";

const companyId = "10000000-0000-4000-8000-000000000001";
const issueId = "20000000-0000-4000-8000-000000000002";
const agentId = "30000000-0000-4000-8000-000000000003";
const previousRunId = "40000000-0000-4000-8000-000000000004";
const currentRunId = "50000000-0000-4000-8000-000000000005";
const normalizedSessionId = "60000000-0000-4000-8000-000000000006";

function execution(runId: string, sessionId = normalizedSessionId) {
  return buildNativeExecutionInput({
    companyId,
    runId,
    agentId,
    issue: { id: issueId, identifier: "CHAT-1", title: "Continue our chat", description: null, workMode: "standard" },
    taskPrompt: "Continue the current turn",
    workspace: { id: runId, cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
    normalizedSessionId: sessionId,
    provider: "pi_rpc",
    model: "provider/model",
    completionContract: {
      id: "70000000-0000-4000-8000-000000000007",
      sha256: `sha256:${"a".repeat(64)}`,
      schemaVersion: "paperclip.run-result.v1",
      contract: {
        revision: "1",
        objective: "Continue our chat",
        criteria: [{ id: "objective", requirement: "Answer the current turn" }],
      },
    },
    runtimeContext: nativeRuntimeContextFixture(),
  });
}

function previousRun(providerFields: Record<string, unknown>) {
  const prior = execution(previousRunId);
  return {
    id: previousRunId,
    companyId,
    agentId,
    nativeSessionId: normalizedSessionId,
    runnerProfileJson: {
      nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("local", "pi_rpc"),
      nativeExecutionInput: { ...prior, provider: { ...prior.provider, ...providerFields } },
      sessionCheckpoint: {
        backendKind: "runner",
        driverKind: "pi_rpc",
        sessionId: "pi-session-123",
        providerSessionId: "pi-session-123",
        identity: { runId: previousRunId, sessionId: normalizedSessionId, companyId, issueId, agentId },
        cursor: "42",
        semanticResult: { schema: "paperclip.run-result.v1", reportedWorkDisposition: "done", summary: "old" },
        terminal: { schema: "paperclip.prp.terminal.v1", turnTerminalState: "completed", runTerminalState: "succeeded", reportedWorkDisposition: "done" },
        activeTurnId: "old-turn",
        terminalTurns: [{ turnId: "old-turn", state: "completed" }],
        pendingRuntimeRequests: [],
        lineage: [],
      },
    },
  };
}

describe("stored previous Pi execution input — never-OK guards", () => {
  // Never-OK: a retired launch-only field must not discard a saved conversation.
  it("rebinds a stored pre-11-22 Pi input with profile to the same session", () => {
    const source = previousRun({ profile: { agent: "pi", agentProfileVersion: 12 } });
    const before = structuredClone(source);
    const result = buildNativeExecutionWithCheckpoint({
      previousRun: source,
      normalizedSessionId,
      buildExecution: ({ normalizedSessionId: id }) => execution(currentRunId, id),
    });
    expect(result.normalizedSessionId).toBe(normalizedSessionId);
    expect(result.checkpoint).toMatchObject({
      sessionId: "pi-session-123",
      providerSessionId: "pi-session-123",
      identity: { runId: currentRunId, sessionId: normalizedSessionId },
    });
    expect(source).toEqual(before);
  });

  // Never-OK: migration cannot authorize an unknown provider contract.
  it("still refuses a stored Pi input with an unlisted field alongside profile", () => {
    const source = previousRun({ profile: {}, unlistedLegacyField: true });
    const before = structuredClone(source);
    const reasons: StoredNativeExecutionInputRefusal[] = [];
    expect(rebindNativeSessionCheckpoint({
      previousRun: source,
      currentExecution: execution(currentRunId),
      onStoredInputRefused: (reason) => reasons.push(reason),
    })).toBeNull();
    expect(reasons).toEqual([{ code: "stored_native_execution_input_invalid", previousRunId }]);
    reasons.length = 0;
    const result = buildNativeExecutionWithCheckpoint({
      previousRun: source,
      normalizedSessionId,
      onStoredInputRefused: (reason) => reasons.push(reason),
      buildExecution: ({ normalizedSessionId: id }) => execution(currentRunId, id),
    });
    expect(result.checkpoint).toBeNull();
    expect(result.normalizedSessionId).not.toBe(normalizedSessionId);
    expect(reasons).toEqual([{ code: "stored_native_execution_input_invalid", previousRunId }]);
    expect(source).toEqual(before);
  });

  // Never-OK: a stored-input migration must never relax new-launch admission.
  it("still refuses profile on a new Pi launch input", () => {
    const current = execution(currentRunId);
    expect(() => parseNativeExecutionInput({
      ...current,
      provider: { ...current.provider, profile: {} },
    })).toThrow("input.provider contains unknown field profile");
  });
});
