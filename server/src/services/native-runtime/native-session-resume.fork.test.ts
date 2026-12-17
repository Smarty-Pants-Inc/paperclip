import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { canonicalNativeRuntimeContextDigest } from "../../vendor/paperclip-runner/index.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { nativeToolContractFingerprintForTarget, rebindNativeSessionCheckpoint } from "./native-session-resume.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";

// Fork-only cases moved out of native-session-resume.test.ts, which stays byte-equal to upstream
// paperclipai/paperclip. Setup and helpers are copied from that file.

const companyId = "10000000-0000-4000-8000-000000000001";
const issueId = "20000000-0000-4000-8000-000000000002";
const agentId = "30000000-0000-4000-8000-000000000003";
const previousRunId = "40000000-0000-4000-8000-000000000004";
const currentRunId = "50000000-0000-4000-8000-000000000005";
const normalizedSessionId = "60000000-0000-4000-8000-000000000006";

function execution(
  runId: string,
  cwd = "/workspace",
  workMode = "standard",
  workspace: {
    id?: string;
    repoUrl?: string | null;
    repoRef?: string | null;
    branchName?: string | null;
  } = {},
) {
  return buildNativeExecutionInput({
    companyId,
    runId,
    issue: {
      id: issueId,
      identifier: "DOT-2",
      title: "Test",
      description: null,
      workMode,
    },
    taskPrompt: "Only the current turn",
    agentId,
    workspace: {
      id: workspace.id ?? runId,
      cwd,
      repoUrl: workspace.repoUrl ?? null,
      repoRef: workspace.repoRef ?? null,
      branchName: workspace.branchName ?? null,
    },
    normalizedSessionId,
    provider: "codex",
    completionContract: {
      id: "70000000-0000-4000-8000-000000000007",
      sha256: `sha256:${"a".repeat(64)}`,
      schemaVersion: "paperclip.run-result.v1",
      contract: {
        revision: "1",
        objective: "Test session resumption",
        criteria: [{ id: "objective", requirement: "Answer the current turn" }],
      },
    },
    runtimeContext: nativeRuntimeContextFixture(),
  });
}

function previousRun(overrides: Record<string, unknown> = {}) {
  return {
    id: previousRunId,
    companyId,
    agentId,
    nativeSessionId: normalizedSessionId,
    runnerProfileJson: {
      // Read when the fixture is built, after the served-mode switch is set;
      // the exported constant was computed at import, before beforeAll.
      nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("local"),
      nativeExecutionInput: execution(previousRunId),
      sessionCheckpoint: {
        backendKind: "runner",
        driverKind: "codex_app_server",
        sessionId: "provider-thread-123",
        providerSessionId: "provider-thread-123",
        cursor: "42",
        identity: {
          runId: previousRunId,
          sessionId: normalizedSessionId,
          companyId,
          issueId,
          agentId,
        },
        semanticResult: {
          schema: "paperclip.run-result.v1",
          reportedWorkDisposition: "done",
          summary: "old",
        },
        terminal: {
          schema: "paperclip.prp.terminal.v1",
          turnTerminalState: "completed",
          runTerminalState: "succeeded",
          reportedWorkDisposition: "done",
        },
        activeTurnId: "old-turn",
        terminalTurns: [{ turnId: "old-turn", state: "completed" }],
        pendingRuntimeRequests: [{ requestId: "old-request" }],
        lineage: [{ threadId: "provider-thread-123" }],
      },
      ...overrides,
    },
  };
}

// Production serves the run_paperclip_script tool switched off; run this suite in that mode.
beforeAll(() => vi.stubEnv("PAPERCLIP_NATIVE_RUN_PAPERCLIP_SCRIPT", "false"));
afterAll(() => vi.unstubAllEnvs());

describe("rebindNativeSessionCheckpoint", () => {
  it.each([false, true])("continuous Pi MCP remains a capability-gated refresh (%s)", toolRefreshOnResume => {
    const prior = execution(previousRunId), current = execution(currentRunId);
    for (const value of [prior, current]) {
      value.provider = { kind: "pi_rpc", model: "fixture/model" };
      value.session.driverKind = "pi_rpc";
    }
    const source = previousRun({ nativeExecutionInput: prior });
    source.runnerProfileJson.sessionCheckpoint.driverKind = "pi_rpc";
    current.runtimeContext.mcp.digest = "d".repeat(64);
    current.runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(current.runtimeContext);
    const rebound = rebindNativeSessionCheckpoint({ previousRun: source, currentExecution: current, toolRefreshOnResume });
    expect(Boolean(rebound)).toBe(toolRefreshOnResume);
    if (rebound) expect(rebound.sessionId).toBe("provider-thread-123");
  });
});
