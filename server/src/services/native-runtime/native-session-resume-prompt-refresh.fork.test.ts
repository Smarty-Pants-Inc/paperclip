import { createHash } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { canonicalNativeRuntimeContextDigest, type NativeRuntimeContextSnapshot } from "../../vendor/paperclip-runner/index.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { buildNativeExecutionWithCheckpoint, nativeToolContractFingerprintForTarget } from "./native-session-resume.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import { logger } from "../../middleware/logger.js";

// Fork-only (pi_rpc): a kept Pi conversation across a release that changes only the runtime-context prompt (its template revision).
// The checkpoint's acceptance compares the runtime context part by part: the prompt alone may differ; every other part still refuses.

const companyId = "10000000-0000-4000-8000-000000000001";
const issueId = "20000000-0000-4000-8000-000000000002";
const agentId = "30000000-0000-4000-8000-000000000003";
const previousRunId = "40000000-0000-4000-8000-000000000004";
const currentRunId = "50000000-0000-4000-8000-000000000005";
const normalizedSessionId = "60000000-0000-4000-8000-000000000006";
const thread = "019a1b2c-3d4e-7f50-8a9b-0c1d2e3f4a5b";

type Context = NativeRuntimeContextSnapshot;
const connection = (text: string) => ({ text, digest: createHash("sha256").update(text).digest("hex") });
const sealed = (context: Omit<Context, "aggregateDigest">): Context => ({ ...context, aggregateDigest: canonicalNativeRuntimeContextDigest(context) });
/** The prompt the previous release shipped: another revision and text (its own digest), as a kept session's saved input holds it. */
const previousReleasePrompt = (current: Context["prompt"]): Context["prompt"] => {
  const text = `${current.text}\nAn instruction the previous release had and this one does not.`;
  return { revision: "paperclip-execution.v8", text, digest: createHash("sha256").update(text).digest("hex") };
};

function execution(runId: string, runtimeContext: Context, provider: "pi_rpc" | "codex" = "pi_rpc") {
  const value = buildNativeExecutionInput({
    companyId, runId, agentId, normalizedSessionId, provider: "codex",
    issue: { id: issueId, identifier: "DOT-2", title: "Test", description: null, workMode: "standard" },
    taskPrompt: "Only the current turn",
    workspace: { id: runId, cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
    completionContract: { id: "70000000-0000-4000-8000-000000000007", sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.run-result.v1",
      contract: { revision: "1", objective: "Test session resumption", criteria: [{ id: "objective", requirement: "Answer the current turn" }] } },
    runtimeContext,
  });
  if (provider === "pi_rpc") {
    value.provider = { kind: "pi_rpc", model: "fixture/model" };
    value.session.driverKind = "pi_rpc";
  }
  return value;
}

function keptRun(prior: ReturnType<typeof execution>) {
  return { id: previousRunId, companyId, agentId, nativeSessionId: normalizedSessionId,
    runnerProfileJson: {
      nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("local"),
      nativeExecutionInput: prior,
      sessionCheckpoint: { backendKind: "runner", driverKind: prior.session.driverKind, sessionId: thread, providerSessionId: thread, cursor: "42",
        identity: { runId: previousRunId, sessionId: normalizedSessionId, companyId, issueId, agentId },
        semanticResult: { schema: "paperclip.run-result.v1", reportedWorkDisposition: "done", summary: "old" },
        terminal: { schema: "paperclip.prp.terminal.v1", turnTerminalState: "completed", runTerminalState: "succeeded", reportedWorkDisposition: "done" },
        activeTurnId: null, terminalTurns: [{ turnId: "old-turn", state: "completed" }], pendingRuntimeRequests: [], lineage: [{ threadId: thread }] } } };
}

/** The selection runtime-selection makes for the next run of a kept session: the saved run, the current release's input. */
function select(prior: ReturnType<typeof execution>, current: ReturnType<typeof execution>) {
  return buildNativeExecutionWithCheckpoint({ previousRun: keptRun(prior), normalizedSessionId, buildExecution: () => current });
}

beforeAll(() => vi.stubEnv("PAPERCLIP_NATIVE_RUN_PAPERCLIP_SCRIPT", "false"));
afterAll(() => vi.unstubAllEnvs());

describe("a kept Pi session across a runtime-context prompt change", () => {
  const current = nativeRuntimeContextFixture();
  const { aggregateDigest: _digest, ...currentParts } = current;
  const before = sealed({ ...currentParts, prompt: previousReleasePrompt(current.prompt) });

  it("keeps the same session: the saved checkpoint is selected, and the run is told the context was refreshed", () => {
    // The same release keeps it (the baseline this case changes only the prompt of).
    expect(select(execution(previousRunId, current), execution(currentRunId, current)).checkpoint?.sessionId).toBe(thread);
    const info = vi.spyOn(logger, "info");
    try {
      const selected = select(execution(previousRunId, before), execution(currentRunId, current));
      expect(selected.normalizedSessionId).toBe(normalizedSessionId);
      expect(selected.checkpoint).not.toBeNull();
      expect(selected.checkpoint!.sessionId).toBe(thread);
      expect(selected.checkpoint!.identity).toMatchObject({ runId: currentRunId, sessionId: normalizedSessionId });
      // The new run carries the CURRENT prompt; nothing of the saved one is re-stamped onto it.
      expect((selected.execution as { runtimeContext?: unknown }).runtimeContext).toEqual(current);
      // And the other direction (a downgrade to the previous release) keeps it too.
      const back = select(execution(previousRunId, current), execution(currentRunId, before));
      expect(back.checkpoint?.sessionId).toBe(thread);
      // Recorded for the run: which run, which session, and the two prompt revisions (no text).
      const refreshed = info.mock.calls.map(call => call[0] as Record<string, unknown>).filter(fields => fields?.event === "native_checkpoint_runtime_context_refreshed");
      expect(refreshed).toEqual([
        { event: "native_checkpoint_runtime_context_refreshed", runId: currentRunId, priorRunId: previousRunId, normalizedSessionId,
          parts: ["prompt"], fromPromptRevision: "paperclip-execution.v8", toPromptRevision: current.prompt.revision },
        { event: "native_checkpoint_runtime_context_refreshed", runId: currentRunId, priorRunId: previousRunId, normalizedSessionId,
          parts: ["prompt"], fromPromptRevision: current.prompt.revision, toPromptRevision: "paperclip-execution.v8" },
      ]);
    } finally { info.mockRestore(); }
  });

  // Every other part of the runtime context still refuses, alone and together with the prompt change.
  const changes: Array<[string, (parts: Omit<Context, "aggregateDigest">) => Omit<Context, "aggregateDigest">]> = [
    ["the tool set (MCP assignment)", parts => ({ ...parts, mcp: { ...parts.mcp, digest: "d".repeat(64) } })],
    ["the instructions bundle", parts => ({ ...parts, instructions: { ...parts.instructions, bundle: { ...parts.instructions.bundle, digest: "e".repeat(64) } } })],
    ["a skill", parts => ({ ...parts, skills: [{ key: "fixture/skill", runtimeName: "skill", versionId: null,
      bundle: { ...parts.instructions.bundle, digest: "f".repeat(64) } }] })],
    ["a connection added (a connection block the saved session never had)", parts => ({ ...parts, connectionInstructions: connection("Use the shared drive.") })],
  ];
  it.each(changes)("still refuses a change of %s, with or without the prompt change", (_label, change) => {
    for (const prompt of [current.prompt, previousReleasePrompt(current.prompt)]) {
      const selected = select(execution(previousRunId, sealed({ ...currentParts, prompt })), execution(currentRunId, sealed(change(currentParts))));
      expect(selected.checkpoint).toBeNull();
      expect(selected.normalizedSessionId).not.toBe(normalizedSessionId);
    }
  });

  it("keeps the same session when only a connection's instructions text changed, and records it", () => {
    const info = vi.spyOn(logger, "info");
    try {
      const prior = sealed({ ...currentParts, connectionInstructions: connection("Memory: recall with the memory tool before you answer.") });
      const next = sealed({ ...currentParts, connectionInstructions: connection("Memory: recall with the memory tool, then cite what you recalled.") });
      expect(select(execution(previousRunId, prior), execution(currentRunId, next)).checkpoint?.sessionId).toBe(thread);
      // Together with the prompt change (a release that changes both).
      const priorBoth = sealed({ ...currentParts, prompt: previousReleasePrompt(current.prompt), connectionInstructions: connection("Memory: recall first.") });
      expect(select(execution(previousRunId, priorBoth), execution(currentRunId, next)).checkpoint?.sessionId).toBe(thread);
      expect(info.mock.calls.map(call => (call[0] as { parts?: unknown }).parts).filter(Boolean)).toEqual([["connectionInstructions"], ["prompt", "connectionInstructions"]]);
    } finally { info.mockRestore(); }
  });

  it("still refuses a connection whose change adds tools (its tool set changes with its text), and a connection removed", () => {
    const prior = sealed({ ...currentParts, connectionInstructions: connection("Memory: recall first.") });
    const withTools = sealed({ ...currentParts, mcp: { ...currentParts.mcp, assignmentSetId: "memory-tools" }, connectionInstructions: connection("Memory: recall with the new tools.") });
    expect(select(execution(previousRunId, prior), execution(currentRunId, withTools)).checkpoint).toBeNull();
    expect(select(execution(previousRunId, prior), execution(currentRunId, current)).checkpoint).toBeNull();
  });

  it("still refuses a provider change (another provider kind) across the prompt change", () => {
    const prior = execution(previousRunId, before);
    const next = execution(currentRunId, current);
    next.provider = { kind: "pi_rpc", model: "fixture/model", conversationMode: true };
    expect(select(prior, next).checkpoint).toBeNull();
  });

  it("is Pi's only: a Codex thread holds the prompt it started with, so its checkpoint is still refused", () => {
    expect(select(execution(previousRunId, before, "codex"), execution(currentRunId, current, "codex")).checkpoint).toBeNull();
  });
});
