import { createHash } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { canonicalNativeRuntimeContextDigest, type NativeRuntimeContextSnapshot } from "../../vendor/paperclip-runner/index.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { buildNativeExecutionWithCheckpoint, nativeToolContractFingerprintForTarget } from "./native-session-resume.js";
import { matchesRemoteWarmExecution, piPackPredecessorMatches } from "./native-session-executor.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";

// Fork-only (pi_rpc): a kept Pi conversation across a release that changes only the runtime-context prompt (its template revision).
// Every other difference still needs its own replay authority.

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
type Authority = { toolRefreshOnResume?: boolean; allowPiSkillVersionChange?: boolean; allowPiInstructionChange?: boolean };
function select(prior: ReturnType<typeof execution>, current: ReturnType<typeof execution>, authority: Authority = {}) {
  return buildNativeExecutionWithCheckpoint({ previousRun: keptRun(prior), normalizedSessionId, buildExecution: () => current, ...authority });
}

beforeAll(() => vi.stubEnv("PAPERCLIP_NATIVE_RUN_PAPERCLIP_SCRIPT", "false"));
afterAll(() => vi.unstubAllEnvs());

describe("a kept Pi session across a runtime-context prompt change", () => {
  const current = nativeRuntimeContextFixture();
  const { aggregateDigest: _digest, ...currentParts } = current;
  const before = sealed({ ...currentParts, prompt: previousReleasePrompt(current.prompt) });

  it("keeps the same session: the saved checkpoint is selected, in either direction (the run's record is runtime selection's, see its fork test)", () => {
    // The same release keeps it (the baseline this case changes only the prompt of).
    expect(select(execution(previousRunId, current), execution(currentRunId, current)).checkpoint?.sessionId).toBe(thread);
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

  it("still refuses a change of a connection's instructions text, alone or with the prompt change (the exception is the runtime prompt only)", () => {
    const prior = sealed({ ...currentParts, connectionInstructions: connection("Memory: recall with the memory tool before you answer.") });
    const next = sealed({ ...currentParts, connectionInstructions: connection("Memory: recall with the memory tool, then cite what you recalled.") });
    expect(select(execution(previousRunId, prior), execution(currentRunId, next)).checkpoint).toBeNull();
    const priorBoth = sealed({ ...currentParts, prompt: previousReleasePrompt(current.prompt), connectionInstructions: connection("Memory: recall first.") });
    expect(select(execution(previousRunId, priorBoth), execution(currentRunId, next)).checkpoint).toBeNull();
  });

  // A release prompt can arrive with other changes that the new launch independently replays.
  const skill = (versionId: string, digest: string) => [{ key: "fixture/skill", runtimeName: "skill", versionId,
    bundle: { ...currentParts.instructions.bundle, digest: digest.repeat(64) } }];
  const composed: Array<[string, Authority, (parts: Omit<Context, "aggregateDigest">) => Omit<Context, "aggregateDigest">,
    ((parts: Omit<Context, "aggregateDigest">) => Omit<Context, "aggregateDigest">)?]> = [
    ["the tool set, with tool refresh on resume", { toolRefreshOnResume: true }, parts => ({ ...parts, mcp: { ...parts.mcp, digest: "d".repeat(64) } })],
    ["a skill version, with the skill replay authority", { allowPiSkillVersionChange: true }, parts => ({ ...parts, skills: skill("version-2", "c") }),
      parts => ({ ...parts, skills: skill("version-1", "b") })],
    ["the instructions bundle, with the instructions authority", { allowPiInstructionChange: true },
      parts => ({ ...parts, instructions: { ...parts.instructions, bundle: { ...parts.instructions.bundle, digest: "e".repeat(64) } } })],
  ];
  it.each(composed)("keeps a prompt change only with separate authority for %s", (_label, authority, change, base = parts => parts) => {
    const saved = base(currentParts);
    // That rule's own change alone: accepted, as before.
    expect(select(execution(previousRunId, sealed(saved)), execution(currentRunId, sealed(change(saved))), authority).checkpoint?.sessionId).toBe(thread);
    const prior = execution(previousRunId, sealed({ ...saved, prompt: previousReleasePrompt(current.prompt) }));
    const next = execution(currentRunId, sealed(change(saved)));
    expect(select(prior, next).checkpoint).toBeNull();
    expect(select(prior, next, authority).checkpoint?.sessionId).toBe(thread);
  });

  it("replays the release, instructions, version and tools together only on their exact session", () => {
    const prior = execution(previousRunId, sealed({ ...currentParts, prompt: previousReleasePrompt(current.prompt), skills: skill("version-1", "b") }));
    const parts = { ...currentParts, skills: skill("version-2", "c"), mcp: { ...current.mcp, digest: "d".repeat(64) },
      instructions: { ...current.instructions, bundle: { ...current.instructions.bundle, digest: "e".repeat(64) } } };
    const next = execution(currentRunId, sealed(parts));
    const allow = { allowPiSkillVersionChange: true, allowPiInstructionChange: true, toolRefreshOnResume: true };
    for (const key of Object.keys(allow)) expect(select(prior, next, { ...allow, [key]: false }).checkpoint).toBeNull();
    const warm = { ...allow, codeModeEnabled: false };
    expect(matchesRemoteWarmExecution(prior, next, { ...warm, allowPiInstructionChange: false })).toBe(false);
    expect(matchesRemoteWarmExecution(prior, next, { ...warm, allowPiSkillVersionChange: false })).toBe(false);
    expect(matchesRemoteWarmExecution(prior, next, { ...warm, toolRefreshOnResume: false })).toBe(false);
    for (const changed of [
      { ...parts, skills: skill("version-1", "c") },
      { ...parts, skills: [] },
      { ...parts, skills: [{ ...parts.skills[0]!, runtimeName: "different" }] },
      { ...parts, connectionInstructions: connection("Different standing instructions") },
    ]) {
      const refused = execution(currentRunId, sealed(changed));
      expect(select(prior, refused, allow).checkpoint).toBeNull();
      expect(matchesRemoteWarmExecution(prior, refused, warm)).toBe(false);
    }
    const other = execution(currentRunId, sealed(parts));
    other.provider = { kind: "pi_rpc", model: "fixture/other-model" };
    const pack = (from: typeof prior, authorized: boolean) => piPackPredecessorMatches(
      from, other, previousRunId, true, undefined, false, true, { allowPiSkillVersionChange: authorized });
    expect(pack(prior, false)).toBe(false);
    const sameReleaseEdit = execution(previousRunId, sealed({ ...prior.runtimeContext,
      prompt: { ...prior.runtimeContext.prompt, revision: current.prompt.revision } }));
    expect(pack(sameReleaseEdit, true)).toBe(false);
    // The same prompt with unchanged text already permits a version update.
    expect(pack(execution(previousRunId, sealed({ ...prior.runtimeContext, prompt: current.prompt })), false)).toBe(true);
    expect.soft(pack(prior, true)).toBe(true);
    expect(select(prior, other, allow).checkpoint?.sessionId).toBe(thread);
    expect(matchesRemoteWarmExecution(prior, other, warm)).toBe(true);
    const sameRun = execution(previousRunId, sealed(parts));
    expect(select(prior, sameRun, allow).checkpoint).toBeNull();
    expect(matchesRemoteWarmExecution(prior, sameRun, warm)).toBe(false);
    const selected = select(prior, next, allow);
    expect(selected.checkpoint?.sessionId).toBe(thread);
    expect(selected.normalizedSessionId).toBe(normalizedSessionId);
    expect(selected.execution).toMatchObject({ runtimeContext: sealed(parts) });
    expect(matchesRemoteWarmExecution(prior, next, warm)).toBe(true);
  });

  it("keeps a prompt change together with a qualified Pi model change only on the same saved conversation", () => {
    const withModel = (value: ReturnType<typeof execution>, model: string) => { value.provider = { kind: "pi_rpc", model }; return value; };
    expect(select(execution(previousRunId, current), withModel(execution(currentRunId, current), "fixture/other-model")).checkpoint?.sessionId).toBe(thread);
    const prior = execution(previousRunId, before);
    const next = withModel(execution(currentRunId, current), "fixture/other-model");
    expect(select(prior, next).checkpoint?.sessionId).toBe(thread);
    expect(buildNativeExecutionWithCheckpoint({ previousRun: keptRun(prior), normalizedSessionId, buildExecution: () => next,
      vetoPiPromptComposition: true }).checkpoint).toBeNull();
    for (const rejected of [
      { ...next, provider: { ...next.provider, model: "no-provider" } },
      { ...next, provider: { ...next.provider, piRpcThinkingLevel: "invalid" } },
      { ...next, provider: { ...next.provider, conversationMode: true } },
      { ...next, binding: { ...next.binding, runId: previousRunId } },
      { ...next, binding: { ...next.binding, companyId: agentId } },
      { ...next, binding: { ...next.binding, issueId: agentId } },
      { ...next, binding: { ...next.binding, agentId: issueId } },
      { ...next, session: { ...next.session, normalizedSessionId: issueId } },
      { ...next, runtimeContext: sealed({ ...currentParts, connectionInstructions: connection("Different guidance.") }) },
      { ...next, runtimeContext: sealed({ ...currentParts, prompt: { ...current.prompt, revision: before.prompt.revision } }) },
    ]) {
      const refused = rejected as typeof next;
      expect(select(prior, refused).checkpoint).toBeNull();
      expect(matchesRemoteWarmExecution(prior, refused, { codeModeEnabled: false })).toBe(false);
    }
  });

  it("still refuses a connection whose change adds tools (its tool set changes with its text), and a connection removed", () => {
    const prior = sealed({ ...currentParts, connectionInstructions: connection("Memory: recall first.") });
    const withTools = sealed({ ...currentParts, mcp: { ...currentParts.mcp, assignmentSetId: "memory-tools" }, connectionInstructions: connection("Memory: recall with the new tools.") });
    expect(select(execution(previousRunId, prior), execution(currentRunId, withTools)).checkpoint).toBeNull();
    expect(select(execution(previousRunId, prior), execution(currentRunId, current)).checkpoint).toBeNull();
  });

  it("still refuses a provider change (another provider kind) across the prompt change, in either direction", () => {
    expect(select(execution(previousRunId, before), execution(currentRunId, current, "codex")).checkpoint).toBeNull();
    expect(select(execution(previousRunId, before, "codex"), execution(currentRunId, current)).checkpoint).toBeNull();
  });

  it("still refuses a Pi provider setting change across the prompt change (conversation mode)", () => {
    const next = execution(currentRunId, current);
    next.provider = { kind: "pi_rpc", model: "fixture/model", conversationMode: true };
    expect(select(execution(previousRunId, before), next).checkpoint).toBeNull();
  });

  it("keeps the same session across a revision-only bump of the prompt (the same text)", () => {
    const bumped = sealed({ ...currentParts, prompt: { ...current.prompt, revision: "paperclip-execution.v8" } });
    expect(select(execution(previousRunId, bumped), execution(currentRunId, current)).checkpoint?.sessionId).toBe(thread);
  });

  it("is Pi's only: a Codex thread holds the prompt it started with, so its checkpoint is still refused", () => {
    expect(select(execution(previousRunId, before, "codex"), execution(currentRunId, current, "codex")).checkpoint).toBeNull();
  });
});

// A resumed sandbox whose kept owner is a settled warm Runner (an owed close): the warm recovery matches the owner's execution against this run's before
// it relaunches cold. The same strict exception applies there; a live process is still never reused across it (its configuration digest differs).
describe("the warm recovery's predecessor match across a runtime-context prompt change", () => {
  const current = nativeRuntimeContextFixture();
  const { aggregateDigest: _digest, ...currentParts } = current;
  const before = sealed({ ...currentParts, prompt: previousReleasePrompt(current.prompt) });
  const warm = (value: ReturnType<typeof execution>) => {
    value.session.lifecyclePolicy = { mode: "warm", idleTimeoutMs: 300_000 };
    return value as Parameters<typeof matchesRemoteWarmExecution>[0];
  };

  it("matches the kept owner's execution when only the prompt changed, in either direction", () => {
    expect(matchesRemoteWarmExecution(warm(execution(previousRunId, current)), warm(execution(currentRunId, current)))).toBe(true);
    expect(matchesRemoteWarmExecution(warm(execution(previousRunId, before)), warm(execution(currentRunId, current)))).toBe(true);
    expect(matchesRemoteWarmExecution(warm(execution(previousRunId, current)), warm(execution(currentRunId, before)))).toBe(true);
  });

  it("requires tool refresh on resume for prompt plus tools, and refuses a non-Pi owner", () => {
    const tools = sealed({ ...currentParts, mcp: { ...currentParts.mcp, digest: "d".repeat(64) } });
    expect(matchesRemoteWarmExecution(warm(execution(previousRunId, current)), warm(execution(currentRunId, tools)), true)).toBe(true);
    expect(matchesRemoteWarmExecution(warm(execution(previousRunId, before)), warm(execution(currentRunId, tools)), false)).toBe(false);
    expect(matchesRemoteWarmExecution(warm(execution(previousRunId, before)), warm(execution(currentRunId, tools)), true)).toBe(true);
    expect(matchesRemoteWarmExecution(warm(execution(previousRunId, before, "codex")), warm(execution(currentRunId, current, "codex")))).toBe(false);
  });
});
