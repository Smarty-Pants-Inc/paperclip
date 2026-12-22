import { createHash } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { canonicalNativeRuntimeContextDigest, type NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { nativeToolContractFingerprintForTarget, nativeWorkspaceDiffers, rebindNativeSessionCheckpoint } from "./native-session-resume.js";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { noteFailedProviderStateSave, predecessorSaveStillOwed, providerStateSaveMayPassLater, remoteProviderStateUnreadable, warmRetirementSaveWait } from "./native-session-executor.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";

// Fork test. The keep rule (heartbeat/conversation-keep-rule.fork.ts) lets the native layer take a change of settings for the saved
// Pi session. Everything else that layer compares stays strict, and a run that may only go on in its own session stays that way.
const companyId = "10000000-0000-4000-8000-000000000001", issueId = "20000000-0000-4000-8000-000000000002";
const agentId = "30000000-0000-4000-8000-000000000003", previousRunId = "40000000-0000-4000-8000-000000000004";
const currentRunId = "50000000-0000-4000-8000-000000000005", sessionId = "60000000-0000-4000-8000-000000000006";
const sha = (text: string) => createHash("sha256").update(text).digest("hex");
type Settings = { instructions?: string; note?: string; skill?: string; cwd?: string; workMode?: string; kind?: "pi_rpc" | "codex"; mcp?: string; agentId?: string };

function execution(runId: string, settings: Settings): NativeExecutionInput {
  const runtimeContext = nativeRuntimeContextFixture();
  runtimeContext.instructions.bundle.digest = sha(settings.instructions ?? "one");
  if (settings.note) runtimeContext.connectionInstructions = { text: settings.note, digest: sha(settings.note) };
  if (settings.skill) runtimeContext.skills = [{ key: `company/c/${settings.skill}`, runtimeName: settings.skill, versionId: "v1",
    bundle: { ...runtimeContext.instructions.bundle, digest: sha(settings.skill) } }];
  if (settings.mcp) runtimeContext.mcp.digest = sha(settings.mcp);
  runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
  const value = buildNativeExecutionInput({
    companyId, runId, agentId: settings.agentId ?? agentId, taskPrompt: "Only the current turn",
    issue: { id: issueId, identifier: "T-2", title: "Test", description: null, workMode: settings.workMode ?? "standard" },
    workspace: { id: runId, cwd: settings.cwd ?? "/workspace", repoUrl: null, repoRef: null, branchName: null },
    normalizedSessionId: sessionId, provider: "codex", runtimeContext,
    completionContract: { id: "70000000-0000-4000-8000-000000000007", sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.run-result.v1",
      contract: { revision: "1", objective: "Test", criteria: [{ id: "objective", requirement: "Answer the current turn" }] } },
  });
  if (settings.kind !== "codex") {
    value.provider = { kind: "pi_rpc", model: "fixture/model" };
    value.session.driverKind = "pi_rpc";
  }
  return value;
}
function rebind(before: Settings, after: Settings, options: Record<string, unknown> = {}) {
  const previousRun = { id: previousRunId, companyId, agentId, nativeSessionId: sessionId, runnerProfileJson: {
    nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("local", before.kind ?? "pi_rpc"), nativeExecutionInput: execution(previousRunId, before),
    sessionCheckpoint: { backendKind: "runner", driverKind: before.kind === "codex" ? "codex_app_server" : "pi_rpc", sessionId: "provider-thread", providerSessionId: "provider-thread", cursor: "4",
      identity: { runId: previousRunId, sessionId, companyId, issueId, agentId }, semanticResult: null, terminal: null, activeTurnId: null, terminalTurns: [],
      pendingRuntimeRequests: [], lineage: [] } } };
  return rebindNativeSessionCheckpoint({ previousRun, currentExecution: execution(currentRunId, after), ...options } as never);
}
const kept = { allowPiSettingsChange: true, toolRefreshOnResume: true };
const everything: Settings = { instructions: "two", note: "Use the checklist.", skill: "billing", mcp: "other" };

describe("a saved Pi session under the keep rule", () => {
  beforeAll(() => vi.stubEnv("PAPERCLIP_NATIVE_RUN_PAPERCLIP_SCRIPT", "false"));
  afterAll(() => vi.unstubAllEnvs());

  it("goes on with other instructions, notes, skills and tools at once, only when the rule allows it", () => {
    expect(rebind({}, everything, kept)?.sessionId).toBe("provider-thread");
    expect(rebind(everything, {}, kept)?.sessionId).toBe("provider-thread");
    expect(rebind({}, everything, { toolRefreshOnResume: true })).toBeNull();
    expect(rebind({ kind: "codex" }, { ...everything, kind: "codex" }, kept)).toBeNull();
  });

  it.each([["folder", { cwd: "/elsewhere" }], ["work mode", { workMode: "ask" }], ["agent", { agentId: companyId }]] as const)(
    "is refused in another %s, whatever the rule says", (_name, other) => {
      expect(rebind({}, { ...everything, ...other }, kept)).toBeNull();
      expect(rebind({}, { ...everything, ...other }, { ...kept, requireSameSession: true })).toBeNull();
    });

  it("keeps a run that may only go on in its own session from ever getting a replacement", () => {
    expect(rebind({}, everything, { ...kept, requireSameSession: true })).toMatchObject({ sessionId: "provider-thread", providerRecoveryPolicy: "same_session_only" });
    expect(rebind({}, everything, kept)).toMatchObject({ providerRecoveryPolicy: "allow_replacement_after_resume_failure" });
    // Without the whole crash proof the rule changes nothing: refused.
    expect(rebind({}, everything, { ...kept, requireSameSession: true, keptPiCrash: { sourceRunId: previousRunId } })).toBeNull();
  });

  it("names another folder for the person who reads why, and decides nothing by it", () => {
    const saved = { id: previousRunId, runnerProfileJson: { nativeExecutionInput: execution(previousRunId, {}), sessionCheckpoint: { workingDirectory: "/box/task" } } };
    expect(nativeWorkspaceDiffers(saved, execution(currentRunId, everything), null)).toBe(false);
    expect(nativeWorkspaceDiffers(saved, execution(currentRunId, { cwd: "/elsewhere" }), null)).toBe(true);
    expect(nativeWorkspaceDiffers(saved, execution(currentRunId, {}), "/box/task")).toBe(false);
    expect(nativeWorkspaceDiffers(saved, execution(currentRunId, {}), "/box/other")).toBe(true);
    expect(nativeWorkspaceDiffers({ id: previousRunId, runnerProfileJson: {} }, execution(currentRunId, {}), null)).toBe(false);
  });
});

describe("a failed save of a settled conversation", () => {
  it("is repeated only when a transfer failed, whatever wraps the failure", () => {
    const mayPass = (error: Error) => { noteFailedProviderStateSave(error); return providerStateSaveMayPassLater(new AggregateError([new Error("receipt"), new Error("close", { cause: error })])); };
    for (const message of ["Download failed with status 522", "socket hang up", "runner_remote_checkpoint_failed", "runner_remote_checkpoint_snapshot_failed: tar",
      "native_harness_storage_upload_stalled"]) expect(mayPass(new Error(message)), message).toBe(true);
    for (const message of ["runner_harness_state_mismatch: checkpoint_identity_incomplete", "runner_remote_checkpoint_unsafe_entry", "runner_remote_checkpoint_incomplete",
      "native_harness_storage_owner_missing"]) expect(mayPass(new Error(message)), message).toBe(false);
    expect(providerStateSaveMayPassLater(new Error("Download failed with status 522"))).toBe(false); // not the save's own failure
  });

  it("is still owed for 90 seconds at most inside a start, the attempts included, after 5, 15 and 30 seconds or what the refusal asks for", () => {
    const failed = (retryAfterMs?: number) => { const error = Object.assign(new Error("Download failed with status 522"), { retryAfterMs }); noteFailedProviderStateSave(error); return error; };
    const at = (repeats: number, elapsed: number, asked?: number, random = 0) => predecessorSaveStillOwed(failed(asked), { repeats, since: 1_000, now: 1_000 + elapsed, random: () => random })?.waitMs ?? null;
    expect(warmRetirementSaveWait).toEqual({ delaysMs: [5_000, 15_000, 30_000], askedLimitMs: 30_000, limitMs: 90_000, sayAfterMs: 5_000 });
    expect([at(0, 0), at(1, 5_000), at(2, 20_000), at(3, 50_000)]).toEqual([5_000, 15_000, 30_000, null]);
    // With the whole spread the three still fit; the time the attempts themselves take counts too.
    expect([at(0, 0, undefined, 1), at(1, 6_000, undefined, 1), at(2, 24_000, undefined, 1)]).toEqual([6_000, 18_000, 36_000]);
    // A transfer that needs 20 seconds to fail: three attempts, and no fourth.
    expect([at(0, 20_000), at(1, 45_000), at(2, 80_000)]).toEqual([5_000, 15_000, null]);
    // What the refusal asks for, up to 30 seconds. Never sooner; a longer wait is not one for a start.
    expect([at(0, 0, 20_000), at(0, 0, 30_000), at(0, 0, 30_001)]).toEqual([20_000, 30_000, null]);
    expect(predecessorSaveStillOwed(new Error("runner_harness_state_mismatch: checkpoint_identity_incomplete"), { repeats: 0, since: 0, now: 0 })).toBeNull();
  });

  it("the first file of a save refused under the harness's own name: the failure behind the name decides", () => {
    const mayPass = (behind: Error) => { const error = remoteProviderStateUnreadable(behind); noteFailedProviderStateSave(error);
      return providerStateSaveMayPassLater(new Error("close failed", { cause: error })); };
    const plugin = (message: string, diagnostic?: Record<string, unknown>) => new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message,
      ...(diagnostic ? { data: { schema: "paperclip/environment-sync-error/v1", diagnostic: { errorCode: "unknown", ...diagnostic } } } : {}) });
    expect(remoteProviderStateUnreadable(new Error()).message).toBe("runner_harness_state_mismatch: provider_state_unreadable");
    expect(mayPass(plugin("Boat signed download failed: the transfer was refused"))).toBe(true);
    expect(mayPass(plugin("Copy failed", { httpStatus: 522 }))).toBe(true);
    expect(mayPass(plugin("Copy failed", { transferStep: "file_download", transferFailureKind: "download_failed" }))).toBe(true);
    expect(mayPass(new Error("runner_remote_provider_state_unavailable: sync_out_timeout"))).toBe(true);
    // The file came and is no good, or is not there: no repeat changes that.
    expect(mayPass(new SyntaxError("runner_remote_provider_state_unavailable: invalid_json"))).toBe(false);
    expect(mayPass(new Error("runner_remote_provider_state_unavailable: file_exceeds_16_mib"))).toBe(false);
    expect(mayPass(plugin("Copy failed", { transferFailureKind: "download_missing" }))).toBe(false);
    expect(mayPass(plugin("Copy failed", { transferFailureKind: "unsafe_archive" }))).toBe(false);
  });

  it("hears what a refused transfer asks for, however deep the sandbox plug-in's error lies", () => {
    const refused = (retryAfterMs: number) => {
      const call = Object.assign(new Error("Provider refused the download"), { code: -32000, data: { schema: "paperclip/environment-sync-error/v1",
        diagnostic: { errorCode: "unknown", httpStatus: 429, retryAfterMs } } });
      const save = new Error("Copying the session's files failed", { cause: call });
      noteFailedProviderStateSave(save);
      return new AggregateError([new Error("close failed", { cause: save }), new Error("receipt")]);
    };
    const wait = (asked: number) => predecessorSaveStillOwed(refused(asked), { repeats: 0, since: 0, now: 0, random: () => 0 });
    expect(wait(20_000)).toEqual({ waitMs: 20_000 });
    expect(wait(60_000)).toBeNull(); // asking again after 5 seconds could shut the server out for longer
  });
});
