import { afterEach, describe, expect, it, vi } from "vitest";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import {
  nativeToolContractFingerprintForTarget,
  rebindNativeSessionCheckpoint,
} from "./native-session-resume.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import type { NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";

// The script tool ships behind one switch. Off (the default), the served tool
// contract is the earlier one, so a kept provider session moves between builds
// in both directions.
const SWITCH = "PAPERCLIP_NATIVE_RUN_PAPERCLIP_SCRIPT";

const companyId = "10000000-0000-4000-8000-000000000001";
const issueId = "20000000-0000-4000-8000-000000000002";
const agentId = "30000000-0000-4000-8000-000000000003";
const previousRunId = "40000000-0000-4000-8000-000000000004";
const currentRunId = "50000000-0000-4000-8000-000000000005";
const normalizedSessionId = "60000000-0000-4000-8000-000000000006";

// Served contract before the script tool existed
// (paperclip.native-tool-contract.v20), computed from that build's function.
const EARLIER_LOCAL = "sha256:1ab8753aa806daf932b5058ee79046f024966566c5253f97bc9e31f11abae160";
const EARLIER_REMOTE = "sha256:7ce92c779906bf108f198bfdaddb2a9f3f6be9a5c536c023cbb9eb5c5de826df";
const EARLIER_LOCAL_OPENCODE = "sha256:e27c2b571ef605b4ad3882e5f6c5228501866bd39d11c186fcb953cc2323315f";
const EARLIER_REMOTE_OPENCODE = "sha256:e0c016a40aae3eb8f6c5cca1c9d25afb4060f724f7333f0cfc967ec34b1968cf";

const PROVIDER_KINDS = [
  undefined, "codex", "pi_rpc", "acpx", "claude_managed", "aws_agentcore", "cursor_cloud", "openai_dot", "muse",
] as const;

function switchOff() {
  vi.stubEnv(SWITCH, undefined as unknown as string);
  delete process.env[SWITCH];
}

afterEach(() => {
  vi.unstubAllEnvs();
});

function execution(runId: string, provider: "codex" | "pi_rpc" = "codex"): NativeExecutionInput {
  return buildNativeExecutionInput({
    companyId,
    runId,
    issue: { id: issueId, identifier: "DOT-2", title: "Test", description: null, workMode: "standard" },
    taskPrompt: "Only the current turn",
    agentId,
    workspace: { id: runId, cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
    normalizedSessionId,
    provider,
    ...(provider === "pi_rpc" ? { model: "anthropic/claude-sonnet-4-5" } : {}),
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
  } as Parameters<typeof buildNativeExecutionInput>[0]);
}

function previousRun(fingerprint: string, previousExecution: NativeExecutionInput) {
  return {
    id: previousRunId,
    companyId,
    agentId,
    nativeSessionId: normalizedSessionId,
    runnerProfileJson: {
      nativeToolContractFingerprint: fingerprint,
      nativeExecutionInput: previousExecution,
      sessionCheckpoint: {
        backendKind: "runner",
        driverKind: previousExecution.session.driverKind,
        sessionId: "provider-thread-123",
        providerSessionId: "provider-thread-123",
        cursor: "42",
        identity: { runId: previousRunId, sessionId: normalizedSessionId, companyId, issueId, agentId },
        semanticResult: { schema: "paperclip.run-result.v1", reportedWorkDisposition: "done", summary: "old" },
        terminal: {
          schema: "paperclip.prp.terminal.v1",
          turnTerminalState: "completed",
          runTerminalState: "succeeded",
          reportedWorkDisposition: "done",
        },
        activeTurnId: "old-turn",
        terminalTurns: [{ turnId: "old-turn", state: "completed" }],
        pendingRuntimeRequests: [],
        lineage: [{ threadId: "provider-thread-123" }],
      },
    },
  };
}

describe("served native tool contract with the script tool switched off", () => {
  it.each(["local", "remote"] as const)("is the earlier served contract for every provider kind on %s", (target) => {
    switchOff();
    const earlier = target === "local" ? EARLIER_LOCAL : EARLIER_REMOTE;
    for (const kind of PROVIDER_KINDS) {
      expect(nativeToolContractFingerprintForTarget(target, kind as NativeExecutionInput["provider"]["kind"] | undefined),
        `${target} ${kind ?? "default"}`).toBe(earlier);
    }
    expect(nativeToolContractFingerprintForTarget(target, "opencode"))
      .toBe(target === "local" ? EARLIER_LOCAL_OPENCODE : EARLIER_REMOTE_OPENCODE);
  });

  it.each([
    ["local", "codex"],
    ["remote", "codex"],
    ["remote", "pi_rpc"],
  ] as const)("resumes a %s %s checkpoint kept under the earlier contract, and the run records that contract", (target, provider) => {
    switchOff();
    const earlier = target === "local" ? EARLIER_LOCAL : EARLIER_REMOTE;
    const checkpoint = rebindNativeSessionCheckpoint({
      previousRun: previousRun(earlier, execution(previousRunId, provider)),
      currentExecution: execution(currentRunId, provider),
      executionTargetKind: target,
    });
    expect(checkpoint).not.toBeNull();
    expect(checkpoint?.providerSessionId).toBe("provider-thread-123");
    expect(checkpoint?.identity.runId).toBe(currentRunId);
    // The resumed run's profile records nativeToolContractFingerprintForTarget
    // (heartbeat runtime selection), which is the contract it runs under.
    expect(nativeToolContractFingerprintForTarget(target, provider)).toBe(earlier);
  });
});

describe("script tool authority with the switch off", () => {
  const untouchableDb = new Proxy({}, {
    get() { throw new Error("database must not be reached"); },
  }) as unknown as ConstructorParameters<typeof PaperclipRunnerToolAuthority>[0];
  const binding = { companyId, issueId, runId: currentRunId, agentId, workMode: "standard" as const };

  it.each(["standard", "planning", "ask"] as const)("does not advertise run_paperclip_script in %s mode", (workMode) => {
    switchOff();
    const authority = new PaperclipRunnerToolAuthority(untouchableDb, { ...binding, workMode });
    const names = authority.definitions().map((tool) => String(tool.name));
    expect(names).not.toContain("run_paperclip_script");
    expect(JSON.stringify(authority.definitions())).not.toContain("run_paperclip_script");
  });

  it("refuses a forged run_paperclip_script call before it runs", async () => {
    switchOff();
    const authority = new PaperclipRunnerToolAuthority(untouchableDb, binding);
    await expect(authority.execute({
      tool: "run_paperclip_script",
      callId: "forged-call",
      arguments: { code: "return 1;" },
    })).rejects.toMatchObject({ status: 403 });
    await expect(authority.recover({
      tool: "run_paperclip_script",
      callId: "forged-call",
      arguments: { code: "return 1;" },
    })).rejects.toMatchObject({ status: 403 });
  });
});

describe("script tool switched on", () => {
  it("serves the upstream contract that declares the tool", () => {
    vi.stubEnv(SWITCH, "true");
    // paperclip.native-tool-contract.v22 with runPaperclipScript and the tool entry: with the
    // switch on, the payload is upstream's own (it rotates v21 away). The instance's Code Mode
    // setting is part of it: off (the default) ...
    expect(nativeToolContractFingerprintForTarget("local", "codex"))
      .toBe("sha256:efad6313e3b5d741b91584216f895eea34926672c6ea7566a02b9aeab62fce6d");
    expect(nativeToolContractFingerprintForTarget("remote", "pi_rpc"))
      .toBe("sha256:5d10f98727e540c5b23b2de1ab5f7cab66be99c061dd25553d6846c315fd5392");
    expect(nativeToolContractFingerprintForTarget("remote", "opencode"))
      .toBe("sha256:e83b8737d41ec7de6e2a48cda0a73b3bf37112656fc51fcc7d8b0b575260562e");
    // ... and on.
    expect(nativeToolContractFingerprintForTarget("local", "codex", { codeModeEnabled: true }))
      .toBe("sha256:05af992f799edb066e7a265ae2928cea1a8196ba10757b2977cc74650b41a8fd");
    expect(nativeToolContractFingerprintForTarget("remote", "pi_rpc", { codeModeEnabled: true }))
      .toBe("sha256:9fc65df6282b0fa51a1d68a299af71e4eb86a997603f149d7cab71ae88cfd51c");
    expect(nativeToolContractFingerprintForTarget("remote", "opencode", { codeModeEnabled: true }))
      .toBe("sha256:c57bf9b6605689f655212a5830ca068b7d9f33e5c430c3ecf479fff8cfccfbf0");
    // A checkpoint kept under the earlier contract is then refreshed, as upstream does.
    expect(rebindNativeSessionCheckpoint({
      previousRun: previousRun(EARLIER_REMOTE, execution(previousRunId)),
      currentExecution: execution(currentRunId),
      executionTargetKind: "remote",
    })).toBeNull();
  });
});
