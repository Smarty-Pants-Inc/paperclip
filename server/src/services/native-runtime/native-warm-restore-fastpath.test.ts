import { describe, expect, it } from "vitest";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { shouldFastPathBrandNewWarmControllerRestore } from "./native-session-executor.js";

function makeSandboxTarget(outcome: "resumed" | "created" | "replacement" | undefined): AdapterExecutionTarget {
  return {
    kind: "remote",
    transport: "sandbox",
    providerKey: "daytona",
    environmentId: "env-1",
    remoteCwd: "/workspace",
    streamRunLogs: false,
    sandboxLeaseAcquisition: outcome ? { outcome, providerLeaseId: "lease-1" } : undefined,
  } as unknown as AdapterExecutionTarget;
}

function makeIdentity(overrides?: Partial<{ normalizedSessionId: string; runId: string; runnerInstanceId: string; environmentLeaseId: string }>) {
  return {
    normalizedSessionId: overrides?.normalizedSessionId ?? "session-1",
    runId: overrides?.runId ?? "run-1",
    runnerInstanceId: overrides?.runnerInstanceId ?? "runner-1",
    environmentLeaseId: overrides?.environmentLeaseId ?? "lease-1",
  };
}

describe("shouldFastPathBrandNewWarmControllerRestore", () => {
  it("returns true only for a freshly minted remote session with no prior local state or continuity break", () => {
    expect(shouldFastPathBrandNewWarmControllerRestore({
      brandNewNativeSession: true,
      runnerExecutionTarget: makeSandboxTarget("created"),
      retiredContinuityBreak: false,
      retainedRunId: undefined,
      unconnected: null,
      existingIdentity: null,
      existingBackupIdentity: null,
      hasLocalCheckpoint: false,
    })).toBe(true);
  });

  it("fails closed when brandNewNativeSession is false/unset or any prior state exists", () => {
    const base = {
      brandNewNativeSession: true,
      runnerExecutionTarget: makeSandboxTarget("created"),
      retiredContinuityBreak: false,
      retainedRunId: undefined,
      unconnected: null,
      existingIdentity: null,
      existingBackupIdentity: null,
      hasLocalCheckpoint: false,
    };
    expect(shouldFastPathBrandNewWarmControllerRestore({ ...base, brandNewNativeSession: false })).toBe(false);
    expect(shouldFastPathBrandNewWarmControllerRestore({ ...base, brandNewNativeSession: undefined })).toBe(false);
    expect(shouldFastPathBrandNewWarmControllerRestore({ ...base, retiredContinuityBreak: true })).toBe(false);
    expect(shouldFastPathBrandNewWarmControllerRestore({ ...base, retainedRunId: "run-0" })).toBe(false);
    expect(shouldFastPathBrandNewWarmControllerRestore({ ...base, unconnected: { replacementBootstrap: true } })).toBe(false);
    expect(shouldFastPathBrandNewWarmControllerRestore({ ...base, existingIdentity: makeIdentity() })).toBe(false);
    expect(shouldFastPathBrandNewWarmControllerRestore({ ...base, existingBackupIdentity: makeIdentity() })).toBe(false);
    expect(shouldFastPathBrandNewWarmControllerRestore({ ...base, hasLocalCheckpoint: true })).toBe(false);
  });
});
