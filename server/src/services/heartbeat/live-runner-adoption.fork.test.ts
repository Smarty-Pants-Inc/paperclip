import { describe, expect, it } from "vitest";
import type { NativeRestartRecoveryClaim } from "../native-runtime/native-restart-recovery.js";
import { adoptsLiveRunner } from "./live-runner-adoption.js";

// Fork cases moved unchanged from live-runner-adoption.test.ts, which stays as upstream wrote it.
const run = { id: "run-1", runtimeMode: "native" as const };
const base = { runId: "run-1", leaseOwner: "owner-1", controllerGeneration: 2, providerAttempt: 1,
  restartKind: "hard" as const, recoveryRequestId: null };
const reattach = { ...base, kind: "reattach_remote_runner", remote: { providerLeaseId: "lease-1", remoteCwd: "/w" } } as NativeRestartRecoveryClaim;

describe("adoptsLiveRunner (no newly consumed environment to check at dispatch)", () => {
  const local = { ...base, kind: "reattach_existing_runner" } as NativeRestartRecoveryClaim;
  it.each([["a retained remote Runner", reattach], ["a still-running local Runner", local]])("adopts %s", (_name, claim) => {
    expect(adoptsLiveRunner({ run, restartRecovery: claim, leaseOwner: "owner-1" })).toBe(true);
  });

  it.each([
    ["a fresh turn", { run, restartRecovery: undefined, leaseOwner: undefined }],
    ["a dead Runner resume (fresh Runner)", { run, restartRecovery: { ...base, kind: "resume_dead_runner" } as NativeRestartRecoveryClaim, leaseOwner: "owner-1" }],
    ["an incomplete bootstrap (fresh Runner)", { run, restartRecovery: { ...base, kind: "bootstrap_incomplete" } as NativeRestartRecoveryClaim, leaseOwner: "owner-1" }],
    ["another run's local claim", { run: { ...run, id: "run-2" }, restartRecovery: local, leaseOwner: "owner-1" }],
    ["a different lease owner", { run, restartRecovery: local, leaseOwner: "owner-2" }],
  ])("checks %s", (_name, input) => {
    expect(adoptsLiveRunner(input as Parameters<typeof adoptsLiveRunner>[0])).toBe(false);
  });
});
