import { mkdir, mkdtemp, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, describe, expect, it, vi, type MockInstance } from "vitest";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";

const release = vi.hoisted(() => ({ pending: false }));
const grant = vi.hoisted(() => ({ admitted: false, targets: [] as Array<{ platform: string; architecture: string } | undefined> }));
const backend = vi.hoisted(() => ({ options: undefined as undefined | { codexTransportFactory?: () => unknown } }));

vi.mock("../../vendor/paperclip-runner/index.js", async importOriginal => {
  const original = await importOriginal<typeof import("../../vendor/paperclip-runner/index.js")>();
  const pending = {
    ...original.QUALIFIED_ACPX_PROFILES.antigravity,
    agentProfileVersion: original.QUALIFIED_ACPX_PROFILES.antigravity.agentProfileVersion - 1,
    qualificationStatus: "pending" as const,
  };
  const profiles = { ...original.QUALIFIED_ACPX_PROFILES };
  Object.defineProperty(profiles, "antigravity", { enumerable: true,
    get: () => release.pending ? pending : original.QUALIFIED_ACPX_PROFILES.antigravity });
  return {
    ...original,
    QUALIFIED_ACPX_PROFILES: profiles,
    createNativeSessionBackend: vi.fn((_session: unknown, options: { codexTransportFactory?: () => unknown }) => {
      backend.options = options;
      return { kind: "test", openSession: vi.fn() };
    }),
    createRunnerdCodexTransport: vi.fn(() => ({ transport: { close: vi.fn(async () => undefined) } })),
    executeNativeSession: vi.fn(async () => { throw new Error("fixture: provider execution is out of scope"); }),
  };
});

vi.mock("./acpx-qualification.js", async importOriginal => {
  const original = await importOriginal<typeof import("./acpx-qualification.js")>();
  return {
    ...original,
    resolveAntigravityCandidateAdmission: vi.fn((input: Parameters<typeof original.resolveAntigravityCandidateAdmission>[0]) => {
      grant.targets.push(input.target);
      if (!grant.admitted || input.target?.platform !== "linux" || input.target.architecture !== "x64") return undefined;
      return { schema: "paperclip.acpx-candidate-admission.v1", companyId: input.companyId, agent: "antigravity", model: input.model,
        platform: "linux", architecture: "x64" };
    }),
  };
});

vi.mock("./native-runner-file-handoff.js", () => ({
  stageNativeRunnerWakeAttachments: vi.fn(async () => ({ attachments: [], cleanup: async () => undefined })),
  renderNativeRunnerStagedAttachmentPrompt: vi.fn(() => null),
}));

vi.mock("./native-controller-recovery.js", async importOriginal => ({
  ...await importOriginal<typeof import("./native-controller-recovery.js")>(),
  resolveNativeControllerRecovery: vi.fn(async () => ({ kind: "no_prior_execution" })),
}));

vi.mock("../../runtime-api.js", async importOriginal => ({
  ...await importOriginal<typeof import("../../runtime-api.js")>(),
  resolveLocalRuntimeApiUrl: vi.fn(() => "http://127.0.0.1:43219"),
}));

import { NativeProviderStateIncompatibleError, type NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { antigravityReleasePending } from "./antigravity-release.js";
import { createRunnerdBackend, executePaperclipNativeSession } from "./native-session-executor.js";
import * as pluginTaskRuntime from "./plugin-runner-task.js";
import * as pluginCredentialWriteback from "../plugin-task-credential-writeback.js";
import { antigravityExecution, emptyDb } from "./antigravity.test-fixture.js";

const describeTask = vi.fn(async (operation: { kind: string }) => operation.kind === "describe"
  ? { kind: "description", launchPreparationVersion: 1, projectAuthCheckVersion: 1, taskId: "task",
      runner: { version: "fixture", digest: `sha256:${"a".repeat(64)}` } }
  : { kind: "accepted", taskId: "task" });
const pluginTarget = () => ({ kind: "remote", transport: "sandbox", providerKey: "plugin", leaseId: "lease",
  remoteCwd: "/unused", runnerTask: describeTask }) as unknown as AdapterExecutionTarget;
const sandboxTarget = () => ({ kind: "remote", transport: "sandbox", remoteCwd: "/workspace",
  runner: { execute: vi.fn() } }) as unknown as AdapterExecutionTarget;
const runStart = (execution: NativeExecutionInput, runnerExecutionTarget: AdapterExecutionTarget, db = emptyDb()) =>
  executePaperclipNativeSession({ db, execution, useRunnerd: true, runnerInstanceId: "antigravity-run-start",
    runnerIngressAuthorized: true, runnerExecutionTarget });
const INELIGIBLE = /paperclip_runner_antigravity_candidate_ineligible/;
const COORDINATOR_CLAIM = /^native_finalization_coordinator_missing$/;
// A remote run start asks, before anything local is replaced, whether the run is a kept continuation (one read of the run's own row), and a failed start reads that row once more to record
// why. These are the same two cases the upstream suite pins with the reads of a start that has no such check; the lists here carry both reads.
const runRead = { table: "heartbeat_runs", locked: false };
const coordinatorReads = [{ table: "native_run_finalizations", locked: false }, { table: "native_run_finalizations", locked: true }];

let ownerFactory: MockInstance<typeof pluginTaskRuntime.createPluginRunnerTaskOwner>;
beforeEach(() => {
  grant.admitted = false; grant.targets = []; backend.options = undefined;
  describeTask.mockClear();
  ownerFactory = vi.spyOn(pluginTaskRuntime, "createPluginRunnerTaskOwner");
});
afterEach(() => { release.pending = false; ownerFactory.mockRestore(); vi.unstubAllEnvs(); });

describe("Antigravity run start reads the run's own row for the kept-continuation check", () => {
  it("admits a granted Core sandbox run past the gate: the run's row is read first and once more when the start fails, and the same grant is still refused on a plugin Runner-task target", async () => {
    release.pending = true;
    grant.admitted = true;
    const db = emptyDb();
    await expect(runStart(antigravityExecution(), sandboxTarget(), db)).rejects.toThrow(COORDINATOR_CLAIM);
    expect(db.reads).toEqual([runRead, ...coordinatorReads, runRead]);
    expect(grant.targets).toContainEqual({ platform: "linux", architecture: "x64" });
    await expect(runStart(antigravityExecution(), pluginTarget())).rejects.toThrow(INELIGIBLE);
    expect(describeTask).not.toHaveBeenCalled();
    expect(ownerFactory).not.toHaveBeenCalled();
  });

  it("passes the gate on a plugin Runner-task target; state saved under another profile version is refused before any lease or finalization is read", async () => {
    expect(antigravityReleasePending()).toBe(false);
    const db = emptyDb();
    await expect(runStart(antigravityExecution(), pluginTarget(), db)).rejects.toThrow(COORDINATOR_CLAIM);
    expect(db.reads).toEqual([runRead, { table: "environment_leases", locked: false }, ...coordinatorReads, runRead]);
    const older = antigravityExecution();
    (older.provider as { profile: { agentProfileVersion: number } }).profile.agentProfileVersion -= 1;
    const olderDb = emptyDb();
    await expect(runStart(older, pluginTarget(), olderDb)).rejects.toBeInstanceOf(NativeProviderStateIncompatibleError);
    expect(olderDb.reads, "only the run's own row (twice): never the lease or the finalization").toEqual([runRead, runRead]);
  });
});
