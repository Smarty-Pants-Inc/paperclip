import { mkdir, mkdtemp, writeFile } from "node:fs/promises";
import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { heartbeatRuns, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";

// Fork-only: the reattachment of a Runner that died on a held ingress port before any
// controller reached it. The backend and transport are captured, not run.
type TransportOptions = { prpIdentity?: Record<string, unknown>; stateDirectory?: string;
  adoptExistingRunner?: unknown; prepareExternalRunnerState?: () => Promise<void> };
const captured = vi.hoisted(() => ({
  backend: [] as Array<{ codexTransportFactory?: () => unknown }>,
  transport: [] as TransportOptions[],
}));

vi.mock("../../vendor/paperclip-runner/index.js", async importOriginal => ({
  ...await importOriginal<typeof import("../../vendor/paperclip-runner/index.js")>(),
  createNativeSessionBackend: (_input: unknown, options: { codexTransportFactory?: () => unknown }) => {
    captured.backend.push(options);
    return { kind: "test" };
  },
  createRunnerdCodexTransport: (options: TransportOptions) => {
    captured.transport.push(options);
    return { transport: {} };
  },
}));
vi.mock("./native-codex-runner.js", () => ({
  resolvePaperclipRunnerBinary: () => "/tmp/paperclip-runnerd",
  resolvePaperclipRunnerBinaryAsync: async () => "/tmp/paperclip-runnerd",
  resolveRemotePaperclipRunnerBinary: async (input: { configuredPath?: string | null }) => input.configuredPath || "/tmp/paperclip-runnerd",
  verifiedBundledRemoteRunnerBinary: async () =>
    (await import("../../vendor/paperclip-runner/index.js")).bundledRemoteRunnerBinary(),
}));
vi.mock("./current-wake-comments.js", async importOriginal => ({
  ...await importOriginal<typeof import("./current-wake-comments.js")>(),
  resolveCurrentWakeCommentsBinding: async () => null,
  assertCurrentWakeCommentsRead: async () => undefined,
}));
vi.mock("../../runtime-api.js", async importOriginal => ({
  ...await importOriginal<typeof import("../../runtime-api.js")>(),
  resolveLocalRuntimeApiUrl: () => "http://127.0.0.1:3100",
}));

import * as controllerRecovery from "./native-controller-recovery.js";
import { createRunnerdBackend } from "./native-session-executor.js";

const execution = (suffix: string) => ({
  schema: "paperclip.native-execution-input.v1",
  provider: { kind: "codex", model: null },
  binding: { companyId: `company-${suffix}`, runId: `run-${suffix}`, issueId: "issue", agentId: `agent-${suffix}`,
    executionWorkspaceId: `workspace-${suffix}` },
  task: { identifier: "PAP-NATIVE", title: "Reattach", description: null, prompt: "Continue.", workMode: "standard" },
  workspace: { cwd: "/tmp/paperclip-native-session-test", repoUrl: null, repoRef: null, branchName: null },
  session: { normalizedSessionId: `session-${suffix}`, driverKind: "codex_app_server", protocolVersion: 1,
    lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
  completionContract: { id: "contract", sha256: "sha", schemaVersion: "paperclip.completion-contract.v1",
    contract: { revision: "1", objective: "Reattach.", criteria: [{ id: "objective", requirement: "Done." }] } },
  interactionResponses: [],
  credentialBindings: [],
}) as NativeExecutionInputV1;

/** The run's own coordinator, run and issue rows; every other read is empty and writes succeed. */
function runDb(current: NativeExecutionInputV1): Db {
  const { binding } = current;
  const rowsFor = (table: unknown) => table === nativeRunFinalizations
    ? [{ runId: binding.runId, companyId: binding.companyId, issueId: binding.issueId, phase: "observed", attempt: 0,
      leaseOwner: null, leaseExpiresAt: null, resultId: null }]
    : table === heartbeatRuns
      ? [{ id: binding.runId, agentId: binding.agentId, companyId: binding.companyId, nativeIssueId: binding.issueId,
        nativeSessionId: current.session.normalizedSessionId, runnerInstanceId: "runner",
        completionContractId: current.completionContract.id, completionContractSha256: current.completionContract.sha256,
        resultJson: {}, runnerProfileJson: {}, runtimeMode: "native", status: "running" }]
      : table === issues
        ? [{ id: binding.issueId, companyId: binding.companyId, assigneeAgentId: binding.agentId, status: "in_progress",
          executionRunId: binding.runId, checkoutRunId: null }]
        : [];
  const select = () => ({
    from: (table: unknown) => {
      const rows = rowsFor(table);
      const query = { then: Promise.resolve(rows).then.bind(Promise.resolve(rows)),
        leftJoin: () => query, innerJoin: () => query, where: () => query, orderBy: () => query, for: () => query, limit: () => query };
      return query;
    },
  });
  const update = () => ({ set: () => ({ where: () => Object.assign(Promise.resolve([]),
    { returning: () => Promise.resolve([{ runId: binding.runId, nextEventSeq: 2 }]) }) }) });
  const insert = () => ({ values: (values: Record<string, unknown>) => {
    const query = { returning: async () => [values], onConflictDoUpdate: () => query, onConflictDoNothing: () => query,
      then: Promise.resolve([values]).then.bind(Promise.resolve([values])) };
    return query;
  } });
  const tx = { insert, execute: async () => [], select, update };
  return { insert, select, update, transaction: async (operation: (transaction: Db) => Promise<unknown>) =>
    operation(tx as unknown as Db) } as unknown as Db;
}

let previousHome: string | undefined;
beforeAll(async () => {
  previousHome = process.env.PAPERCLIP_HOME;
  process.env.PAPERCLIP_HOME = await mkdtemp(join(tmpdir(), "paperclip-never-reached-"));
});
afterAll(() => {
  if (previousHome === undefined) delete process.env.PAPERCLIP_HOME;
  else process.env.PAPERCLIP_HOME = previousHome;
});
beforeEach(() => {
  captured.backend.length = 0;
  captured.transport.length = 0;
  vi.spyOn(controllerRecovery, "resolveNativeControllerRecovery").mockResolvedValue({ kind: "no_prior_execution" });
});

describe("reattaching a Runner that died before any controller reached it", () => {
  // The worker's state after the Runner wrote its new state and then exited binding a held port.
  const neverConnected = { lifecycle: "connecting", nextSourceSeq: 1, ackedSourceSeq: 0, lastControllerCommandSeq: 0,
    compactedThroughControllerSeq: 0, reconnectCount: 0, outbox: [] as unknown[], processedCommands: {}, pendingTerminalDelivery: null,
    lastConnectionProtocolVersion: null, generation: 1, recoverableFailure: null, warmTransition: null };

  it.each([
    ["a runner that died before any controller connected", neverConnected],
    ["the same runner after a second start died on the port", { ...neverConnected, reconnectCount: 1, generation: 2,
      nextSourceSeq: 2, outbox: [{ sourceSeq: 1, eventType: "runner.reconciled" }] }],
  ] as const)("starts a new Runner from the saved state of %s", async (_label, saved) => {
    const current = execution(`never-reached-${saved.reconnectCount}`);
    const identity = { runId: current.binding.runId, normalizedSessionId: current.session.normalizedSessionId!,
      runnerInstanceId: "never-connected-runner", environmentLeaseId: "never-connected-lease",
      turnId: `turn_attachment_${randomUUID()}`, itemId: `item_attachment_${randomUUID()}` };
    await createRunnerdBackend({ db: runDb(current), execution: current, runnerInstanceId: identity.runnerInstanceId });
    captured.backend[0]!.codexTransportFactory!();
    const root = captured.transport[0]!.stateDirectory!;
    await mkdir(join(root, "control-plane"), { recursive: true });
    await writeFile(join(root, "control-plane", "control-plane-state.json"),
      JSON.stringify({ schema: "paperclip.runner.durable.control-plane-state.v1", identity }));
    const runnerState = { schema: "paperclip.runner.durable.state.v1", ...identity, ...saved };
    const execute = vi.fn(async (request: { args: string[] }) => {
      const script = request.args[1] ?? "";
      if (request.args[2] === "paperclip-runner-recovery-check") return { exitCode: 45, timedOut: false, stderr: "", stdout: "" };
      const stdout = request.args[0] === "--build-metadata" ? JSON.stringify({
        schema: "paperclip-runner/runnerd-build-metadata/v1", binaryName: "paperclip-runnerd",
        packageName: "@paperclipai/paperclip-runner", binaryContractVersion: 2,
        durableSessionCapabilities: ["unlimited_runtime", "connection_lease_renewal"], prpTransportModes: ["listen_ws"],
      }) : request.args[0] === "--version" ? "codex-cli 0.170.0"
        : script.includes("base64") && script.includes("runner-state.json") ? Buffer.from(JSON.stringify(runnerState)).toString("base64")
        : script.includes("cat --") ? `nonce\n123\n2026-09-19T10:00:00.000Z\n${identity.runnerInstanceId}\nlinux:abcd-1234:100\n` : "";
      return { exitCode: 0, timedOut: false, stderr: "", stdout };
    });
    const syncIn = vi.fn(async () => undefined);
    captured.backend.length = 0;
    captured.transport.length = 0;
    await createRunnerdBackend({ db: runDb(current), execution: current, runnerInstanceId: identity.runnerInstanceId,
      runnerIngressAuthorized: true,
      controllerPersistence: { bootId: "successor", runnerArtifact: { version: "admitted-version", digest: `sha256:${"a".repeat(64)}` } },
      runnerExecutionTarget: { kind: "remote", transport: "sandbox", remoteCwd: "/workspace",
        environmentId: "environment", leaseId: identity.environmentLeaseId, providerKey: "daytona", runner: { execute, syncIn },
        effectiveCapabilities: { runnerWebSocketIngress: true },
        sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId: "sandbox" } } as never,
      restartRecovery: { kind: "reattach_remote_runner", runId: current.binding.runId, leaseOwner: "controller",
        controllerGeneration: 2, providerAttempt: 2, restartKind: "hard", recoveryRequestId: null,
        remote: { providerLeaseId: "sandbox", remoteCwd: "/workspace" }, exitedBeforeSessionOpen: true },
    });
    captured.backend.at(-1)!.codexTransportFactory!();
    const options = captured.transport.at(-1)!;
    expect(options).toMatchObject({ prpIdentity: identity });
    expect(options.adoptExistingRunner).toBeUndefined();
    await expect(options.prepareExternalRunnerState!()).resolves.toBeUndefined();
    expect(syncIn).not.toHaveBeenCalled();
    expect(execute.mock.calls.some(([request]) => request.args.includes("paperclip-runner-claim-unstarted-session")
      || request.args.some(argument => argument.includes(".continuity-break-") || argument.includes("rm -")))).toBe(false);
  });
});
