import { mkdir, mkdtemp, writeFile } from "node:fs/promises";
import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { activityLog, budgetReservations, heartbeatRuns, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";

// Fork-only: a person's Stop that recovery carries across a controller restart attaches to the
// run's live Runner or launches nothing. The backend and transport are captured, not run.
type TransportOptions = { prpIdentity?: Record<string, unknown>; stateDirectory?: string;
  adoptExistingRunner?: unknown; recoveryPurpose?: string; prepareExternalRunnerState?: () => Promise<void> };
const captured = vi.hoisted(() => ({
  backend: [] as Array<{ codexTransportFactory?: () => unknown; environment?: NodeJS.ProcessEnv }>,
  transport: [] as TransportOptions[],
}));

vi.mock("../../vendor/paperclip-runner/index.js", async importOriginal => ({
  ...await importOriginal<typeof import("../../vendor/paperclip-runner/index.js")>(),
  createNativeSessionBackend: (_input: unknown, options: { codexTransportFactory?: () => unknown; environment?: NodeJS.ProcessEnv }) => {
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
import { createRunnerdBackend, NativeCancellationPendingRecoveryError } from "./native-session-executor.js";

const LEASE_OWNER = "controller";
const execution = (suffix: string) => ({
  schema: "paperclip.native-execution-input.v1",
  provider: { kind: "codex", model: null },
  binding: { companyId: `company-${suffix}`, runId: `run-${suffix}`, issueId: "issue", agentId: `agent-${suffix}`,
    executionWorkspaceId: `workspace-${suffix}` },
  task: { identifier: "PAP-NATIVE", title: "Stop", description: null, prompt: "Continue.", workMode: "standard" },
  workspace: { cwd: "/tmp/paperclip-native-session-test", repoUrl: null, repoRef: null, branchName: null },
  session: { normalizedSessionId: `session-${suffix}`, driverKind: "codex_app_server", protocolVersion: 1,
    lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
  completionContract: { id: "contract", sha256: "sha", schemaVersion: "paperclip.completion-contract.v1",
    contract: { revision: "1", objective: "Stop.", criteria: [{ id: "objective", requirement: "Done." }] } },
  interactionResponses: [],
  credentialBindings: [],
}) as NativeExecutionInputV1;

/** The run with an audited pending Stop, a held reservation and this recovery's reattach claim. */
function stoppedRunDb(current: NativeExecutionInputV1): Db {
  const { binding } = current;
  const stopIntent = { schema: "paperclip.native-cancellation.v1", scope: "run", reasonCode: "cancellation_run_only",
    ...binding, intentId: `native-cancellation:${randomUUID()}`, intentAuditId: randomUUID(), dispatchState: "pending",
    dispatched: false, effects: ["release_run_resources"] };
  const rowsFor = (table: unknown) => table === nativeRunFinalizations
    ? [{ runId: binding.runId, companyId: binding.companyId, issueId: binding.issueId, phase: "observed", attempt: 2,
      leaseOwner: LEASE_OWNER, leaseExpiresAt: new Date(Date.now() + 60_000), controllerGeneration: 2, resultId: null,
      recoveryState: "awaiting_runner_reattach",
      recoveryHistory: [{ disposition: "reattach_remote_runner", controllerGeneration: 2, providerAttempt: 2 }] }]
    : table === heartbeatRuns
      ? [{ id: binding.runId, agentId: binding.agentId, companyId: binding.companyId, nativeIssueId: binding.issueId,
        nativeSessionId: current.session.normalizedSessionId, runnerInstanceId: "runner",
        completionContractId: current.completionContract.id, completionContractSha256: current.completionContract.sha256,
        resultJson: { startupCancellation: { beforeNativeSelection: false }, nativeCancellation: stopIntent },
        runnerProfileJson: {}, runtimeMode: "native", status: "running" }]
      : table === issues
        ? [{ id: binding.issueId, companyId: binding.companyId, assigneeAgentId: binding.agentId, status: "in_progress",
          executionRunId: binding.runId, checkoutRunId: null }]
        : table === activityLog ? [{ id: stopIntent.intentAuditId }]
          : table === budgetReservations ? [{ id: randomUUID() }]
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
  process.env.PAPERCLIP_HOME = await mkdtemp(join(tmpdir(), "paperclip-stop-attach-only-"));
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

describe("a Stop carried across a controller restart attaches to its Runner or launches nothing", () => {
  const baseState = { nextSourceSeq: 2, ackedSourceSeq: 1, lastControllerCommandSeq: 1, compactedThroughControllerSeq: 0,
    reconnectCount: 0, processedCommands: {}, lastConnectionProtocolVersion: 1, generation: 1, warmTransition: null,
    pendingTerminalDelivery: null, pendingProviderCleanup: null };
  // The Runner exited on its own after its controller lease ran out and asked for a fresh bootstrap.
  const leaseExpired = { ...baseState, lifecycle: "recoverable_failure", recoverableFailure: "lease_expired_requires_bootstrap",
    outbox: [{ id: 412 }] };
  const running = { ...baseState, lifecycle: "running", recoverableFailure: null, outbox: [] as unknown[] };

  const setup = async (suffix: string, saved: Record<string, unknown>, alive: boolean) => {
    const current = execution(suffix);
    const identity = { runId: current.binding.runId, normalizedSessionId: current.session.normalizedSessionId!,
      runnerInstanceId: "runner", environmentLeaseId: "stop-lease",
      turnId: `turn_attachment_${randomUUID()}`, itemId: `item_attachment_${randomUUID()}` };
    // Learn the run's controller state directory, then save the controller's checkpoint there.
    const { runDb } = { runDb: stoppedRunDb(current) };
    await createRunnerdBackend({ db: runDb, execution: current, runnerInstanceId: identity.runnerInstanceId });
    captured.backend[0]!.codexTransportFactory!();
    const root = captured.transport[0]!.stateDirectory!;
    await mkdir(join(root, "control-plane"), { recursive: true });
    await writeFile(join(root, "control-plane", "control-plane-state.json"),
      JSON.stringify({ schema: "paperclip.runner.durable.control-plane-state.v1", identity }));
    const runnerState = { schema: "paperclip.runner.durable.state.v1", ...identity, ...saved };
    const execute = vi.fn(async (request: { args: string[] }) => {
      const script = request.args[1] ?? "";
      if (request.args[2] === "paperclip-runner-recovery-check") {
        return { exitCode: alive ? 0 : 45, timedOut: false, stderr: "", stdout: "" };
      }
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
    const onSpawn = vi.fn(async () => undefined);
    // The deploy token was rotated after the original launch. The configured (resolved) value is the old one;
    // admitting any launch with it under the final locks is refused.
    const prepareRunnerEnvironment = vi.fn(async () => ({ DEPLOY_TOKEN: "deploy-token-before-rotation-0123456789" }));
    const admitReplacementRunnerLaunch = vi.fn(async () => {
      throw new Error("The configured secret was replaced after this run started.");
    });
    captured.backend.length = 0;
    captured.transport.length = 0;
    const backend = createRunnerdBackend({ db: runDb, execution: current, runnerInstanceId: identity.runnerInstanceId,
      runnerIngressAuthorized: true, onSpawn, prepareRunnerEnvironment, admitReplacementRunnerLaunch,
      recoveryPurpose: "stop_cleanup",
      controllerPersistence: { bootId: "successor", runnerArtifact: { version: "admitted-version", digest: `sha256:${"a".repeat(64)}` } },
      runnerExecutionTarget: { kind: "remote", transport: "sandbox", remoteCwd: "/workspace",
        environmentId: "environment", leaseId: identity.environmentLeaseId, providerKey: "daytona", runner: { execute, syncIn },
        effectiveCapabilities: { runnerWebSocketIngress: true },
        sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId: "sandbox" } } as never,
      restartRecovery: { kind: "reattach_remote_runner", runId: current.binding.runId, leaseOwner: LEASE_OWNER,
        controllerGeneration: 2, providerAttempt: 2, restartKind: "hard", recoveryRequestId: null,
        remote: { providerLeaseId: "sandbox", remoteCwd: "/workspace" } },
    });
    return { backend, execute, syncIn, onSpawn, prepareRunnerEnvironment, admitReplacementRunnerLaunch };
  };

  it("opens no replacement Runner or backend for a Stop whose Runner exited, with a secret rotated since its launch", async () => {
    const { backend, execute, syncIn, onSpawn, admitReplacementRunnerLaunch } =
      await setup("stop-exited", leaseExpired, false);
    // Whatever the Stop's outcome, nothing is launched for it.
    const outcome = await backend.then(created => {
      // A created backend would open its session through a fresh Runner here: capture what it would launch.
      captured.backend.at(-1)?.codexTransportFactory?.();
      return created;
    }, (error: unknown) => error);
    expect(outcome).toBeInstanceOf(NativeCancellationPendingRecoveryError);
    // No backend or transport receives the configured environment (with its superseded secret).
    expect(captured.backend).toEqual([]);
    expect(captured.transport).toEqual([]);
    // No launch admission is consumed for a Stop, nothing is spawned, and the box is not touched.
    expect(admitReplacementRunnerLaunch).not.toHaveBeenCalled();
    expect(onSpawn).not.toHaveBeenCalled();
    expect(syncIn).not.toHaveBeenCalled();
    expect(execute.mock.calls.some(([request]) => /nohup|paperclip-runner-claim-unstarted-session|rm -|mv -/
      .test(request.args.join(" ")))).toBe(false);
  });

  it("delivers a Stop to the live Runner it adopts, without a fresh environment or launch admission", async () => {
    const { backend, syncIn, onSpawn, admitReplacementRunnerLaunch } =
      await setup("stop-live", running, true);
    await backend;
    captured.backend.at(-1)!.codexTransportFactory!();
    const options = captured.transport.at(-1)!;
    expect(options.recoveryPurpose).toBe("stop_cleanup");
    expect((options.adoptExistingRunner as { pid?: number } | undefined)?.pid).toBe(123);
    expect(admitReplacementRunnerLaunch).not.toHaveBeenCalled();
    expect(onSpawn).not.toHaveBeenCalled();
    expect(syncIn).not.toHaveBeenCalled();
  });
});
