// test-budget:allow-standalone-db: fork-only real-Postgres case kept out of the upstream executor suite so upstream syncs merge cleanly
import { randomUUID } from "node:crypto";
import { mkdir, mkdtemp, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import {
  agents, companies, createDb, environmentLeases, environments, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations, startEmbeddedPostgresTestDatabase,
  type Db,
} from "@paperclipai/db";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import { remoteTerminationReceipt } from "../remote-execution-termination.js";

/**
 * The first continuation after a cut turn, at launch preparation. Run B was cut mid-turn on a reused box and the product stopped the box. Its stamped continuation resumed
 * the SAME box (the same allocation, so the same Runner directory) and was admitted onto B by the restore (lost_box_stopped). Launch preparation then reads the box's
 * own Runner and provider state, in the shape a stopped box's snapshot holds after such a cut: Runner
 * lifecycle `ready` with B's identity and ONE unacknowledged event of B, provider (codex-schema state of the Pi driver) lifecycle `turn_active` with a provider turn
 * still open. Only the cut turn may be lost, so this launch must take the box in place (the relaunched Runner fails the vanished turn itself), not refuse.
 *
 * Real Postgres for the restore's admission; the launch preparation runs on the executor's own code with the Runner and its transport stood in, as the executor
 * suite's 'reuses only verified idle warm process during actual remote preparation' does. NOT end to end: no sandbox, no runnerd, no provider.
 */
type TransportOptions = { stateDirectory?: string; prepareExternalRunnerState?: () => Promise<void> };
const captured = vi.hoisted(() => ({
  transports: [] as TransportOptions[],
  backends: [] as Array<{ codexTransportFactory?: () => unknown }>,
}));

vi.mock("../../vendor/paperclip-runner/index.js", async importOriginal => {
  const original = await importOriginal<typeof import("../../vendor/paperclip-runner/index.js")>();
  return {
    ...original,
    createNativeSessionBackend: (_input: unknown, options: { codexTransportFactory?: () => unknown }) => {
      captured.backends.push(options);
      return { kind: "test" };
    },
    createRunnerdCodexTransport: (options: TransportOptions) => {
      captured.transports.push(options);
      return { transport: {} };
    },
  };
});
vi.mock("./native-codex-runner.js", () => ({
  resolvePaperclipRunnerBinary: () => "/tmp/paperclip-runnerd",
  resolvePaperclipRunnerBinaryAsync: async () => "/tmp/paperclip-runnerd",
  resolveRemotePaperclipRunnerBinary: async (input: { configuredPath?: string | null }) => input.configuredPath || "/tmp/paperclip-runnerd",
  verifiedBundledRemoteRunnerBinary: async () =>
    (await import("../../vendor/paperclip-runner/index.js")).bundledRemoteRunnerBinary(),
}));
vi.mock("../../runtime-api.js", async importOriginal => ({
  ...await importOriginal<typeof import("../../runtime-api.js")>(),
  resolveLocalRuntimeApiUrl: () => "http://127.0.0.1:3100",
}));
vi.mock("../activity-log.js", async importOriginal => ({
  ...await importOriginal<typeof import("../activity-log.js")>(),
  logActivity: async () => undefined,
  publishPluginDomainEvent: async () => undefined,
  persistActivity: async (_db: unknown, input: { action: string }) => ({
    activity: { id: `audit-${input.action}` }, publication: { companyId: "company", payload: { action: input.action }, pluginEvent: null },
  }),
  publishActivity: () => undefined,
}));
vi.mock("../issue-recovery-actions.js", () => ({
  issueRecoveryActionService: () => ({ upsertSourceScoped: async () => ({}) }),
}));

import { createRunnerdBackend, restoreRemoteSuspendedRunnerCheckpoint, scopedRunnerdStateRoot } from "./native-session-executor.js";

let postgres: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
beforeAll(async () => {
  postgres = await startEmbeddedPostgresTestDatabase("lost-box-launch-prep-", { localOnly: true });
  db = createDb(postgres.connectionString);
}, 30_000);
afterAll(async () => { await db?.$client.end(); await postgres?.cleanup(); });

let previousStateDirectory: string | undefined;
beforeEach(async () => {
  previousStateDirectory = process.env.PAPERCLIP_RUNNER_STATE_DIR;
  process.env.PAPERCLIP_RUNNER_STATE_DIR = await mkdtemp(join(tmpdir(), "paperclip-lost-box-launch-"));
  captured.transports.length = 0;
  captured.backends.length = 0;
});
afterEach(() => {
  if (previousStateDirectory === undefined) delete process.env.PAPERCLIP_RUNNER_STATE_DIR;
  else process.env.PAPERCLIP_RUNNER_STATE_DIR = previousStateDirectory;
});

const TRANSPORT_LOSS = { originalFailureCode: "notification_transport_failed", recoveryMode: "exact_checkpoint_resume", recoverable: false };
const BOX = "bx_lost_box_launch";
const CWD = "/workspace/.paperclip-workspaces/lost-box-launch";
const RUNNER_INSTANCE = "00000000-0000-4000-8000-00000000b0c5";
const b64 = (value: unknown) => Buffer.from(JSON.stringify(value)).toString("base64");

/** B (cut mid-turn on a reused box the product stopped) and its stamped continuation on the same box. */
type Shape = { outboxRunId?: "owner" | "other_live_run"; providerThread?: boolean };
async function cutTurnChain(shape: Shape = {}) {
  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), sessionId = randomUUID(), workspaceId = randomUUID();
  const predecessorId = randomUUID(), ownerId = randomUUID(), keptId = randomUUID();
  await db.insert(companies).values({ id: companyId, name: "Example", issuePrefix: `L${companyId.replaceAll("-", "").slice(0, 12)}` });
  await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc" } });
  await db.insert(issues).values({ id: issueId, companyId, title: "Example", assigneeAgentId: agentId });
  const [environment] = await db.insert(environments).values({ name: `Lost box launch ${ownerId}`, driver: "sandbox" }).returning();
  const at = (second: number) => new Date(Date.UTC(2026, 8, 8, 0, 0, second));
  const current = {
    schema: "paperclip.native-execution-input.v1",
    // The executor's codex driver stands in for the Pi driver at launch preparation: both keep the same codex-schema provider state the gate reads (the Pi driver's
    // file is the same codex-provider-state.json), and the codex path needs no provider-pack fixture. The database rows stay the Pi run's (the owner predicate requires pi_rpc).
    provider: { kind: "codex", model: null },
    binding: { companyId, runId: keptId, issueId, agentId, executionWorkspaceId: workspaceId },
    task: { identifier: "PAP-NATIVE", title: "Remember", description: null, prompt: "Answer.", workMode: "standard" },
    workspace: { cwd: "/tmp/paperclip-native-session-test", repoUrl: null, repoRef: null, branchName: null },
    session: { normalizedSessionId: sessionId, driverKind: "codex_app_server", protocolVersion: 1, lifecyclePolicy: { mode: "warm", idleTimeoutMs: 300_000 } },
    completionContract: { id: "contract", sha256: "sha", schemaVersion: "paperclip.completion-contract.v1",
      contract: { revision: "1", objective: "Answer.", criteria: [{ id: "objective", requirement: "Done." }] } },
    interactionResponses: [],
    credentialBindings: [],
  } as unknown as NativeExecutionInputV1;
  const ownerExecution = { ...current, binding: { ...current.binding, runId: ownerId } };
  // A: the committed turn before the cut one, on the same box (it made the allocation B reused).
  await db.insert(heartbeatRuns).values({ id: predecessorId, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native", driverKind: "pi_rpc", status: "succeeded",
    nativeSessionId: sessionId, runnerInstanceId: RUNNER_INSTANCE, createdAt: at(-60), startedAt: at(-60), finishedAt: at(-40), contextSnapshot: { issueId } });
  await db.insert(environmentLeases).values({ companyId, issueId, heartbeatRunId: predecessorId, provider: "boat", providerLeaseId: BOX, environmentId: environment!.id,
    status: "expired", createdAt: at(-50), metadata: { remoteCwd: CWD } });
  // B: failed with no result, its notification transport failed closed mid-turn, the product stopped and kept its box.
  await db.insert(heartbeatRuns).values({ id: ownerId, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native", driverKind: "pi_rpc", status: "failed",
    errorCode: "native_provider_terminal_failed", nativeSessionId: sessionId, runnerInstanceId: RUNNER_INSTANCE, createdAt: at(0), startedAt: at(0), finishedAt: at(100),
    responsibleUserId: "person-a", contextSnapshot: { issueId },
    runnerProfileJson: { sessionCheckpoint: { backendKind: "runner", driverKind: "pi_rpc", sessionId: "provider-thread-1", providerSessionId: "provider-thread-1",
      identity: { runId: ownerId, sessionId, companyId, issueId, agentId }, activeTurnId: "turn-1" }, nativeExecutionInput: ownerExecution } });
  await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: ownerId, eventType: "turn.started", seq: 1 });
  await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: ownerId, eventType: "session.failed", seq: 10,
    payload: { error: { code: "notification_transport_failed", message: "Notification transport failed closed" } } });
  await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: ownerId, phase: "terminal_failure", attempt: 1, resultId: null,
    failureCode: "native_provider_terminal_failed", failureDetail: TRANSPORT_LOSS, recoveryState: "blocked" });
  const ownerLease = { companyId, id: randomUUID(), issueId, heartbeatRunId: ownerId, provider: "boat", providerLeaseId: BOX };
  const receipt = { ...remoteTerminationReceipt(ownerLease, { providerLeaseId: BOX, state: "stopped" })!, confirmedAt: at(101).toISOString() };
  await db.insert(environmentLeases).values({ ...ownerLease, environmentId: environment!.id, status: "expired", createdAt: at(1),
    metadata: { remoteCwd: CWD, remoteExecutionTermination: receipt } });
  // The stamped continuation of B, on a new lease of the SAME box, the same allocation.
  await db.insert(heartbeatRuns).values({ id: keptId, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native", driverKind: "pi_rpc", status: "running",
    nativeSessionId: sessionId, runnerInstanceId: RUNNER_INSTANCE, createdAt: at(1_000), responsibleUserId: null,
    contextSnapshot: { issueId, retryOfRunId: ownerId, keptSessionContinuation: true } });
  const keptLeaseId = randomUUID();
  await db.insert(environmentLeases).values({ id: keptLeaseId, companyId, issueId, heartbeatRunId: keptId, provider: "boat", providerLeaseId: BOX, environmentId: environment!.id,
    status: "active", createdAt: at(1_001), metadata: { remoteCwd: CWD } });

  const identity = { runId: ownerId, normalizedSessionId: sessionId, runnerInstanceId: RUNNER_INSTANCE, environmentLeaseId: workspaceId,
    turnId: "turn_attachment_b", itemId: "item_attachment_b" };
  // An event of a run that is still live (not terminal) is never B's leftovers.
  const outboxRunId = shape.outboxRunId === "other_live_run" ? keptId : ownerId;
  // The shape of B's box after the cut, values only: Runner `ready`, generation 2, one unacknowledged event of B; provider turn still active.
  const runnerState = {
    schema: "paperclip.runner.durable.state.v1", ...identity, lifecycle: "ready", generation: 2, reconnectCount: 3, recoverableFailure: null,
    pendingTerminalDelivery: null, lastControllerCommandSeq: 3, ackedSourceSeq: 12, nextSourceSeq: 14, backpressure: false,
    outbox: [{ sourceSeq: 13, priority: 1, eventType: "runner.reconciled", byteSize: 512,
      envelope: { kind: "event", runId: outboxRunId, runnerInstanceId: RUNNER_INSTANCE, normalizedSessionId: sessionId, payload: { runId: outboxRunId, sourceSeq: 13 } } }],
  };
  const providerState = {
    schema: "paperclip.runner.codex-provider-state.v1", lifecycle: "turn_active", providerProcessGeneration: 1,
    threadId: shape.providerThread === false ? null : "provider-thread-1", providerSessionId: shape.providerThread === false ? null : "provider-thread-1", activeProviderTurnId: "provider-turn-b", ambiguousTurnStartPending: false,
    config: { provider: "codex", driver: "codex_app_server" },
  };
  // The controller's journal for B's session, as the restore of the session's checkpoint leaves it on the server.
  const root = scopedRunnerdStateRoot(current as never);
  await mkdir(join(root, "control-plane"), { recursive: true });
  await writeFile(join(root, "control-plane", "control-plane-state.json"), JSON.stringify({
    schema: "paperclip.runner.durable.control-plane-state.v1", identity,
    // Prepared, opened, and the cut turn's start completed; nothing asked the Runner to drain, suspend or shut down after it.
    commands: [{ commandId: "command-prepare-b", type: "run.prepare", controllerSeq: 1, status: "completed" },
      { commandId: "command-open-b", type: "session.open", controllerSeq: 2, status: "completed" },
      { commandId: "command-turn-b", type: "turn.start", controllerSeq: 3, status: "completed" }],
  }));
  const execute = vi.fn(async (request: { command?: string; args: string[] }) => {
    const script = request.args[1] ?? "";
    const stdout = request.args[0] === "--build-metadata" ? JSON.stringify({
      schema: "paperclip-runner/runnerd-build-metadata/v1", binaryName: "paperclip-runnerd", packageName: "@paperclipai/paperclip-runner", binaryContractVersion: 2,
      durableSessionCapabilities: ["unlimited_runtime", "connection_lease_renewal"], prpTransportModes: ["listen_ws"],
    }) : request.args[0] === "--version" ? "codex-cli 0.170.0"
      // The two-file read (Runner state, then provider state, one line each) and the Runner-state-only read.
      : script.includes("base64") && script.includes("printf") ? `${b64(runnerState)}\n${b64(providerState)}\n`
      : script.includes("base64") && script.includes("runner-state.json") ? b64(runnerState)
      : script.includes("base64") ? b64(providerState) : "";
    return { exitCode: 0, timedOut: false, stderr: "", stdout };
  });
  const target = { kind: "remote" as const, transport: "sandbox" as const, providerKey: "boat", environmentId: environment!.id, leaseId: keptLeaseId, remoteCwd: CWD,
    effectiveCapabilities: { runnerWebSocketIngress: true },
    sandboxLeaseAcquisition: { outcome: "resumed" as const, providerLeaseId: BOX }, runner: { execute, syncIn: vi.fn(async () => undefined) } };
  return { current, root, target, execute, ownerId, keptId };
}

async function launchPreparation(c: Awaited<ReturnType<typeof cutTurnChain>>) {
  await createRunnerdBackend({ db: db as unknown as Db, execution: c.current as never, runnerInstanceId: RUNNER_INSTANCE, runnerIngressAuthorized: true,
    runnerExecutionTarget: c.target as never });
  captured.backends.at(-1)!.codexTransportFactory!();
  return captured.transports.at(-1)!.prepareExternalRunnerState!();
}

const admit = (c: Awaited<ReturnType<typeof cutTurnChain>>) =>
  restoreRemoteSuspendedRunnerCheckpoint({ db: db as unknown as Db, execution: c.current as never, runnerExecutionTarget: c.target as never }, c.root);

describe("the continuation's launch preparation on the box the product stopped under a cut turn", () => {
  it("takes the box in place: B's Runner `ready` with its own unsent event and its provider turn still open do not refuse the stamped continuation", async () => {
    const c = await cutTurnChain();
    // The restore admits B (lost_box_stopped) for the continuation and records that for launch preparation; it adopts and saves nothing.
    await expect(admit(c)).resolves.toBeUndefined();
    // Before the repair this refused twice in a row: the Runner is not `suspended` (resumed_not_suspended), then the provider has an open turn
    // (provider_identity_incomplete). Now launch preparation takes the box as it is; the relaunched Runner fails the vanished turn itself.
    await expect(launchPreparation(c)).resolves.toBeUndefined();
    // In place: nothing restored over the box, and no fresh bootstrap claimed in its place.
    expect(c.target.runner.syncIn).not.toHaveBeenCalled();
    expect(c.execute.mock.calls.some(([request]) => request.args.includes("paperclip-runner-claim-unstarted-session"))).toBe(false);
  }, 120_000);

  it("still refuses when the box's unsent event belongs to a run that is not over (not B's leftovers)", async () => {
    const c = await cutTurnChain({ outboxRunId: "other_live_run" });
    await admit(c).catch(() => undefined);
    await expect(launchPreparation(c)).rejects.toThrow(/runner_not_settled|resumed_not_suspended/);
  }, 120_000);

  it("still refuses a provider state that names no provider thread to resume", async () => {
    const c = await cutTurnChain({ providerThread: false });
    await expect(admit(c)).resolves.toBeUndefined();
    await expect(launchPreparation(c)).rejects.toThrow(/provider_identity_incomplete/);
  }, 120_000);
});
