// test-budget:allow-standalone-db: fork-only real-Postgres case kept out of the upstream executor suite so upstream syncs merge cleanly
import { createHash, randomUUID } from "node:crypto";
import { mkdirSync, readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { mkdir, mkdtemp } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import {
  agents, companies, createDb, environmentLeases, environments, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations, startEmbeddedPostgresTestDatabase,
  type Db,
} from "@paperclipai/db";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import { remoteTerminationReceipt } from "../remote-execution-termination.js";
import { advanceLostBoxClaim, claimLostBoxCustody, readLostBoxClaim } from "./lost-box-owner.js";
import { nativeSha256 } from "./canonical.js";
import { DurablePrpControlPlane } from "../../vendor/paperclip-runner/index.js";
import { insertMigratedNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import * as warmRecovery from "./remote-warm-session-recovery.js";
import { lostBoxCustodyDirectories, verifyLostBoxCustody } from "./lost-box-custody.js";
import { REMOTE_RECOVERY_MARKER_READ_SCRIPT, REMOTE_RECOVERY_PROCESS_CHECK_SCRIPT } from "./remote-runner-recovery-diagnostics.js";

/**
 * EXECUTOR-LEVEL RED for the lost-box recovery of a cut turn (the trio's request: the transport test cannot see M1, M2 or M3, they are in the executor and in
 * remote-warm-session-recovery.ts). Run B was cut mid-turn on a reused box and the product stopped the box: B is `terminal_failure` with no result, its lease row is
 * `expired` with the product's stop receipt, its controller was the SAME server process that now serves the continuation (B's controller row is released), and its
 * persisted `nativeControllerRecovery` is non-null. The box's own state is the shape read from a real stopped box: Runner `ready` at generation 2 with
 * ONE unacknowledged event of B (`runner.reconciled`), provider lifecycle `turn_active` with a thread, the control-plane journal run.prepare, session.open and
 * turn.start completed with nothing after. The continuation H is hop 1, running on a new lease of the SAME box.
 *
 * Real Postgres for every row. The box (its process marker and its two state files) is read through a recorded-command runner, the executor suite's stub style: NOT
 * end to end (no sandbox, no runnerd, no provider). Limits it inherits from the launch-prep harness: the executor's codex driver stands in for the Pi driver (the rows stay
 * the Pi run's), and the runner transport is mocked. B's journal is the real control plane's with run.attach queued, not the prepare, open and turn.start completed a real box journal reads
 * (the inspection case passes those in). Synthetic ids only.
 *
 * Each case names the boundary it asserts. They go GREEN on the branch that settles a product-stopped owner to a genuine `suspended` under the successor's claim
 * and rotates; until then each is RED, by the named refusal:
 *   M1  executor: createRunnerdBackend's reattachment of B's box, `verifyRemoteRunnerReattachment(requireIdle)`, answers the plain
 *       `runner_state_identity_mismatch: remote_warm_session_not_idle` for B's outbox of one, before any process check;
 *   M2  remote-warm-session-recovery: the inspection that hands H the recovery of B refuses B (`warm_recovery_refused=owner_unsettled`: it wants a succeeded owner with a
 *       result, and its revalidate wants `phase === "committed"`);
 *   M3  executor: with M1 and M2 passed, the proof of the stopped box's state keeps the untouched original (custody copy, verified, named on the owner's lease row) before the reap, then builds the settling backend (the relaunch itself is the transport's).
 */
type TransportOptions = { stateDirectory?: string; prepareExternalRunnerState?: () => Promise<void>; lostBoxPredecessor?: unknown; recoveryPurpose?: string; lostBoxOwnerRunId?: string; lostBoxVanishedTurnId?: string };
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

import { createRunnerdBackend, nativeSessionCheckpointPath, persistLostBoxPreimagesFirst, scopedRunnerdStateRoot } from "./native-session-executor.js";
import { currentNativeControllerIdentity } from "./native-restart-recovery.js";

let postgres: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
beforeAll(async () => {
  postgres = await startEmbeddedPostgresTestDatabase("lost-box-recovery-executor-", { localOnly: true });
  db = createDb(postgres.connectionString);
}, 30_000);
afterAll(async () => { await db?.$client.end(); await postgres?.cleanup(); });

let previousStateDirectory: string | undefined;
beforeEach(async () => {
  previousStateDirectory = process.env.PAPERCLIP_RUNNER_STATE_DIR;
  process.env.PAPERCLIP_RUNNER_STATE_DIR = await mkdtemp(join(tmpdir(), "paperclip-lost-box-recovery-"));
  captured.transports.length = 0;
  captured.backends.length = 0;
});
afterEach(() => {
  if (previousStateDirectory === undefined) delete process.env.PAPERCLIP_RUNNER_STATE_DIR;
  else process.env.PAPERCLIP_RUNNER_STATE_DIR = previousStateDirectory;
});

const TRANSPORT_LOSS = { originalFailureCode: "notification_transport_failed", recoveryMode: "exact_checkpoint_resume", recoverable: false };
const BOX = "bx_lost_box_recovery";
const CWD = "/workspace/.paperclip-workspaces/lost-box-recovery";
const RUNNER_INSTANCE = "00000000-0000-4000-8000-00000000b0c6";
const b64 = (value: unknown) => Buffer.from(JSON.stringify(value)).toString("base64");

/** Run B (cut mid-turn, box stopped by the product) and H, the continuation on the same box, with B's real row shapes. */
/** What a held-result cut leaves, in the parts the executor reads: the filed proposal (kept journal and database), the filed reply (the Pi session file) and the fingerprint in the provider state. */
type HeldVariant = "ok" | "no_reply" | "no_database_proposal" | "no_journal_proposal" | "another_debt";
const HELD_PROPOSAL = { schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: "Done.",
  completionClaim: { contractRevision: "1", objectiveSatisfied: true, criteria: [{ criterionId: "objective", status: "satisfied", evidenceRefs: [] }], remainingWork: [] },
  evidence: [], verification: [], attentionRequests: [], artifacts: [] };
async function cutTurnChain(options: { processAlive?: boolean; held?: HeldVariant } = {}) {
  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), sessionId = randomUUID(), workspaceId = randomUUID();
  const predecessorId = randomUUID(), ownerId = randomUUID(), keptId = randomUUID();
  await db.insert(companies).values({ id: companyId, name: "Example", issuePrefix: `R${companyId.replaceAll("-", "").slice(0, 12)}` });
  await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc" } });
  await db.insert(issues).values({ id: issueId, companyId, title: "Example", assigneeAgentId: agentId });
  const [environment] = await db.insert(environments).values({ name: `Lost box recovery ${ownerId}`, driver: "sandbox" }).returning();
  const at = (second: number) => new Date(Date.UTC(2026, 8, 8, 0, 0, second));
  const current = {
    schema: "paperclip.native-execution-input.v1",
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
  const identity = { runId: ownerId, normalizedSessionId: sessionId, runnerInstanceId: RUNNER_INSTANCE, environmentLeaseId: workspaceId,
    turnId: "turn_attachment_b", itemId: "item_attachment_b" };
  const controller = await currentNativeControllerIdentity();
  // A: the committed turn before the cut one, on the same box.
  await db.insert(heartbeatRuns).values({ id: predecessorId, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native", driverKind: "pi_rpc", status: "succeeded",
    nativeSessionId: sessionId, runnerInstanceId: RUNNER_INSTANCE, createdAt: at(-60), startedAt: at(-60), finishedAt: at(-40), contextSnapshot: { issueId } });
  await db.insert(environmentLeases).values({ companyId, issueId, heartbeatRunId: predecessorId, provider: "boat", providerLeaseId: BOX, environmentId: environment!.id,
    status: "expired", createdAt: at(-50), metadata: { remoteCwd: CWD } });
  // B: failed with no result; the product stopped its box. Its persisted recovery names the checkpoint that makes its controller's lease fenced.
  const checkpoint = { backendKind: "runner", driverKind: "pi_rpc", sessionId: "provider-thread-1", providerSessionId: "provider-thread-1",
    identity: { runId: ownerId, sessionId, companyId, issueId, agentId } };
  const nativeControllerRecovery = { schema: "paperclip.native-controller-recovery.v1", snapshotSha256: nativeSha256(checkpoint),
    configDigest: `sha256:${createHash("sha256").update("config").digest("hex")}`, processConfigDigest: null,
    checkpoint: { runId: ownerId, runnerInstanceId: RUNNER_INSTANCE, normalizedSessionId: sessionId } };
  await db.insert(heartbeatRuns).values({ id: ownerId, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native", driverKind: "pi_rpc", status: "failed",
    errorCode: "native_provider_terminal_failed", nativeSessionId: sessionId, runnerInstanceId: RUNNER_INSTANCE, createdAt: at(0), startedAt: at(0), finishedAt: at(100),
    responsibleUserId: "person-a", contextSnapshot: { issueId },
    runnerProfileJson: { sessionCheckpoint: checkpoint, nativeControllerRecovery, nativeExecutionInput: ownerExecution } });
  await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: ownerId, eventType: "turn.started", seq: 1 });
  if (options.held && options.held !== "no_database_proposal") await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: ownerId, eventType: "run.result.proposed", seq: 5,
    stream: "system", level: "info", payload: { prpEvent: { eventType: "run.result.proposed", runId: ownerId, payload: HELD_PROPOSAL } } as never, sourceInstanceId: "runner-1", sourceEventId: "held-5", sourceSeq: 5 });
  await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: ownerId, eventType: "session.failed", seq: 10,
    payload: { error: { code: "notification_transport_failed", message: "Notification transport failed closed" } } });
  // B's finalization row as the product left it: terminal_failure, no result, no lease owner, the controller that ran it (this same process).
  await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: ownerId, phase: "terminal_failure", attempt: 1, resultId: null,
    failureCode: "native_provider_terminal_failed", failureDetail: TRANSPORT_LOSS, recoveryState: "blocked",
    controllerBootId: controller.bootId, controllerPid: controller.pid, controllerProcessStartedAt: controller.processStartedAt,
    controllerHostHash: controller.hostHash, leaseOwner: null, leaseExpiresAt: at(100) });
  const ownerLease = { companyId, id: randomUUID(), issueId, heartbeatRunId: ownerId, provider: "boat", providerLeaseId: BOX };
  const receipt = { ...remoteTerminationReceipt(ownerLease, { providerLeaseId: BOX, state: "stopped" })!, confirmedAt: at(101).toISOString() };
  await db.insert(environmentLeases).values({ ...ownerLease, environmentId: environment!.id, status: "expired", createdAt: at(1), updatedAt: at(1_001),
    metadata: { remoteCwd: CWD, remoteExecutionTermination: receipt } });
  // H, the continuation: running on a new lease of the SAME box.
  await db.insert(heartbeatRuns).values({ id: keptId, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native", driverKind: "pi_rpc", status: "running",
    nativeSessionId: sessionId, runnerInstanceId: RUNNER_INSTANCE, createdAt: at(1_000), responsibleUserId: null,
    contextSnapshot: { issueId, retryOfRunId: ownerId, keptSessionContinuation: true } });
  await db.update(issues).set({ executionRunId: keptId }).where(eq(issues.id, issueId));
  const keptLeaseId = randomUUID();
  await db.insert(environmentLeases).values({ id: keptLeaseId, companyId, issueId, heartbeatRunId: keptId, provider: "boat", providerLeaseId: BOX, environmentId: environment!.id,
    status: "active", createdAt: at(1_001), metadata: { remoteCwd: CWD } });
  // H's own finalization row, owned by this process (the recovery's revalidate reads it).
  await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: keptId, phase: "executing", attempt: 0, resultId: null,
    controllerBootId: controller.bootId, controllerPid: controller.pid, controllerProcessStartedAt: controller.processStartedAt,
    controllerHostHash: controller.hostHash, leaseOwner: "lease-owner-h", leaseExpiresAt: new Date(Date.now() + 600_000) });

  // The box, as read from a real stopped box: Runner `ready`, generation 2, ONE unacknowledged event of B; provider `turn_active` with a thread.
  const runnerState = {
    schema: "paperclip.runner.durable.state.v1", ...identity, lifecycle: "ready", generation: 2, reconnectCount: 3, recoverableFailure: null,
    pendingTerminalDelivery: null,
    // The three commands of the cut turn the controller sent, all answered (the cut was mid-tool, after turn.start): nothing is mid-command.
    processedCommands: { "command-prepare": { status: "completed" }, "command-open": { status: "completed" }, "command-turn": { status: "completed" } },
    lastControllerCommandSeq: 3, ackedSourceSeq: 12, nextSourceSeq: 14, backpressure: false,
    outbox: [{ sourceSeq: 13, priority: 1, eventType: "runner.reconciled", byteSize: 512,
      envelope: { kind: "event", runId: ownerId, runnerInstanceId: RUNNER_INSTANCE, normalizedSessionId: sessionId, payload: { runId: ownerId, sourceSeq: 13 } } }],
  };
  const providerState = {
    schema: "paperclip.runner.codex-provider-state.v1", lifecycle: "turn_active", providerProcessGeneration: 1,
    threadId: "provider-thread-1", providerSessionId: "provider-thread-1", activeProviderTurnId: "provider-turn-b", ambiguousTurnStartPending: false,
    config: { provider: "codex", driver: "codex_app_server" },
    // The read of the real cut box (mid-tool: the shell call was running when the process was killed; nothing pending at the bridge, nothing queued):
    toolBridge: { authorized: 71, catalogOperations: 71, pending: 0, turnClosed: false, completed: 0, settledResults: 0, settledCallIds: 0, settledCallFilter: 1 },
    pendingEvents: [], queuedEvents: [],
    ...(options.held ? { activeProviderResultFingerprint: `sha256:${"a".repeat(64)}`, activeProviderResultDisposition: "done" } : {}),
    ...(options.held === "another_debt" ? { goal: { status: "active" } } : {}),
  };
  const root = scopedRunnerdStateRoot(current as never);
  await mkdir(join(root, "control-plane"), { recursive: true, mode: 0o700 });
  // B's controller journal and its saved checkpoint, from the real control plane (as B's executor left them): the checkpoint authority the recovery reads for B.
  // The journal holds B's session as the real plane writes it (run.attach queued); a real box journal reads prepare, open and turn.start completed, which the
  // inspection case below passes in through readControlState.
  const core = new DurablePrpControlPlane({ stateDirectory: join(root, "control-plane"), expectedRunnerVersion: "0.3.0",
    expectedRunnerDigest: `sha256:${createHash("sha256").update("probe").digest("hex")}`, identity });
  let saved: unknown;
  try {
    core.setCheckpointPersistence(async value => { saved = value; });
    const template = { provider: { provider: "codex", command: "test" }, authorizedTools: {} };
    core.persistRunAttachTemplate(template);
    core.queueCommand("run.attach", template);
    await core.flushCheckpoint();
  } finally { await core.stop(); }
  // A held-result cut's saved journal holds the proposal B's controller committed (a stored PRP event frame, as the real journal does): added to the checkpoint's records.
  if (options.held && options.held !== "no_journal_proposal") {
    const checkpointRecords = (saved as { records: Map<string, string>; changedRecords?: Map<string, string> }).records;
    const cursor = JSON.parse(checkpointRecords.get("cursor")!) as { eventCount: number };
    const stored = { sourceSeq: 8, sourceEventId: "held-5", eventType: "run.result.proposed", priority: 0, deliveryCount: 1, logicalEffectCount: 1,
      envelope: { kind: "event", runId: ownerId, normalizedSessionId: sessionId, protocol: "paperclip.runner", version: 3, runnerInstanceId: RUNNER_INSTANCE, environmentLeaseId: workspaceId,
        turnId: "turn_attachment_b", itemId: "item_attachment_b", payload: { schema: "paperclip.prp.event.v1", schemaVersion: 1, eventType: "run.result.proposed", runId: ownerId, normalizedSessionId: sessionId,
          sourceSeq: 8, sourceEventId: "held-5", sourceInstanceId: RUNNER_INSTANCE, sourceKind: "runner", priority: 0, generation: 2, emittedAt: at(5).toISOString(), turnId: "turn_attachment_b", itemId: "item_attachment_b", payload: HELD_PROPOSAL } } };
    for (const map of [checkpointRecords, (saved as { changedRecords?: Map<string, string> }).changedRecords]) {
      map?.set("event:8", JSON.stringify(stored));
      map?.set("cursor", JSON.stringify({ ...cursor, eventCount: cursor.eventCount + 1 }));
    }
  }
  await db.transaction(tx => insertMigratedNativeRunnerCheckpoint(tx, { companyId, issueId, runId: ownerId }, saved as never));
  // B's process marker, as the stopped box leaves it: nonce, pid, start time, runner instance, and the start fingerprint the check compares. The check script
  // answers "process not running" (exit 45): the product stopped the box, so B's Runner is gone while its state files remain.
  const marker = ["nonce_lost_box", "4242", at(0).toISOString(), RUNNER_INSTANCE, "linux:00000000-0000-4000-8000-000000000001:123456"].join("\n") + "\n";
  // The Pi session file of the cut turn: a version-3 header and one message, the last line cut mid-write by the kill.
  const piHeld = options.held ? Buffer.from(`${[{ type: "session", version: 3, id: "provider-thread-1" },
    { type: "message", id: "u1", parentId: null, message: { role: "user", content: "Run the long command, then reply TAG-B.", timestamp: 1 } },
    ...(options.held === "no_reply" ? [] : [{ type: "message", id: "a1", parentId: "u1", message: { role: "assistant", content: [{ type: "text", text: "TAG-B" }], stopReason: "stop", timestamp: 2 }}])]
    .map(entry => JSON.stringify(entry)).join("\n")}\n`) : null;
  const piSession = piHeld ?? Buffer.from(`${JSON.stringify({ type: "session", version: 3, id: "provider-thread-1" })}\n${JSON.stringify({ type: "message", text: "hello" })}\n{"type":"message","te`);
  const piSessionSha = createHash("sha256").update(piSession).digest("hex");
  const execute = vi.fn(async (request: { command?: string; args: string[] }) => {
    const script = request.args[1] ?? "";
    // The custody and settle commands (lost-box-custody-capture.ts; the executor's reap): the box's files as a stopped box leaves them, answered from the same fixtures.
    if (request.args[2] === "paperclip-lost-box-custody") {
      const file = request.args[3] ?? "";
      const ok = (stdout: string) => ({ exitCode: 0, timedOut: false, stderr: "", stdout });
      // The Pi file in slices (tail -c +offset | head -c length): offset is 1-based.
      if (script.includes("tail -c +")) return ok(piSession.subarray(Number(request.args[4]) - 1, Number(request.args[4]) - 1 + Number(request.args[5])).toString("base64"));
      if (script.includes("head -c \"$2\" \"$1\" | base64")) return ok(Buffer.from(piSession).toString("base64"));
      if (script.includes("sha256sum | cut") && script.includes("head -c")) return ok(`${piSessionSha}\n`);
      if (script.includes("cp -p")) return ok(`${piSessionSha} ${piSession.length}\n`);
      if (script.includes("basename")) return ok("lineage-1-0.json\n");
      if (file.endsWith("runner-state.json")) return ok(b64(runnerState));
      if (file.endsWith("codex-provider-state.json")) return ok(b64(providerState));
      if (file.endsWith("runner-process.identity")) return ok(Buffer.from(marker).toString("base64"));
      if (file.includes("process-lineage/")) return ok(b64({ pid: 4242 }));
      return { exitCode: 2, timedOut: false, stderr: "", stdout: "" };
    }
    if (request.args[2] === "paperclip-runner-predecessor-reap") return { exitCode: 0, timedOut: false, stderr: "", stdout: `${JSON.stringify({ verified: true })}\n` };
    if (script === REMOTE_RECOVERY_MARKER_READ_SCRIPT) return { exitCode: 0, timedOut: false, stderr: "", stdout: marker };
    if (script.startsWith(REMOTE_RECOVERY_PROCESS_CHECK_SCRIPT)) return { exitCode: 45, timedOut: false, stderr: "", stdout: "" };
    const stdout = request.args[0] === "--build-metadata" ? JSON.stringify({
      schema: "paperclip-runner/runnerd-build-metadata/v1", binaryName: "paperclip-runnerd", packageName: "@paperclipai/paperclip-runner", binaryContractVersion: 2,
      durableSessionCapabilities: ["unlimited_runtime", "connection_lease_renewal"], prpTransportModes: ["listen_ws"],
    }) : request.args[0] === "--version" ? "codex-cli 0.170.0"
      : script.includes("base64") && script.includes("printf") ? `${b64(runnerState)}\n${b64(providerState)}\n`
      : script.includes("base64") && script.includes("runner-state.json") ? b64(runnerState)
      : script.includes("base64") ? b64(providerState) : "";
    return { exitCode: 0, timedOut: false, stderr: "", stdout };
  });
  const target = { kind: "remote" as const, transport: "sandbox" as const, providerKey: "boat", environmentId: environment!.id, leaseId: keptLeaseId, remoteCwd: CWD,
    effectiveCapabilities: { runnerWebSocketIngress: true },
    sandboxLeaseAcquisition: { outcome: "resumed" as const, providerLeaseId: BOX }, runner: { execute, syncIn: vi.fn(async () => undefined) } };
  void options;
  // The executor's first step for a keep-stamped continuation (before any restore replaces what the server holds locally): write the local preimages down.
  await persistLostBoxPreimagesFirst({ db: db as unknown as Db, execution: current as never, useRunnerd: true, runnerExecutionTarget: target as never });
  return { current, root, target, execute, identity, ownerId, keptId, companyId, issueId, agentId, runnerState, providerState, checkpoint };
}
type Chain = Awaited<ReturnType<typeof cutTurnChain>>;

import { and, eq } from "drizzle-orm";

/** What the recovery inspection would hand H for B: the shape remote-warm-session-recovery.ts returns, with B's own identity, checkpoint and execution. */
function recoveryHandedTo(c: Chain) {
  return {
    identity: c.identity as Record<string, string>, checkpoint: { ...c.checkpoint, identity: c.checkpoint.identity } as never,
    previousExecution: { ...c.current, binding: { ...c.current.binding, runId: c.ownerId } } as never, reuseProcess: false,
    lostBoxOwner: true,
    remote: { providerLeaseId: BOX, remoteCwd: CWD }, revalidate: async () => undefined, onExitedIdlePredecessor: () => undefined,
  };
}

describe("the lost-box recovery of a cut turn, driven through the executor on real rows", () => {
  // M1. The reattachment of B's box. The recovery hands H B's identity; createRunnerdBackend verifies B's box with requireIdle before anything else. B's box holds one
  // unsent event of B, so today it answers the plain not_idle error, which the exited-idle proof cannot classify (it wants a process_verification stage), so H is refused.
  it("M1: the reattachment of B's box does not refuse B's own unsent event as 'not idle' before any process check", async () => {
    const c = await cutTurnChain();
    const outcome = await createRunnerdBackend({ db: db as unknown as Db, execution: c.current as never, runnerInstanceId: RUNNER_INSTANCE, runnerIngressAuthorized: true,
      runnerExecutionTarget: c.target as never, remoteWarmRecovery: recoveryHandedTo(c) } as never).then(() => "reattached" as const, (error: Error) => error);
    process.stdout.write(`M1_OUTCOME ${outcome instanceof Error ? outcome.message.slice(0, 200) : outcome}\n`);
    if (outcome instanceof Error) expect(outcome.message).not.toMatch(/remote_warm_session_not_idle/);
  }, 120_000);

  // CONTROL (passes today): the same box with nothing unsent is not refused as 'not idle': the call goes on to the process check. It shows M1 is the outbox of one and not
  // the harness: the verification really runs on B's identity through the executor.
  it("control: with an empty outbox the same reattachment gets past the idle pre-check", async () => {
    const c = await cutTurnChain();
    (c.runnerState as { outbox: unknown[] }).outbox = [];
    (c.runnerState as { nextSourceSeq: number }).nextSourceSeq = 13;
    const outcome = await createRunnerdBackend({ db: db as unknown as Db, execution: c.current as never, runnerInstanceId: RUNNER_INSTANCE, runnerIngressAuthorized: true,
      runnerExecutionTarget: c.target as never, remoteWarmRecovery: recoveryHandedTo(c) } as never).then(() => "reattached" as const, (error: Error) => error);
    process.stdout.write(`CONTROL_OUTCOME ${outcome instanceof Error ? outcome.message.slice(0, 200) : outcome} recovery=${JSON.stringify((outcome as { remoteRunnerRecovery?: unknown }).remoteRunnerRecovery ?? null).slice(0, 300)}\n`);
    if (outcome instanceof Error) expect(outcome.message).not.toMatch(/remote_warm_session_not_idle/);
  }, 120_000);

  // M2. The inspection that produces that recovery. For B (failed, no result, its stop receipt, its controller fenced by the persisted recovery) it must hand H a
  // recovery; today it denies B as an unsettled owner: it wants a succeeded owner with a result.
  it("M2: the recovery inspection admits B (a failed owner with no result whose box the product stopped) instead of 'owner_unsettled'", async () => {
    const c = await cutTurnChain();
    const inspect = (warmRecovery as Record<string, unknown>).inspectLostBoxWarmSessionRecovery ?? warmRecovery.inspectRemoteWarmSessionRecovery;
    const outcome = await (inspect as typeof warmRecovery.inspectRemoteWarmSessionRecovery)({
      db: db as unknown as Db, execution: c.current as never, target: c.target as never, identity: c.identity,
      readControlState: () => JSON.parse(JSON.stringify({ schema: "paperclip.runner.durable.control-plane-state.v1", identity: c.identity,
        commands: [{ type: "run.prepare", status: "completed" }, { type: "session.open", status: "completed" }, { type: "turn.start", status: "completed" }],
        committedEvents: [] })),
      matchesExecution: () => true,
      loadCheckpoint: () => ({ ...c.checkpoint, driverKind: "codex_app_server", identity: c.checkpoint.identity, pendingRuntimeRequests: [] }) as never,
      canReuseProcess: () => false,
      lostBoxKeptRunId: c.current.binding.runId,
    }).then(recovery => recovery, (error: Error) => error);
    process.stdout.write(`M2_OUTCOME ${outcome instanceof Error ? outcome.message.slice(0, 220) : outcome === null ? "null" : "recovery"}\n`);
    expect(outcome).not.toBeInstanceOf(Error);
    expect(outcome).not.toBeNull();
    // And its own revalidate, run for H, does not deny B for not being `committed`.
    await expect((outcome as { revalidate: (owner: string) => Promise<void> }).revalidate("lease-owner-h")).resolves.toBeUndefined();
  }, 120_000);

  // M3. With the box reattached, the executor proves the stopped box's state, keeps the untouched original of its files BEFORE the reap, reaps the dead writer's lineage, and builds
  // the backend that settles the owner. The settle itself (the relaunch, suspend and save) is the transport's and the runner's: the backend here is the harness's stand-in, so this
  // case stops at what the executor owns: the custody copy exists and verifies, the owner's lease row names it, the Pi session was copied and the lineage reaped in that order, and
  // nothing else was sent to the box (no start, no kill) before it. Today it is refused at M1.
  it("M3: the executor keeps the stopped box's original before the reap and builds the settling backend", async () => {
    const c = await cutTurnChain();
    const logs: string[] = [];
    let kept: { directory: string } | undefined;
    const backend = await createRunnerdBackend({ db: db as unknown as Db, execution: c.current as never, runnerInstanceId: RUNNER_INSTANCE, runnerIngressAuthorized: true,
      runnerExecutionTarget: c.target as never, remoteWarmRecovery: { ...recoveryHandedTo(c), onLostBoxCustody: (capture: { directory: string }) => { kept = capture; } },
      onLog: async (_stream: string, line: string) => { logs.push(line); } } as never).catch((error: Error) => {
      process.stdout.write(`M3_LOGS ${logs.join("|").slice(0, 600)}\nM3_ERROR ${error.message.slice(0, 200)}\n`); throw error;
    });
    expect(backend).toBeDefined();
    expect(kept, "the original was kept").toBeDefined();
    expect(verifyLostBoxCustody(kept!.directory)).toMatchObject({ ok: true });
    const sent = c.execute.mock.calls.map(call => (call[0] as { args: string[] }).args);
    const label = (args: string[]) => args[2] ?? args[0] ?? "";
    const copyAt = sent.findIndex(args => label(args) === "paperclip-lost-box-custody" && (args[1] ?? "").includes("cp -p"));
    const reapAt = sent.findIndex(args => label(args) === "paperclip-runner-predecessor-reap");
    expect(copyAt, "the Pi session was copied").toBeGreaterThanOrEqual(0);
    expect(reapAt, "the lineage was reaped").toBeGreaterThan(copyAt);
    const [lease] = await db.select().from(environmentLeases).where(and(eq(environmentLeases.heartbeatRunId, c.ownerId), eq(environmentLeases.providerLeaseId, BOX)));
    expect((lease!.metadata as { lostBoxCustody?: unknown }).lostBoxCustody).toMatchObject({ objectStore: false });
    expect(logs.join("\n")).toContain("Kept the untouched original of the stopped box's session");
  }, 120_000);

  // The cut owner's controller queued a stop after its transport died: the executor proves from the BOX's own processed commands that it never arrived. A command the box already
  // holds was delivered (and may have run), so the settle is refused before anything is copied, reaped or sent.
  it("refuses, before anything else is sent to the box, when a trailing maintenance command of the owner's journal was delivered to the box", async () => {
    const c = await cutTurnChain();
    const logs: string[] = [];
    const backend = createRunnerdBackend({ db: db as unknown as Db, execution: c.current as never, runnerInstanceId: RUNNER_INSTANCE, runnerIngressAuthorized: true,
      runnerExecutionTarget: c.target as never, remoteWarmRecovery: { ...recoveryHandedTo(c), lostBoxTrailingCommandIds: ["command-turn"] },
      onLog: async (_stream: string, line: string) => { logs.push(line); } } as never);
    // The refusal is logged, and the ordinary path then answers as it does for a box it cannot account for.
    await expect(backend).rejects.toThrow();
    expect(logs.join("\n")).toContain("lost_box_trailing_command_delivered");
    const sent = c.execute.mock.calls.map(call => (call[0] as { args: string[] }).args[2] ?? "");
    expect(sent).not.toContain("paperclip-runner-predecessor-reap");
  }, 120_000);

  // The never-OK guard: the backend that answers after the settle is told the owner's run and the turn its cut left open, and the transport it builds is given both (the real
  // transport refuses an event of that run or that turn before the answering run's own first turn). A backend built without it gives its transport none.
  it("hands the predecessor guard on to the transport the answering backend builds", async () => {
    const c = await cutTurnChain();
    const transportOf = async (extra: Record<string, unknown>) => {
      await createRunnerdBackend({ db: db as unknown as Db, execution: c.current as never, runnerInstanceId: RUNNER_INSTANCE, runnerIngressAuthorized: true,
        runnerExecutionTarget: c.target as never, onLog: async () => undefined, ...extra } as never);
      captured.backends.at(-1)!.codexTransportFactory!();
      return captured.transports.at(-1) as TransportOptions & { lostBoxPredecessor?: unknown };
    };
    expect((await transportOf({ lostBoxPredecessor: { runId: c.ownerId, providerTurnId: "provider-turn-b" } })).lostBoxPredecessor).toEqual({ runId: c.ownerId, providerTurnId: "provider-turn-b" });
    expect((await transportOf({})).lostBoxPredecessor).toBeUndefined();
  }, 120_000);

  // What the server held locally before the warm restore replaced it is part of the original: written down FIRST (the executor's first step), kept whatever happens next.
  describe("the local preimages", () => {
    const replaceLocalFiles = (c: Awaited<ReturnType<typeof cutTurnChain>>) => {
      const root = scopedRunnerdStateRoot(c.current as never);
      writeFileSync(resolve(root, "control-plane", "control-plane-state.json"), '{"replaced":"by the warm restore"}');
      writeFileSync(nativeSessionCheckpointPath(c.current as never), '{"replaced":"supervisor"}');
    };
    const custodyOf = (c: Awaited<ReturnType<typeof cutTurnChain>>) => lostBoxCustodyDirectories(scopedRunnerdStateRoot(c.current as never), c.keptId);
    it("are persisted before the first replacement and found, unchanged, after it, on the capture and on a refusal", async () => {
      const c = await cutTurnChain();
      const root = scopedRunnerdStateRoot(c.current as never);
      const original = readFileSync(resolve(root, "control-plane", "control-plane-state.json"), "utf8");
      const [persisted] = custodyOf(c);
      expect(persisted).toBeDefined();
      expect(verifyLostBoxCustody(persisted!)).toMatchObject({ ok: true });
      expect(readFileSync(resolve(persisted!, "preimage-control-plane-state.json"), "utf8")).toBe(original);
      // the warm restore replaces both; the persisted copy is the original
      replaceLocalFiles(c);
      let kept: { directory: string } | undefined;
      await createRunnerdBackend({ db: db as unknown as Db, execution: c.current as never, runnerInstanceId: RUNNER_INSTANCE, runnerIngressAuthorized: true,
        runnerExecutionTarget: c.target as never, remoteWarmRecovery: { ...recoveryHandedTo(c), onLostBoxCustody: (capture: { directory: string }) => { kept = capture; } }, onLog: async () => undefined } as never);
      expect(readFileSync(resolve(kept!.directory, "preimage-control-plane-state.json"), "utf8")).toBe(original);
      expect(verifyLostBoxCustody(kept!.directory)).toMatchObject({ ok: true });
    }, 120_000);
    it("survive a restart: a second start writes no second copy from files that are already replaced, and a refusal keeps them", async () => {
      const c = await cutTurnChain();
      const original = readFileSync(resolve(custodyOf(c)[0]!, "preimage-control-plane-state.json"), "utf8");
      replaceLocalFiles(c);
      const second = await persistLostBoxPreimagesFirst({ db: db as unknown as Db, execution: c.current as never, useRunnerd: true, runnerExecutionTarget: c.target as never });
      expect(second).toMatchObject({ reused: true });
      expect(custodyOf(c)).toHaveLength(1);
      // a refusal (the checkpoint is not the box's) leaves the persisted original where it was
      const logs: string[] = [];
      await createRunnerdBackend({ db: db as unknown as Db, execution: c.current as never, runnerInstanceId: RUNNER_INSTANCE, runnerIngressAuthorized: true, runnerExecutionTarget: c.target as never,
        lostBoxSettle: { ownerRunId: c.ownerId, eventsFile: resolve(scopedRunnerdStateRoot(c.current as never), "lost-box-custody", `events-${c.ownerId}.jsonl`) },
        remoteWarmRecovery: { ...recoveryHandedTo(c), checkpoint: { ...c.checkpoint, providerSessionId: "another-session" } }, onLog: async (_s: string, line: string) => { logs.push(line); } } as never).catch(() => undefined);
      expect(logs.join("\n")).toContain("lost_box_checkpoint_not_the_boxes");
      expect(readFileSync(resolve(custodyOf(c)[0]!, "preimage-control-plane-state.json"), "utf8")).toBe(original);
    }, 120_000);
    it("are written for a keep-stamped continuation only, and a failed row read stops the start instead of being suppressed", async () => {
      const c = await cutTurnChain();
      const plain = { ...c.current, binding: { ...c.current.binding, runId: randomUUID() } };
      expect(await persistLostBoxPreimagesFirst({ db: db as unknown as Db, execution: plain as never, useRunnerd: true, runnerExecutionTarget: c.target as never })).toBeNull();
      expect(await persistLostBoxPreimagesFirst({ db: db as unknown as Db, execution: c.current as never, useRunnerd: false, runnerExecutionTarget: c.target as never })).toBeNull();
      const broken = { select: () => { throw new Error("database unavailable"); } };
      await expect(persistLostBoxPreimagesFirst({ db: broken as unknown as Db, execution: c.current as never, useRunnerd: true, runnerExecutionTarget: c.target as never })).rejects.toThrow("database unavailable");
    }, 120_000);
    it("refuse the settle before anything is copied when a continuation reaches the capture without them", async () => {
      const c = await cutTurnChain();
      rmSync(custodyOf(c)[0]!, { recursive: true, force: true });
      const logs: string[] = [];
      await createRunnerdBackend({ db: db as unknown as Db, execution: c.current as never, runnerInstanceId: RUNNER_INSTANCE, runnerIngressAuthorized: true, runnerExecutionTarget: c.target as never,
        remoteWarmRecovery: { ...recoveryHandedTo(c) }, onLog: async (_s: string, line: string) => { logs.push(line); } } as never).catch(() => undefined);
      expect(logs.join("\n")).toContain("lost_box_preimages_missing");
      // and it leaves NO claim behind that only this run could settle
      const [lease] = await db.select().from(environmentLeases).where(and(eq(environmentLeases.heartbeatRunId, c.ownerId), eq(environmentLeases.providerLeaseId, BOX)));
      expect(await readLostBoxClaim(db as never, { companyId: c.companyId, leaseId: lease!.id })).toEqual({ claimedBy: null, state: null });
      expect(c.execute.mock.calls.map(call => (call[0] as { args: string[] }).args[2] ?? "")).not.toContain("paperclip-lost-box-custody");
    }, 120_000);
  });

  // The attempt is shared across servers: a claim of another settler refuses this one before anything is read from or written to the box, and a dispatched settle that never saved holds.
  it.each([
    ["claimed by another settler", "claimed", /lost_box_custody_claimed_elsewhere/, true],
    ["launch begun (the intent is committed) and never saved", "dispatch_intent", /lost_box_settle_incomplete/, false],
    ["dispatched and never saved", "dispatch_consumed", /lost_box_settle_incomplete/, false],
  ] as Array<[string, "claimed" | "dispatch_intent" | "dispatch_consumed", RegExp, boolean]>)("refuses a settle whose owner's attempt is %s, before anything is sent to the box", async (_name, state, reason, logged) => {
    const c = await cutTurnChain();
    const [lease] = await db.select().from(environmentLeases).where(and(eq(environmentLeases.heartbeatRunId, c.ownerId), eq(environmentLeases.providerLeaseId, BOX)));
    const other = randomUUID();
    const claim = { companyId: c.companyId, leaseId: lease!.id, settlerRunId: other };
    expect(await claimLostBoxCustody(db as never, claim)).toBe(true);
    if (state !== "claimed") {
      expect(await advanceLostBoxClaim(db as never, { ...claim, from: "claimed", to: "copied" })).toBe(true);
      expect(await advanceLostBoxClaim(db as never, { ...claim, from: "copied", to: "dispatch_intent" })).toBe(true);
      if (state === "dispatch_consumed") expect(await advanceLostBoxClaim(db as never, { ...claim, from: "dispatch_intent", to: "dispatch_consumed" })).toBe(true);
    }
    const logs: string[] = [];
    await expect(createRunnerdBackend({ db: db as unknown as Db, execution: c.current as never, runnerInstanceId: RUNNER_INSTANCE, runnerIngressAuthorized: true,
      runnerExecutionTarget: c.target as never, remoteWarmRecovery: { ...recoveryHandedTo(c) }, onLog: async (_stream: string, line: string) => { logs.push(line); } } as never)).rejects.toThrow();
    expect(logs.join("\n") + (logged ? "" : "")).toMatch(logged ? reason : /./);
    const sent = c.execute.mock.calls.map(call => (call[0] as { args: string[] }).args[2] ?? "");
    expect(sent).not.toContain("paperclip-lost-box-custody");
    expect(sent).not.toContain("paperclip-runner-predecessor-reap");
  }, 120_000);

  // The sink and the settle transport name the SAME vanished turn: the one the box's provider state shows open (the debt check requires it), read before the relaunch.
  it("names the box's open provider turn to the settle transport", async () => {
    const c = await cutTurnChain();
    await createRunnerdBackend({ db: db as unknown as Db, execution: c.current as never, runnerInstanceId: RUNNER_INSTANCE, runnerIngressAuthorized: true,
      runnerExecutionTarget: c.target as never, remoteWarmRecovery: { ...recoveryHandedTo(c) }, onLog: async () => undefined,
      lostBoxSettle: { ownerRunId: c.ownerId, eventsFile: resolve(scopedRunnerdStateRoot(c.current as never), "lost-box-custody", `events-${c.ownerId}.jsonl`) } } as never);
    captured.backends.at(-1)!.codexTransportFactory!();
    expect(captured.transports.at(-1)).toMatchObject({ recoveryPurpose: "settle_only", lostBoxOwnerRunId: c.ownerId, lostBoxVanishedTurnId: "provider-turn-b" });
  }, 120_000);

  // A HELD RESULT (the cut turn filed its result before the cut): proven on the kept original BEFORE the relaunch, or refused with the original kept and the ordinary recovery running.
  describe("a held-result cut", () => {
    const build = async (c: Awaited<ReturnType<typeof cutTurnChain>>, extra: Record<string, unknown> = {}) => {
      const logs: string[] = [];
      let proof: unknown;
      const settle = { ownerRunId: c.ownerId, eventsFile: resolve(scopedRunnerdStateRoot(c.current as never), "lost-box-custody", `events-${c.ownerId}.jsonl`) } as { ownerRunId: string; eventsFile: string; heldResult?: { proposalDisposition: string } };
      const outcome = await createRunnerdBackend({ db: db as unknown as Db, execution: c.current as never, runnerInstanceId: RUNNER_INSTANCE, runnerIngressAuthorized: true,
        runnerExecutionTarget: c.target as never, lostBoxSettle: settle, remoteWarmRecovery: { ...recoveryHandedTo(c), onLostBoxHeldResult: (value: unknown) => { proof = value; } },
        onLog: async (_stream: string, line: string) => { logs.push(line); }, ...extra } as never).then(() => "built", (error: Error) => error.message);
      const sent = c.execute.mock.calls.map(call => (call[0] as { args: string[] }).args[2] ?? "");
      return { outcome, logs: logs.join("\n"), sent, proof, settle };
    };
    it("is let through, proven (the proposal in the kept journal and the database, the reply in the kept Pi file) and named to the settle and its transport", async () => {
      const c = await cutTurnChain({ held: "ok" });
      const r = await build(c);
      expect(r.outcome, r.logs).toBe("built");
      expect(r.proof).toMatchObject({ ok: true, proposal: { summary: "Done." }, reply: { text: "TAG-B", entryId: "a1" } });
      expect(r.settle.heldResult).toEqual({ proposalDisposition: "done" });
      captured.backends.at(-1)!.codexTransportFactory!();
      expect(captured.transports.at(-1)).toMatchObject({ recoveryPurpose: "settle_only", lostBoxHeldResult: { proposalDisposition: "done" } });
    }, 120_000);
    it.each([
      ["the filed reply is not in the kept Pi file", "no_reply", "lost_box_held_result_held_reply_pi_session_last_message_is_not_an_assistant_reply"],
      ["the database holds no filed proposal", "no_database_proposal", "lost_box_held_result_held_proposal_not_in_run_events"],
      ["the kept journal holds no filed proposal", "no_journal_proposal", "lost_box_held_result_held_proposal_not_in_journal"],
    ] as Array<[string, HeldVariant, string]>)("refuses when %s: the original is kept, nothing is relaunched, the settle is not told of a held result", async (_name, held, reason) => {
      const c = await cutTurnChain({ held });
      const r = await build(c);
      expect(r.logs).toContain(reason);
      expect(r.sent).toContain("paperclip-lost-box-custody");
      expect(r.sent).not.toContain("paperclip-runner-predecessor-reap");
      expect(r.settle.heldResult).toBeUndefined();
      expect(r.proof).toBeUndefined();
    }, 120_000);
    it("refuses before anything is copied when a held result comes with another debt", async () => {
      const c = await cutTurnChain({ held: "another_debt" });
      const r = await build(c);
      expect(r.logs).toContain("lost_box_work_debt_active_goal");
      expect(r.sent).not.toContain("paperclip-lost-box-custody");
      expect(r.settle.heldResult).toBeUndefined();
    }, 120_000);
  });
});
