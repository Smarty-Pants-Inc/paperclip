// Fork guards moved out of the upstream test file native-session-executor.test.ts
// (which stays byte for byte upstream): the fork's own cases and the fork's
// versions of upstream cases it changed. Mocks and helpers are copied from that file.
import { setHostProcessRestriction } from "@paperclipai/adapter-utils/host-process-policy";
import { sandboxRestartMetadata } from "../sandbox-snapshot-restore.js";
import { PROVIDER_PACK_COMPATIBILITY, type NativeSession } from "../../vendor/paperclip-runner/index.js";
import { startRecoveryPostgres } from "../../__tests__/helpers/recovery-postgres.js";
import { readNativeSupervisorBusyError } from "./native-supervisor-busy-diagnostics.js";
import { currentControllerProcess } from "../controller-process-identity.js";
import { activeNativeExecutionRunIds } from "./native-active-runs.js";
import { onRetainedNativeSessionCleanupRelease } from "../retained-native-session-cleanup-notifications.js";
import { readIdleLocalWork, markIdleStartupComplete, markIdleIngressTracked } from "../idle-local-work.js";
import * as runnerCheckpoint from "./native-runner-checkpoint.js";
import * as harnessStorage from "./native-harness-backup-storage.js";
import * as stagedAttachmentRecovery from "./native-staged-attachment-recovery.js";
import * as controllerRecovery from "./native-controller-recovery.js";
import * as nativeSshCommandRunner from "./native-ssh-command-runner.js";
import * as adapterSsh from "@paperclipai/adapter-utils/ssh";
import * as ownerProof from "../owner-proof.js";
import { isSettledRemoteWarmControlState } from "./remote-warm-session-recovery.js";
import * as remoteWarmRecoveryRuntime from "./remote-warm-session-recovery.js";
import * as pluginTaskOwnership from "../plugin-task-ownership.js";
import { createReusableLeaseHandoff } from "../environment-lease-handoff.js";
import { DurablePrpControlPlane, dispatchToolCallback } from "../../vendor/paperclip-runner/index.js";
import * as environmentTaskRuntime from "../environment-task-runtime.js";
import * as pluginCredentialWriteback from "../plugin-task-credential-writeback.js";
import * as pluginTaskRuntime from "./plugin-runner-task.js";
import * as completionFeedback from "./native-completion-feedback.js";
import { environmentTaskOperationSchema } from "@paperclipai/plugin-sdk";
import { trace } from "@opentelemetry/api";
import { InMemorySpanExporter, SimpleSpanProcessor, TracerProvider } from "@opentelemetry/sdk-trace";
import { configuredEnvironment, configuredEnvironmentProjection } from "../../vendor/paperclip-runner/index.js";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, onTestFinished, vi } from "vitest";
import { beginRunStartupStages, finishRunStartupStages, getRunStartupStage } from "../run-startup-stage.js";
import { TOOL_CALL_LOOP_REFUSAL_LIMIT, ToolCallLoopError, toolCallLoopContinuationKey } from "./repeated-tool-failure-guard.js";
import { enableReattachPhase, isReattachPhaseActive, joinReattachPhase, onReattachPhaseEnd, resetReattachPhaseForTests, type ReattachPhaseSummary } from "../heartbeat/run-admission.js";
import { createSystemRecovery, failSystemRecovery, reserveSystemRecoveryAttempt, SystemRecoveryFailure } from "../system-recovery-state.js";
import { registerRunStartHandover } from "../run-start-handover.js";
import { ConfigurationSupersededFailure } from "../heartbeat/execution-configuration-fence.js";
import { closeSync, mkdirSync, openSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { once } from "node:events";
import { PgDialect } from "drizzle-orm/pg-core";
import { eq, type SQL } from "drizzle-orm";
import {
  access,
  chmod,
  cp,
  lstat,
  link,
  mkdir,
  mkdtemp,
  open,
  readdir,
  realpath,
  readFile,
  rename,
  rm,
  symlink,
  truncate,
  writeFile,
} from "node:fs/promises";
import { execFile, execFileSync, spawn, spawnSync } from "node:child_process";
import { tmpdir } from "node:os";
import { inspect } from "node:util";
import { basename, dirname, join, posix, relative } from "node:path";
import { resolvePaperclipInstanceRoot } from "../../home-paths.js";
import { activityLog, agents, authUsers, companies, createDb, agentWakeupRequests, issueComments, budgetReservations, heartbeatRuns, environmentLeases, executionWorkspaces, heartbeatRunEvents, issueThreadInteractions, issues, nativeRunFinalizations, nativeRunResults, type Db } from "@paperclipai/db";
import {
  canonicalNativeRuntimeContextDigest,
  CURSOR_DISTRIBUTION_PINS,
  KIMI_DISTRIBUTION_CLOSURE_SHA256,
  QUALIFIED_ACPX_PROFILES,
  acpxRuntimeSessionDirectoryName,
  resolveAcpxRuntimeRoot,
  createPrpSemanticToolInputEnvelope,
  createPrpSemanticToolResultEnvelope,
  validatePrpStructuredRunResult,
  validatePrpEvent,
  parseNativeExecutionInput,
  executeNativeSession,
  type NativeExecutionInputV1,
  type NativeExecutionInputV3,
  type NativeExecutionInput,
  type PrpEvent,
  type PrpStructuredRunResult,
} from "@paperclipai/paperclip-runner";
import { HttpError } from "../../errors.js";
import { existsSync } from "node:fs";
import { createHash, generateKeyPairSync, randomUUID } from "node:crypto";
import { createServer as createNetServer } from "node:net";
import { DatabaseSync } from "node:sqlite";
import { nativeSha256 } from "./canonical.js";
import { resolveRemoteProviderPackAuthority } from "./remote-provider-pack-authority.js";
import { REMOTE_RECOVERY_PROCESS_CHECK_SCRIPT, RemoteRunnerRecoveryError, readRemoteRunnerRecoveryError } from "./remote-runner-recovery-diagnostics.js";
import { REMOTE_RUNNER_RECONNECT_GRACE_MS } from "./native-runner-recovery-contract.js";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { AgentDirectoryOperationBusyError, agentDirectoryWorkingCopyService } from "../agent-directory-working-copies.js";
import { probeAgentDirectory } from "../agent-directory-probe.js";
import { AGENT_FILES_CONTRACT } from "../agent-file-store.js";
import { captureDirectorySnapshot, directorySnapshotSha256, serializeDirectorySnapshot } from "@paperclipai/adapter-utils/workspace-restore-merge";
import { agentInstructionWorkingCopies } from "@paperclipai/db";
import * as noLaunchProofModule from "./native-maintenance-no-launch.js";
import { requiresExecutionReconciliation } from "@paperclipai/shared";
import {
  NativeSessionCleanupQuarantinedError,
  NativeSessionCloseUnrecoverableError,
  NativeProviderSideEffectPendingError,
  NativeProviderStateIncompatibleError,
  NativeProviderTerminalFailure,
  NativeGovernedWaitSettlementPendingError,
  NativeSessionProtocolIntegrityError,
} from "../../vendor/paperclip-runner/index.js";
import * as issueServiceModule from "../issues.js";
import * as runEventWriter from "../heartbeat-run-events.js";
import { NativePermissionDeclinedError } from "./native-permission-decline.js";
import { NativeExecutionContext } from "./native-execution-context.js";
import { resolvePaperclipRunnerNativeProviderInput } from "./provider-profile.js";
import {
  createNativeHarnessBackupStamp,
  verifyNativeHarnessBackupStamp,
} from "./native-harness-backup-stamp.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import { prepareIsolatedCodexHome } from "../../vendor/paperclip-runner/testing.js";
import { nativeToolContractFingerprintForTarget } from "./native-session-resume.js";
import { forwardRemoteMcpRequest } from "./remote-mcp-relay.js";
import { createCapabilityRunnerdProviderEnvironment } from "@paperclipai/paperclip-runner/live";
import * as nativeSessionResume from "./native-session-resume.js";
import * as nativeLeaseRenewal from "./native-execution-lease.js";
import * as retainedPackSource from "./retained-provider-pack-source.js";
import { buildNativeHeartbeatPreparationSpans, createNativeRunTrace } from "./native-run-trace.js";
import { NativeRunnerOwnershipUnverifiedError } from "./native-runner-ownership.js";
import type { AdapterRuntimeEvent } from "../../adapters/index.js";
import type { AdapterUsageCheckpoint } from "@paperclipai/adapter-utils";
import { acknowledgedNativeStopExecutionHasStopped, isAcknowledgedNativeStop } from "../acknowledged-native-stop.js";
import { admittedNativeProviderPack, nativeProviderPackAdmissionPending, rememberAdmittedNativeProviderPack } from "./native-provider-pack-admission.js";
import { canonicalProviderPackJson } from "./remote-provider-pack-verification.js";
import * as providerPackAdmission from "./native-provider-pack-admission.js";
import * as providerArtifactStorage from "./native-provider-artifacts.js";
import * as providerArtifactCapture from "./native-provider-artifact-capture.js";
import * as nativeCredentialWriteback from "./native-credential-writeback.js";
import * as nativeCredentialEvents from "./native-credential-updates.js";
import * as nativeCredentialStores from "./native-credential-store.js";
import * as antigravityRelease from "./antigravity-release.js";
import { ANTIGRAVITY_PATCHED_CLOSURE_SHA256 } from "./remote-provider-pack.js";
import * as managedCredentialWriteback from "../managed-ai-credential-writeback.js";
import { completeManagedNativeCredentialTurn } from "./managed-native-credentials.js";
import * as nativeExecutionDriver from "./native-runner-execution-driver.js";

vi.mock("node:fs", async (importOriginal) => {
  const actual = await importOriginal<typeof import("node:fs")>();
  return { ...actual, closeSync: vi.fn(actual.closeSync), openSync: vi.fn(actual.openSync), readFileSync: vi.fn(actual.readFileSync), renameSync: vi.fn(actual.renameSync), writeFileSync: vi.fn(actual.writeFileSync) };
});

const distributions = JSON.parse(readFileSync(new URL("../../../../packages/paperclip-runner/antigravity-distributions.json", import.meta.url), "utf8"));

const usageRecorder = vi.hoisted(() => ({
  create: vi.fn<typeof import("../usage-receipts.js")["createRunUsageRecorder"]>(),
  capture: vi.fn<(receipt: AdapterUsageCheckpoint) => Promise<AdapterUsageCheckpoint>>(),
}));
vi.mock("../usage-receipts.js", async (importOriginal) => ({
  ...await importOriginal<typeof import("../usage-receipts.js")>(),
  createRunUsageRecorder: usageRecorder.create,
}));

const wakeAnchor = vi.hoisted(() => ({ read: vi.fn(async (_db: unknown, _runId: string): Promise<number | null> => null) }));
vi.mock("./native-run-wake-anchor.js", () => ({ readNativeRunWakeRequestedAtMs: wakeAnchor.read }));

vi.mock("./native-usage-delivery.js", () => ({
  createNativeUsageDelivery: vi.fn(async () => ({ capture: async () => undefined })),
}));

const githubAccess = vi.hoisted(() => ({
  activate: vi.fn((_binding: { runId: string }) => vi.fn()),
  stop: vi.fn(async () => undefined),
  create: vi.fn(),
}));
vi.mock("./native-github-access.js", () => ({
  createNativeGitHubAccess: githubAccess.create,
}));

type BackendFactoryOptions = {
  runnerInstanceId?: string;
  acpxRuntimeDirectory?: string;
  workingDirectoryAuthority?: "local_filesystem" | "remote_runner" | "runner_prepared_launch";
  codexTransportFactory?: (recoveryContext?: {
    persistedSession?: {
      driverSessionId: string;
      providerSessionId?: string | null;
      activeTurnId?: string | null;
    };
  }) => unknown;
  dynamicToolHandler?: (call: unknown) => Promise<unknown>;
  acpxDynamicToolHandler?: (call: unknown) => Promise<unknown>;
  dynamicTools?: unknown[];
  completionFeedback?: (result: Parameters<typeof completionFeedback.nativeCompletionFeedback>[2]) => Promise<string>;
  onSpawn?: (meta: {
    pid: number;
    processGroupId: number | null;
    startedAt: string;
  }) => Promise<void>;
};

type RunnerTransportOptions = {
  deferRemoteSkills?: boolean;
  inheritControllerNetworkSettings?: boolean;
  authorityRunId?: string;
  onAccountingEvent?: (event: PrpEvent) => Promise<void>;
  onCredentialsUpdated?: (event: PrpEvent) => Promise<void>;
  onRecoveryAccountingEvent?: (event: PrpEvent, identity: import("../../vendor/paperclip-runner/index.js").DurableRecoveryIdentity) => Promise<void>;
  environment?: NodeJS.ProcessEnv;
  acpxRuntimeDirectory?: string;
  adoptExistingRunner?: { pid: number; isAlive: () => Promise<boolean> | boolean };
  stateDirectory?: string;
  runnerBinary?: string;
  prpIdentity?: {
    runnerInstanceId: string;
    environmentLeaseId: string;
    runId: string;
  };
  provider?: "cursor_cloud" | "codex" | "opencode" | "acpx";
  cursorCloud?: Extract<NativeExecutionInput["provider"], { kind: "cursor_cloud" }>["cursorCloud"];
  lifecyclePolicy?: NativeExecutionInput["session"]["lifecyclePolicy"];
  opencodePermissionMode?: "allow" | "ask" | "deny";
  acpxAgent?: "claude" | "codex";
  acpxPermissionMode?: "approve-all" | "approve-paperclip" | "approve-reads" | "deny-all";
  resumeActiveTurnId?: string | null;
  resumeProviderSession?: {
    driverSessionId: string;
    providerSessionId?: string | null;
    activeTurnId?: string | null;
  };
  archiveExternalRunnerState?: (input: {
    archiveKey: string;
    priorIdentity: {
      runnerInstanceId: string;
      environmentLeaseId: string;
      runId: string;
      normalizedSessionId: string;
      turnId: string;
      itemId: string;
    };
  }) => Promise<Record<string, unknown>>;
};

const durableControlPlaneState = (identity: Record<string, unknown>) => ({
  schema: "paperclip.runner.durable.control-plane-state.v1",
  identity,
});
const durableRunnerState = (
  identity: Record<string, unknown>,
  lifecycle: string,
) => ({
  schema: "paperclip.runner.durable.state.v1",
  ...identity,
  lifecycle,
});

const antigravityPack = vi.hoisted(() => ({ released: false, linuxClosure: "b".repeat(64) }));
vi.mock("./remote-provider-pack.js", async importOriginal => {
  const original = await importOriginal<typeof import("./remote-provider-pack.js")>();
  // The Linux patched closure is pinned by the image agent; this fixture stands in for it.
  return { ...original, ANTIGRAVITY_PATCHED_CLOSURE_SHA256: new Proxy({}, {
    get: (_target, key) => key === "linux-x64" ? antigravityPack.linuxClosure : original.ANTIGRAVITY_PATCHED_CLOSURE_SHA256[key as string],
  }) };
});
const state = vi.hoisted(() => ({
  localRuntimeApiUrl: vi.fn(() => "http://127.0.0.1:43219"),
  createAssignedMcpTools: vi.fn(),
  execute: vi.fn(),
  cleanup: vi.fn(),
  retireCleanup: vi.fn(),
  maintenanceIdle: vi.fn(() => true),
  drainMaintenance: vi.fn(async (): Promise<void> => undefined),
  createTransport: vi.fn((_options: RunnerTransportOptions) => ({
    transport: {},
  })),
  createBackend: vi.fn(
    (_input: NativeExecutionInputV1, _options: BackendFactoryOptions) => ({
      kind: "test",
    }),
  ),
  cancel: vi.fn(),
  copyBackCodexAuth: vi.fn(async () => "kept-host"),
  toolAuthorityDefinitions: vi.fn(
    async (_binding: Record<string, unknown>) => [],
  ),
  toolAuthorityExecute: vi.fn(),
  persistActivity: vi.fn(async (_db: unknown, input: { action: string }) => ({
    activity: {
      id:
        input.action === "native.cancellation_intent_recorded"
          ? "native-cancellation-audit"
          : "native-cancellation-ack-audit",
    },
    publication: {
      companyId: "company",
      payload: { action: input.action },
      pluginEvent: null,
    },
  })),
  publishActivity: vi.fn(),
  upsertRecoveryAction: vi.fn(async () => ({})),
  stageNativeRunnerWakeAttachments: vi.fn(
    async (): Promise<{
      attachments: Array<Record<string, unknown>>;
      cleanup: () => Promise<void>;
    }> => ({
      attachments: [],
      cleanup: vi.fn(async () => undefined),
    }),
  ),
  renderNativeRunnerStagedAttachmentPrompt: vi.fn(() => ""),
  resolveCurrentWakeCommentsBinding: vi.fn(
    async (): Promise<Record<string, unknown> | null> => null,
  ),
  assertCurrentWakeCommentsRead: vi.fn(async () => undefined),
  bundledPackManifestPath: null as string | null,
  bundledRunnerBinary: null as string | null,
  resolveRunnerBinary: vi.fn(() => "/tmp/paperclip-runnerd"),
  resolveRemoteRunnerBinary: vi.fn(async (input: { configuredPath?: string | null }) => input.configuredPath || "/tmp/paperclip-runnerd"),
  release: null as null | (() => void),
}));

vi.mock("../../runtime-api.js", async importOriginal => ({ ...await importOriginal<typeof import("../../runtime-api.js")>(), resolveLocalRuntimeApiUrl: state.localRuntimeApiUrl }));

const accountingEvents = vi.hoisted(() => ({ committed: undefined as undefined | ((event: PrpEvent) => Promise<void>), duplicate: undefined as undefined | ((event: PrpEvent) => Promise<void>), secrets: undefined as undefined | readonly string[] }));
vi.mock("./paperclip-control-plane-port.js", async importOriginal => {
  const original = await importOriginal<typeof import("./paperclip-control-plane-port.js")>();
  return { ...original, PaperclipControlPlanePort: class extends original.PaperclipControlPlanePort {
    constructor(...args: ConstructorParameters<typeof original.PaperclipControlPlanePort>) {
      super(...args);
      accountingEvents.committed = args[2]?.onCommittedEvent ? event => args[2]!.onCommittedEvent!(event, 1) : undefined;
      accountingEvents.duplicate = args[2]?.onDuplicateEvent ? event => args[2]!.onDuplicateEvent!(event, 1) : undefined;
      accountingEvents.secrets = args[2]?.secrets;
    }
  } };
});

const grokCopyBack = vi.hoisted(() => vi.fn(async (_input: { readSandboxAuth: () => Promise<Buffer>; hostHomeDir: string }) => undefined));
vi.mock("@paperclipai/adapter-grok-local/server", async importOriginal => ({
  ...await importOriginal<typeof import("@paperclipai/adapter-grok-local/server")>(),
  copyBackGrokAuth: grokCopyBack,
}));

vi.mock("../../vendor/paperclip-runner/index.js", async (importOriginal) => {
  const original = await importOriginal<
    typeof import("../../vendor/paperclip-runner/index.js")
  >();
  // Antigravity's release state is stubbed per test (qualified by default, pending for historical checks).
  const antigravityPending = { ...original.QUALIFIED_ACPX_PROFILES.antigravity, qualificationStatus: "pending" as const };
  const profiles = { ...original.QUALIFIED_ACPX_PROFILES };
  Object.defineProperty(profiles, "antigravity", { enumerable: true,
    get: () => antigravityPack.released ? original.QUALIFIED_ACPX_PROFILES.antigravity : antigravityPending });
  // Partial session doubles still obey the required snapshot contract. Keep
  // their identity and explicit snapshot spies; production backends return
  // HarnessNativeSession for both open and recover.
  const withSnapshot = <T extends object | null | undefined>(session: T, input: Pick<NativeExecutionInput, "binding" | "session">): T => {
    if (session && typeof (session as { snapshot?: unknown }).snapshot !== "function") {
      Object.assign(session, { snapshot: async () => ({ backendKind: "mock" as const,
        sessionId: input.session.normalizedSessionId!,
        identity: { ...input.binding, sessionId: input.session.normalizedSessionId! } }) });
    }
    return session;
  };
  return {
    ...original,
    QUALIFIED_ACPX_PROFILES: profiles,
    bundledRemoteProviderPackManifestPath: vi.fn((moduleUrl?: string, target?: "linux-x64" | "linux-arm64") => state.bundledPackManifestPath ?? original.bundledRemoteProviderPackManifestPath(moduleUrl, target)),
    bundledRemoteRunnerBinary: () => state.bundledRunnerBinary ?? original.bundledRemoteRunnerBinary(),
    createNativeSessionBackend: (...args: Parameters<typeof original.createNativeSessionBackend>) => {
      const backend = state.createBackend(args[0] as NativeExecutionInputV1, args[1] as BackendFactoryOptions) as unknown as ReturnType<typeof original.createNativeSessionBackend>;
      // Read open and recover from the double when they are called: several
      // tests add them to it after the backend is made.
      return { ...backend,
        get openSession() { return backend.openSession && (async (...openArgs: Parameters<typeof backend.openSession>) =>
          withSnapshot(await backend.openSession(...openArgs), args[0])); },
        get recoverSession() { return backend.recoverSession && (async (...recoverArgs: Parameters<NonNullable<typeof backend.recoverSession>>) => {
          const recovered = await backend.recoverSession!(...recoverArgs);
          return { ...recovered, session: withSnapshot(recovered.session, args[0]) };
        }); },
      };
    },
    createRunnerdCodexTransport: state.createTransport,
    executeNativeSession: (options: Parameters<typeof original.executeNativeSession>[0]) => state.execute({
      ...options,
      onSession: (session: Parameters<NonNullable<typeof options.onSession>>[0]) => options.onSession?.(withSnapshot(session, options.input)),
    }),
    settleRetainedRunnerdSession: state.cleanup,
    retainedRunnerdMaintenanceIsIdle: state.maintenanceIdle,
    drainRetainedRunnerdMaintenanceOperations: state.drainMaintenance,
    completeRetainedNativeSessionCleanup: state.retireCleanup,
    parsePaperclipQuestionSet: (value: unknown) => value,
  };
});

vi.mock("@paperclipai/adapter-codex-local/server", async (importOriginal) => ({
  ...(await importOriginal<
    typeof import("@paperclipai/adapter-codex-local/server")
  >()),
  copyBackCodexAuth: state.copyBackCodexAuth,
}));

vi.mock("./paperclip-runner-tool-authority.js", () => ({
  nativeToolTelemetryOperation: () => "other",
  PaperclipRunnerToolAuthority: class {
    close() {}
    readonly binding: Record<string, unknown>;

    constructor(_db: unknown, binding: Record<string, unknown>) {
      this.binding = binding;
    }

    async definitions() {
      return state.toolAuthorityDefinitions(this.binding);
    }

    async execute(call: unknown) {
      return state.toolAuthorityExecute(this.binding, call);
    }
  },
}));

vi.mock("./assigned-mcp-tools.js", async (importOriginal) => ({
  ...await importOriginal<typeof import("./assigned-mcp-tools.js")>(),
  createAssignedMcpTools: state.createAssignedMcpTools,
  getAssignedMcpGateway: () => ({}),
}));

vi.mock("./native-runner-file-handoff.js", () => ({
  stageNativeRunnerWakeAttachments: state.stageNativeRunnerWakeAttachments,
  renderNativeRunnerStagedAttachmentPrompt:
    state.renderNativeRunnerStagedAttachmentPrompt,
}));

const providerStateUnsaved = vi.hoisted(() => ({
  mark: vi.fn(async (_db: unknown, _binding: unknown) => true),
  clear: vi.fn(async (_db: unknown, _binding: unknown) => undefined),
}));
vi.mock("./native-provider-state-unsaved.js", () => ({
  markAcceptedRunProviderStateUnsaved: providerStateUnsaved.mark,
  clearRunProviderStateUnsaved: providerStateUnsaved.clear,
}));

vi.mock("./current-wake-comments.js", async importOriginal => ({
  ...await importOriginal<typeof import("./current-wake-comments.js")>(),
  resolveCurrentWakeCommentsBinding: state.resolveCurrentWakeCommentsBinding,
  assertCurrentWakeCommentsRead: state.assertCurrentWakeCommentsRead,
}));

vi.mock("../activity-log.js", () => ({
  logActivity: vi.fn(async () => undefined),
  publishPluginDomainEvent: vi.fn(async () => undefined),
  persistActivity: state.persistActivity,
  publishActivity: state.publishActivity,
}));

vi.mock("../issue-recovery-actions.js", () => ({
  issueRecoveryActionService: () => ({
    upsertSourceScoped: state.upsertRecoveryAction,
  }),
}));

vi.mock("./native-codex-runner.js", () => ({
  resolvePaperclipRunnerBinary: state.resolveRunnerBinary,
  resolvePaperclipRunnerBinaryAsync: async (...args: unknown[]) => state.resolveRunnerBinary(...(args as [])),
  resolveRemotePaperclipRunnerBinary: state.resolveRemoteRunnerBinary,
  // Resolves through the (mocked) vendor bundle, like the production checks.
  verifiedBundledRemoteRunnerBinary: async () =>
    (await import("../../vendor/paperclip-runner/index.js")).bundledRemoteRunnerBinary(),
}));

import {
  continuingPendingInteractionIds,
  buildNativeProviderEnvironment,
  resolveNativeProviderEnvironment,
  buildNativeHarnessBackupManifest,
  buildNativeHarnessBackupManifestStreamed,
  cancelNativeSession,
  closeWarmNativeSessionsForEnvironment,
  claimWarmNativeInstructionCopy,
  priorLeaseReleaseWait,
  warmRetirementDirectoryWait,
  warmSessionReleaseWait,
  nativeSessionWorkspaceScope,
  reserveWarmNativeInstructionDirectory,
  closeIdleWarmNativeSessionsForRestart,
  WARM_IDLE_CLOSE_MAX_RETRIES,
  WARM_IDLE_CLOSE_RETRY_MS,
  warmRetainedRunnerStopWait,
  readNativeSessionIdleWork,
  createGovernedWaitEventObservation,
  createRemoteRunnerProcessLauncher,
  createRunnerdBackend,
  noteRemoteBootstrapRestartProven,
  recordRemoteBootstrapRestartProof,
  hasRemoteBootstrapRestartProof,
  takeRemoteBootstrapRestartProof,
  unidentifiedLocalRunnerProvenAbsent,
  executePaperclipNativeSession,
  sessionToolAuthorityCount,
  detachNativeSessionsForRestart,
  NativeControllerDetachedForRestartError,
  NativeCancellationPendingRecoveryError,
  getNativeSessionSteeringState,
  NativeSessionSteeringError,
  assertRemoteRunnerBuildMetadata,
  nativeSessionFailureDisposition,
  nativeFailedRunRetryStateIsSafe,
  verifyStoppedNativeSessionForContinuation,
  nativePreProviderRetryAfterCleanupStateIsSafe,
  reconcileRetainedNativeSessionCleanup,
  retainedNativeCleanupJournalMatches,
  nativeProviderUsageLimitFromEvent,
  nativeSessionFailureSourceCode,
  nativeStartupFailureMessage,
  NATIVE_PROVIDER_SESSION_CLOSED,
  NATIVE_PROVIDER_STARTUP_REJECTED,
  nativeRemoteStartupRejectionCode,
  nativeRunnerExitedBeforeSessionOpen,
  NATIVE_CONTROLLER_JOURNAL_BEHIND_RUNNER,
  nativeRepeatedStartupFailureAction,
  nativePreviousStartupFailureSignature,
  nativeStartupFailureSignature,
  nativeSessionRecoveryProjection,
  nativeGovernedWaitResult,
  nativeConversationReplyResult,
  nativeToolsRefreshWaitResult,
  nativeToolCallLoopWaitResult,
  SessionAuthorityEpoch,
  parseRemoteExecutableCandidate,
  buildRemoteCodexLauncherCommand,
  mayUsePreinstalledRunnerArtifact,
  nativeUsageCostUsd,
  nativeUsageBiller,
  normalizeNativeUsage,
  resolveNativeBilling,
  parseRemoteRunnerProcessIdentity,
  REMOTE_RUNNER_CHILD_LAUNCH_SCRIPT,
  REMOTE_RUNNER_STALE_LINEAGE_STOP_SCRIPT,
  REMOTE_RUNNER_PROCESS_STDERR_FILE,
  REMOTE_RUNNER_AUTHORITY_ARCHIVE_SCRIPT,
  verifyRemoteRunnerReattachment,
  stopStaleRemoteRunnerBeforeBootstrap,
  verifyRemoteRunnerOrSettledExit,
  nativeRecoveryCommandUnanswered,
  nativeUnansweredRunnerReplacementDisposition,
  nativeAdmittedProviderAttemptLimit,
  readRemoteProviderPackManifest,
  verifyRemoteProviderPackManifest,
  prepareRemoteProviderPackOnTarget,
  resolveRemoteProviderPackSource,
  readBundledRemoteProviderPackManifest,
  providerSessionIdentityFromDurableProviderState,
  remoteResumeProviderSessionIdentity,
  durableProviderCheckpointFailureReason,
  providerSessionIdentityTransitionIsAllowed,
  providerPlanMarkdown,
  remoteCheckpointIncompleteFailure,
  resolveRemoteRunnerTransportMode,
  renewNativeSessionExecutionLease,
  runtimeInputLifecycleMetric,
  firstMeaningfulAgentEventKind,
  localDirectoryByteSize,
  runtimeQuestionFallbackFromEvent,
  resolveNativeRuntimeRequest,
  resolveNativeHarnessPersistenceProfile,
  runnerdStateProvesIncompleteBootstrap,
  semanticProviderPlanMarkdown,
  sha256DirectoryTree,
  stageRemoteRunnerDirectory,
  stageRemoteRunnerFile,
  steerNativeSession,
  syncRemoteRunnerDirectoryOut,
  isTransientRemoteCheckpointReadFailure,
  remoteProviderStateUnreadable,
  readRemoteRunnerProviderState,
  retryTransientRemoteCheckpointRead,
  verifyNativeHarnessBackup,
  verifyNativeHarnessBackupStreamed,
  shouldRestoreNativeHarnessBackupIntoSandbox,
  remoteProviderStateNeverOpened,
  providerSessionReplaceableAfterStateLoss,
  providerStateSaveMayPassLater,
  restoreRemoteSuspendedRunnerCheckpoint,
} from "./native-session-executor.js";
import { onNativeRunnerEvidence } from "./native-runner-evidence-signal.js";

// Production serves the run_paperclip_script tool switched off; run this suite in that mode.
beforeAll(() => vi.stubEnv("PAPERCLIP_NATIVE_RUN_PAPERCLIP_SCRIPT", "false"));
afterAll(() => vi.unstubAllEnvs());

beforeEach(() => {
  state.localRuntimeApiUrl.mockReset().mockReturnValue("http://127.0.0.1:43219");
  // These transport-wiring fixtures use a partial Db double and synthetic IDs.
  // The real selector/bootstrap proof is exercised with Postgres by the durable
  // discovery and diskless admission suites, not by this backend unit boundary.
  vi.spyOn(controllerRecovery, "resolveNativeControllerRecovery").mockResolvedValue({ kind: "no_prior_execution" });
  state.drainMaintenance.mockReset().mockResolvedValue(undefined);
  usageRecorder.capture.mockReset().mockImplementation(async receipt => receipt);
  usageRecorder.create.mockReset().mockResolvedValue({ capture: usageRecorder.capture,
    complete: vi.fn(async () => ({ complete: true })), persistFailure: vi.fn(async () => undefined) });
  state.bundledPackManifestPath = null;
  state.bundledRunnerBinary = null;
  state.createAssignedMcpTools.mockReset();
  state.resolveRunnerBinary.mockReset().mockReturnValue("/tmp/paperclip-runnerd");
  state.resolveRemoteRunnerBinary.mockReset().mockImplementation(async (input: { configuredPath?: string | null }) => input.configuredPath || "/tmp/paperclip-runnerd");
  state.resolveCurrentWakeCommentsBinding.mockReset().mockResolvedValue(null);
  state.assertCurrentWakeCommentsRead.mockReset().mockResolvedValue(undefined);
});

describe("native provider usage normalization", () => {

  // catch: (Pi R13; money guard)
  it.each([
    ["openai/gpt-6.1-sol", { OPENAI_API_KEY: "fixture" }, "openai", "openai", "metered_api"],
    ["anthropic/claude-test", { ANTHROPIC_API_KEY: "fixture" }, "anthropic", "anthropic", "metered_api"],
    ["paperclip/gpt-6.1-sol", { PAPERCLIP_AI_PROVIDER_PROTOCOL: "responses", PAPERCLIP_AI_PROVIDER_KEY: "fixture", PAPERCLIP_AI_PROVIDER_URL: "https://gateway.example/v1" }, "openai", "unknown", "metered_api"],
    ["paperclip/gpt-6.1-sol", { PAPERCLIP_AI_PROVIDER_PROTOCOL: "responses", PAPERCLIP_AI_PROVIDER_KEY: "fixture", PAPERCLIP_AI_PROVIDER_URL: "https://api.openai.com/v1" }, "openai", "openai", "metered_api"],
    ["openai/gpt-6.1-sol", {}, "openai", "openai", "unknown"],
    ["paperclip/custom", {}, "unknown", "unknown", "unknown"],
  ] as const)("derives Pi billing for %s from its route or built-in provider", (model, env, provider, biller, billingType) => {
    expect(resolveNativeBilling({ kind: "pi_rpc", model }, env)).toEqual({ provider, biller, billingType });
  });
});

describe("remote provider pack manifest", () => {
  const canonical = (value: unknown): string => {
    if (Array.isArray(value)) return `[${value.map(canonical).join(",")}]`;
    if (value && typeof value === "object") {
      const object = value as Record<string, unknown>;
      return `{${Object.keys(object)
        .sort()
        .map((key) => `${JSON.stringify(key)}:${canonical(object[key])}`)
        .join(",")}}`;
    }
    return JSON.stringify(value);
  };

  const restoreArtifactFixture = async (input: { targetRoot: string; receipt: { manifest: { payload: { artifacts: object } } } }) => {
    await mkdir(input.targetRoot, { recursive: true });
    for (const name of Object.keys(input.receipt.manifest.payload.artifacts)) {
      await writeFile(join(input.targetRoot, name), "qualified launch fixture");
    }
  };

  it.each(["opencode", "opencode-new-durable", "opencode-new-durable-reset", "opencode-new-durable-inspect-reset", "opencode-new-durable-provider-reset", "opencode-new-durable-store-failed", "opencode-new-durable-publish-failed", "opencode-new-durable-slow-capture", "opencode-new-durable-ready", "opencode-continuation", "opencode-continuation-missing", "opencode-continuation-no-receipt", "opencode-continuation-replacement", "opencode-continuation-cold", "opencode-continuation-legacy-durable", "opencode-continuation-prior-receipt", "opencode-continuation-prior-receipt-replacement", "opencode-dirty", "opencode-diagnostics", "opencode-diagnostics-stale", "cursor", "claude-x64", "claude-arm64"] as const)("uses the bundled Linux image authority for remote %s without controller overrides", async provider => {
    const firstDurable = provider.startsWith("opencode-new-durable");
    // A sandbox connection drops once while the settled state is read out.
    let checkpointReadResets = provider === "opencode-new-durable-reset" ? 1 : 0;
    // Or while the checkpoint inspects the runner state, or reads the provider state, before any copy starts.
    let inspectionResets = 0;
    const inspectionReset = provider === "opencode-new-durable-inspect-reset" ? "runner-state.json"
      : provider === "opencode-new-durable-provider-reset" ? "codex-provider-state.json" : null;
    const architecture = provider === "claude-arm64" ? "arm64" : "x64";
    const claude = provider.startsWith("claude-");
    const opencode = provider.startsWith("opencode");
    const diagnostics = provider.startsWith("opencode-diagnostics");
    const root = await mkdtemp(join(tmpdir(), "paperclip-bundled-image-"));
    const digest = "sha256:" + "a".repeat(64);
    const artifacts = Object.fromEntries(Object.entries({
      grokLauncher: "dist/providers/grok/launcher.cjs", nodeCommand: "node_modules/node/bin/node",
      productionLock: "pnpm-lock.yaml", opencodeCommand: "node_modules/.bin/opencode",
      opencodeExecutable: "node_modules/opencode-ai/bin/opencode.exe",
      opencodeProxy: "dist/cli/opencode-app-server-proxy.cjs", acpxSidecar: "dist/cli/acpx-runtime-sidecar.cjs",
    }).map(([key, path]) => [key, { path, sha256: digest }])) as Record<"nodeCommand" | "opencodeCommand" | "opencodeExecutable" | "opencodeProxy", { path: string; sha256: string }>;
    const payload = {
      compatibility: PROVIDER_PACK_COMPATIBILITY, contractDigest: digest,
      target: { platform: "linux", architecture }, runnerSourceRevision: "a".repeat(40),
      pins: { nodeMinimum: "24.11.0", codex: QUALIFIED_ACPX_PROFILES.codex.agentRuntimeVersion,
        opencode: "1.18.34", acpx: "0.22.0", grok: QUALIFIED_ACPX_PROFILES.grok.agentRuntimeVersion,
        claudeAcp: QUALIFIED_ACPX_PROFILES.claude.agentServerVersion, codexAcp: QUALIFIED_ACPX_PROFILES.codex.agentServerVersion },
      acpxProfileDigests: Object.fromEntries(["grok", "claude", "codex"].map(agent =>
        [agent, QUALIFIED_ACPX_PROFILES[agent as "grok" | "claude" | "codex"].commandDigest])),
      distDigest: digest, artifacts,
      bridgeDigest: "sha256:" + createHash("sha256").update(digest + "\n" + digest + "\n" + digest).digest("hex"),
    };
    if (provider === "cursor") Object.assign(payload, { providers: { cursor: {
      version: QUALIFIED_ACPX_PROFILES.cursor.agentServerVersion, profileDigest: QUALIFIED_ACPX_PROFILES.cursor.commandDigest,
      closureDigest: `sha256:${CURSOR_DISTRIBUTION_PINS["linux-x64"].closureSha256}`, qualification: "qualified",
      path: "provider-assets/cursor/linux-x64", sha256: digest,
    } } });
    const manifest = { schema: "paperclip-runner/remote-provider-pack/v1", payload,
      digest: "sha256:" + createHash("sha256").update(canonical(payload)).digest("hex") };
    state.bundledPackManifestPath = join(root, "provider-pack.json");
    state.bundledRunnerBinary = join(root, "linux-paperclip-runnerd");
    await writeFile(state.bundledPackManifestPath, JSON.stringify(manifest));
    const daemon = Buffer.alloc(64); daemon.set([0x7f, 0x45, 0x4c, 0x46, 2, 1]);
    daemon.writeUInt16LE(architecture === "arm64" ? 183 : 62, 18);
    await writeFile(state.bundledRunnerBinary, daemon);
    if (claude) state.resolveRemoteRunnerBinary.mockResolvedValue(state.bundledRunnerBinary);
    const remoteExecution = { ...execution, provider: opencode
      ? { kind: "opencode", model: null } : { kind: "acpx", agent: claude ? "claude" : "cursor", model: null },
      workspace: { ...execution.workspace, cwd: root },
      session: { ...execution.session, normalizedSessionId: `bundled-${provider}-${randomUUID()}`, driverKind: opencode ? "opencode_server" : "acpx_runtime" },
    } as unknown as NativeExecutionInputV1;
    const syncIn = vi.fn(async (_operations: { files: { kind: string }[] }[]) => undefined);
    const installed = structuredClone(manifest);
    if (opencode) {
      installed.payload.runnerSourceRevision = "c".repeat(40) + (provider === "opencode-dirty" ? "-dirty" : "");
      installed.payload.artifacts.nodeCommand.sha256 = "sha256:" + "d".repeat(64);
      if (provider !== "opencode-diagnostics") installed.payload.artifacts.opencodeProxy.sha256 = "sha256:" + "e".repeat(64);
      installed.digest = "sha256:" + createHash("sha256").update(canonical(installed.payload)).digest("hex");
    }
    const launchRoot = `/home/runtime-account/.paperclip-runtime/paperclip-runner/provider-artifacts/${installed.digest.slice(7)}`;
    const newReceipt = { schema: "paperclip.native-provider-artifacts.v1" as const, artifactId: randomUUID(),
      closureDigest: "sha256:" + "9".repeat(64), providerPackDigest: installed.digest, manifest: installed, launchRoot, accountUid: 1000 };
    const providerState = { schema: "paperclip.runner.codex-provider-state.v1", lifecycle: "prepared", threadId: "new-opencode-thread",
      providerSessionId: null, activeProviderTurnId: null, config: { provider: "opencode", driver: "opencode_server" } };
    const suspendedState = durableRunnerState({ runId: remoteExecution.binding.runId, runnerInstanceId: "bundled-image-runner",
      environmentLeaseId: "lease", normalizedSessionId: remoteExecution.session.normalizedSessionId }, "suspended");
    const syncOut = vi.fn(async (operations: Array<{ files: Array<{ kind: string; sourcePath: string; targetPath: string }> }>) => {
      if (inspectionResets > 0 && inspectionReset === "codex-provider-state.json") {
        inspectionResets--; throw Object.assign(new Error("read ECONNRESET"), { code: "ECONNRESET" });
      }
      if (checkpointReadResets > 0 && operations.some(operation => operation.files.some(file => file.targetPath.includes("/.pending-")))) {
        checkpointReadResets--;
        throw Object.assign(new Error("write ECONNRESET"), { code: "ECONNRESET" });
      }
      for (const operation of operations) for (const file of operation.files) {
        if (file.kind === "directory") {
          await mkdir(file.targetPath, { recursive: true });
          await writeFile(join(file.targetPath, "runner-state.json"), JSON.stringify(suspendedState));
          await writeFile(join(file.targetPath, "codex-provider-state.json"), JSON.stringify(providerState));
        } else { await mkdir(dirname(file.targetPath), { recursive: true }); await writeFile(file.targetPath,
          file.sourcePath.endsWith("codex-provider-state.json") ? JSON.stringify(providerState) : "qualified launch fixture"); }
      }
    });
    const preparedDb = leaseDb(remoteExecution), select = preparedDb.select.bind(preparedDb);
    if (firstDurable) preparedDb.select = ((fields?: Record<string, unknown>) => ({ from: (table: unknown) => {
      if (table !== environmentLeases) return select(fields as never).from(table as never);
      const rows = [{ metadata: {}, providerLeaseId: "new-session-sandbox", companyId: remoteExecution.binding.companyId,
        heartbeatRunId: remoteExecution.binding.runId }];
      const query = { then: Promise.resolve(rows).then.bind(Promise.resolve(rows)), where: () => query, limit: () => query };
      return query;
    } })) as unknown as Db["select"];
    const driver = vi.spyOn(nativeExecutionDriver, "createNativeRunnerExecutionDriver");
    onTestFinished(() => driver.mockRestore());
    if (firstDurable) {
      const storage = vi.spyOn(harnessStorage, "durableNativeHarnessStorage").mockReturnValue({ provider: "s3" } as never);
      const owner = vi.spyOn(harnessStorage, "nativeHarnessBackupOwner").mockResolvedValue({ runId: remoteExecution.binding.runId } as never);
      const validate = vi.spyOn(harnessStorage, "assertNativeHarnessBackupOwner").mockResolvedValue(undefined);
      const retain = vi.spyOn(providerArtifactStorage, "retainNativeProviderArtifacts").mockResolvedValue(newReceipt);
      const ready = vi.spyOn(providerArtifactStorage, "retainReadyNativeProviderArtifacts")
        .mockResolvedValue(provider === "opencode-new-durable-ready" ? newReceipt : null);
      const capture = vi.spyOn(providerArtifactCapture, "captureRemoteNativeProviderArtifacts");
      const backup = vi.spyOn(harnessStorage, "persistNativeHarnessBackup").mockImplementation(async input => {
        expect(JSON.parse(await readFile(join(input.root, "manifest.json"), "utf8")).providerArtifacts).toEqual(newReceipt);
        // Only the first save fails; a later checkpoint of the same run saves.
        if (provider === "opencode-new-durable-store-failed" && backup.mock.calls.length === 1) throw new Error("SlowDown: Please reduce your request rate.");
        // The durable backup is stored; only the later local publication fails.
        if (provider === "opencode-new-durable-publish-failed") await rm(input.root, { recursive: true, force: true });
        return undefined as never;
      });
      onTestFinished(() => { storage.mockRestore(); owner.mockRestore(); validate.mockRestore(); retain.mockRestore(); ready.mockRestore(); capture.mockRestore(); backup.mockRestore(); });
    }
    const execute = vi.fn(async (command: { command: string; args?: string[] }) => {
      const script = command.args?.[1] ?? "";
      if (inspectionResets > 0 && inspectionReset && script.includes("base64 <") && script.includes(inspectionReset)
        && (inspectionReset === "runner-state.json" || !script.includes("runner-state.json"))) {
        inspectionResets--;
        throw Object.assign(new Error("read ECONNRESET"), { code: "ECONNRESET" });
      }
      return {
      exitCode: 0, signal: null, timedOut: false, stderr: "",
      stdout: command.args?.[0] === "--build-metadata" ? JSON.stringify({
        schema: "paperclip-runner/runnerd-build-metadata/v1", binaryName: "paperclip-runnerd",
        packageName: "@paperclipai/paperclip-runner", binaryContractVersion: 2,
        durableSessionCapabilities: ["unlimited_runtime", "connection_lease_renewal"], prpTransportModes: ["listen_ws"],
        providerPacks: [{ root: "/opt/paperclip-runner/provider-pack", manifest: installed, immutable: true }],
      }) : firstDurable && command.args?.[1]?.startsWith("const os=require") ? JSON.stringify({ home: "/home/runtime-account", uid: 1000 })
        : firstDurable && command.args?.[1]?.includes("base64 <") ? Buffer.from(JSON.stringify(command.args[1].includes("codex-provider-state.json")
          && !command.args[1].includes("runner-state.json") ? providerState : suspendedState)).toString("base64") : "",
      };
    });
    try {
      let coldAdmission: ReturnType<typeof admittedNativeProviderPack> = null;
      const prepare = createRunnerdBackend({ db: preparedDb, execution: remoteExecution,
        runnerInstanceId: "bundled-image-runner", runnerIngressAuthorized: true,
        ...(firstDurable ? { controllerPersistence: { bootId: randomUUID() } } : {}),
        ...(opencode ? { runnerEnvironment: { ...configuredEnvironmentProjection(diagnostics ? { PAPERCLIP_OPENCODE_PERFORMANCE_DIAGNOSTICS: "1" } : {}), PAPERCLIP_NATIVE_MCP_NAME: "assigned-fixture", PAPERCLIP_NATIVE_MCP_URL: "http://127.0.0.1/mcp/gateways/assigned-fixture", PAPERCLIP_NATIVE_MCP_TOKEN: "private-fixture" } } : {}),
        runnerExecutionTarget: { kind: "remote", transport: "sandbox", remoteCwd: "/workspace",
          environmentId: "environment", leaseId: "lease", providerKey: "daytona",
          effectiveCapabilities: { runnerWebSocketIngress: true }, runner: { execute, syncIn, ...(firstDurable ? { syncOut } : {}) } } as never });
      if (provider === "opencode-diagnostics-stale") {
        await expect(prepare).rejects.toThrow("image provider pack did not match the bundled release identity");
        expect(state.createBackend).not.toHaveBeenCalled();
        return;
      }
      const managedBackend = await prepare;
      state.createTransport.mockClear();
      state.createBackend.mock.calls.at(-1)![1].codexTransportFactory!();
      const transport = state.createTransport.mock.calls.at(-1)![0] as RunnerTransportOptions & {
        controlPlaneRegistration: (authority: unknown) => Promise<unknown>;
        environment?: NodeJS.ProcessEnv;
        runnerArtifact?: { version: string; digest: string };
      };
      expect(transport.runnerBinary).toBe(state.bundledRunnerBinary);
      expect(transport.onCredentialsUpdated).toBeUndefined();
      if (opencode) {
        expect(state.createAssignedMcpTools).toHaveBeenCalledWith(expect.objectContaining({ gatewayPublicId: "assigned-fixture", bearerToken: "private-fixture", delivery: "on_demand" }));
        for (const name of ["PAPERCLIP_NATIVE_MCP_NAME", "PAPERCLIP_NATIVE_MCP_URL", "PAPERCLIP_NATIVE_MCP_TOKEN"]) expect(transport.environment?.[name]).toBeUndefined();
        expect(transport.environment?.PAPERCLIP_OPENCODE_PERFORMANCE_DIAGNOSTICS).toBe(diagnostics ? "1" : undefined);
      }
      if (claude) {
        expect(state.resolveRemoteRunnerBinary).toHaveBeenCalledWith(expect.objectContaining({ remoteCwd: "/workspace", configuredPath: undefined }));
        const { bundledRemoteProviderPackManifestPath } = await import("../../vendor/paperclip-runner/index.js");
        expect(bundledRemoteProviderPackManifestPath).toHaveBeenCalledWith(undefined, `linux-${architecture}`);
      }
      expect(syncIn).toHaveBeenCalledWith([expect.objectContaining({ files: [expect.objectContaining({
        sourcePath: state.bundledRunnerBinary, targetPath: "/workspace/.paperclip-runtime/paperclip-runner/bin/paperclip-runnerd",
      })] })]);
      expect(execute.mock.calls.some(([call]) => call.args?.[1] === "uname -s; uname -m")).toBe(false);
      expect(existsSync(join(transport.stateDirectory!, "provider-pack-authority.json"))).toBe(false);
      expect(transport).toMatchObject({ providerPackAuthorityDigest: installed.digest,
        providerNodeCommand: firstDurable ? `${launchRoot}/${installed.payload.artifacts.nodeCommand.path}` : "/opt/paperclip-runner/provider-pack/node_modules/node/bin/node",
        providerNodeCommandSha256: installed.payload.artifacts.nodeCommand.sha256 });
      if (provider === "opencode" || firstDurable || provider.startsWith("opencode-continuation") || provider === "opencode-dirty") {
        const identity = { ...remoteExecution.binding, sessionId: remoteExecution.session.normalizedSessionId! };
        const session = { identity: () => identity } as never;
        const backend = state.createBackend.mock.results.at(-1)!.value;
        const openSession = vi.fn().mockRejectedValueOnce(new Error("provider open failed")).mockResolvedValue(session);
        Object.assign(backend, { openSession });
        expect(admittedNativeProviderPack(session, identity)).toBeNull();
        await expect(managedBackend.openSession({ identity })).rejects.toThrow("provider open failed");
        expect(admittedNativeProviderPack(session, identity)).toBeNull();
        const opened = await managedBackend.openSession({ identity });
        if (provider === "opencode-dirty") {
          expect(admittedNativeProviderPack(opened, identity)).toBeNull();
          expect(existsSync(join(transport.stateDirectory!, "provider-pack-authority.json"))).toBe(true);
        } else expect(admittedNativeProviderPack(opened, identity)).toMatchObject({
          schema: "paperclip.native-provider-pack-admission.v1", stage: "session_admitted", authority: "core_verified_selection",
          companyId: identity.companyId, agentId: identity.agentId, runId: identity.runId, sessionId: identity.sessionId,
          runnerInstanceId: transport.prpIdentity!.runnerInstanceId, runnerEnvironmentLeaseId: transport.prpIdentity!.environmentLeaseId,
          providerPackDigest: installed.digest, opencodeProxySha256: installed.payload.artifacts.opencodeProxy.sha256,
          sourceRevision: installed.payload.runnerSourceRevision,
        });
        coldAdmission = admittedNativeProviderPack(opened, identity);
      }
      expect(execute.mock.calls.filter(([call]) => call.args?.[0] === "--build-metadata")).toHaveLength(1);
      if (firstDurable) {
        expect(managedBackend.providerAdmissionRequired?.()).toBe(true);
        const fiveMinutesElapsed = provider === "opencode-new-durable-slow-capture"
          ? vi.spyOn(AbortSignal, "timeout").mockImplementation(() =>
            AbortSignal.abort(new DOMException("The operation was aborted due to timeout", "TimeoutError")))
          : null;
        const admissionStartedAt = performance.now();
        try { await managedBackend.providerAdmissionPersisted!(); } finally { fiveMinutesElapsed?.mockRestore(); }
        expect(providerArtifactStorage.retainReadyNativeProviderArtifacts).toHaveBeenCalledWith(expect.objectContaining({
          manifest: installed, launchRoot, accountUid: 1000 }));
        if (provider === "opencode-new-durable-ready") {
          console.info(`[provider-artifact-gate] admission gate with a ready artifact took ${(performance.now() - admissionStartedAt).toFixed(1)} ms`);
          expect(providerArtifactCapture.captureRemoteNativeProviderArtifacts).not.toHaveBeenCalled();
          expect(providerArtifactStorage.retainNativeProviderArtifacts).not.toHaveBeenCalled();
          expect(syncOut).not.toHaveBeenCalled();
          return;
        }
        expect(providerArtifactCapture.captureRemoteNativeProviderArtifacts).toHaveBeenCalledTimes(1);
        expect(providerArtifactCapture.captureRemoteNativeProviderArtifacts).toHaveBeenCalledWith(
          expect.objectContaining({ remoteCwd: "/workspace" }), expect.any(Function));
        // Sandbox providers confine export sources to the workspace remote dir;
        // the home-rooted launch files leave through a workspace staging copy.
        const exportSources = (syncOut.mock.calls as unknown as Array<[Array<{ files: Array<{ kind: string; sourcePath: string }> }>]>)
          .flatMap(([operations]) => operations.flatMap(operation => operation.files.map(file => file.sourcePath)));
        expect(exportSources.length).toBeGreaterThan(0);
        expect(exportSources.every(source => source.startsWith("/workspace/"))).toBe(true);
        expect(providerArtifactStorage.retainNativeProviderArtifacts).toHaveBeenCalledWith(expect.objectContaining({
          owner: expect.objectContaining({ runId: remoteExecution.binding.runId }), source: expect.objectContaining({ manifest: installed, launchRoot, accountUid: 1000 }) }));
        if (inspectionReset) inspectionResets = 1;
        // Each case starts with no recorded mark or clear calls.
        providerStateUnsaved.mark.mockClear();
        providerStateUnsaved.clear.mockClear();
        if (provider === "opencode-new-durable-store-failed" || provider === "opencode-new-durable-publish-failed") {
          const failure = await (async () => { await driver.mock.calls.at(-1)![0].checkpoint!("settled"); })().then(() => null, (error: unknown) => error);
          expect(failure).toBeInstanceOf(Error);
          // Only a save that never stored anything is repeated before the next turn starts.
          expect(providerStateSaveMayPassLater(failure)).toBe(provider === "opencode-new-durable-store-failed");
          // Only a backup that was never stored makes the next run start fresh.
          if (provider === "opencode-new-durable-store-failed") {
            expect(providerStateUnsaved.mark).toHaveBeenCalledWith(preparedDb, remoteExecution.binding);
            // A later checkpoint of the same run that saves clears the mark once.
            providerStateUnsaved.clear.mockClear();
            await driver.mock.calls.at(-1)![0].checkpoint!("settled");
            expect(providerStateUnsaved.clear).toHaveBeenCalledTimes(1);
            expect(providerStateUnsaved.clear).toHaveBeenCalledWith(preparedDb, remoteExecution.binding);
          } else {
            expect(providerStateUnsaved.mark).not.toHaveBeenCalled();
            expect(providerStateUnsaved.clear).not.toHaveBeenCalled();
          }
          return;
        }
        await driver.mock.calls.at(-1)![0].checkpoint!("settled");
        expect(providerStateUnsaved.mark).not.toHaveBeenCalled();
        expect(harnessStorage.persistNativeHarnessBackup).toHaveBeenCalledTimes(1);
        // The per-turn backup is bounded by transfer inactivity, not a fixed total time.
        const [persisted] = vi.mocked(harnessStorage.persistNativeHarnessBackup).mock.calls[0]!;
        expect(persisted.transferIdleTimeoutMs).toBe(harnessStorage.NATIVE_HARNESS_UPLOAD_IDLE_TIMEOUT_MS);
        expect(persisted.signal).toBeUndefined();
        expect(checkpointReadResets).toBe(0);
        expect(inspectionResets).toBe(0);
        return;
      }
      expect(execute.mock.calls.some(([call]) => call.args?.[0] === "-e" || call.args?.[0] === "--version")).toBe(false);
      expect(syncIn.mock.calls.every(([operations]) => operations.every(operation => operation.files.every(file => file.kind === "file")))).toBe(true);
      if (provider.startsWith("opencode-continuation")) {
        const identity = transport.prpIdentity!;
        await mkdir(join(transport.stateDirectory!, "control-plane"), { recursive: true });
        await writeFile(join(transport.stateDirectory!, "control-plane", "control-plane-state.json"), JSON.stringify(durableControlPlaneState(identity)));
        await mkdir(join(transport.stateDirectory!, "runner"), { recursive: true });
        await writeFile(join(transport.stateDirectory!, "runner", "runner-state.json"), JSON.stringify(durableRunnerState(identity, "suspended")));
        const next = structuredClone(manifest);
        next.payload.runnerSourceRevision = "b".repeat(40);
        next.payload.artifacts.opencodeProxy.sha256 = "sha256:" + "f".repeat(64);
        next.payload.bridgeDigest = "sha256:" + createHash("sha256")
          .update(next.payload.artifacts.opencodeProxy.sha256 + "\n" + digest + "\n" + next.payload.distDigest).digest("hex");
        next.digest = "sha256:" + createHash("sha256").update(canonical(next.payload)).digest("hex");
        await writeFile(state.bundledPackManifestPath!, JSON.stringify(next));
        const currentDaemon = Buffer.concat([daemon, Buffer.from("newly qualified daemon bytes")]);
        await writeFile(state.bundledRunnerBinary!, currentDaemon);
        // A normal next turn restores this provider session; it is not a live
        // daemon reattachment. Enabling diagnostics must not replace the
        // already admitted proxy behind that retained provider state.
        const receiptPath = join(transport.stateDirectory!, "provider-pack-authority.json");
        const receiptBefore = await readFile(receiptPath, "utf8");
        if (provider === "opencode-continuation-no-receipt") await rm(receiptPath);
        const cold = provider === "opencode-continuation-cold";
        const legacyDurable = provider === "opencode-continuation-legacy-durable";
        const priorReceiptReplacement = provider === "opencode-continuation-prior-receipt-replacement";
        const priorReceipt = provider === "opencode-continuation-prior-receipt" || priorReceiptReplacement;
        const launchRoot = `/home/runtime-account/.paperclip-runtime/paperclip-runner/provider-artifacts/${installed.digest.slice(7)}`;
        const artifactReceipt = { schema: "paperclip.native-provider-artifacts.v1" as const, artifactId: randomUUID(),
          closureDigest: "sha256:" + "9".repeat(64), providerPackDigest: installed.digest, manifest: installed, launchRoot, accountUid: 1000 };
        const retainExisting = priorReceipt ? vi.spyOn(providerArtifactStorage, "retainExistingNativeProviderArtifacts").mockResolvedValue(undefined) : null;
        if (retainExisting) onTestFinished(() => retainExisting.mockRestore());
        if (cold || legacyDurable || priorReceipt) {
          if (cold) await rm(receiptPath);
          const storageMode = vi.spyOn(harnessStorage, "durableNativeHarnessStorage").mockReturnValue({} as never);
          const backupOwner = vi.spyOn(harnessStorage, "nativeHarnessBackupOwner").mockResolvedValue({} as never);
          const restore = vi.spyOn(providerArtifactStorage, "restoreNativeProviderArtifacts").mockImplementation(restoreArtifactFixture);
          const capture = legacyDurable ? vi.spyOn(providerArtifactStorage, "retainNativeProviderArtifacts").mockResolvedValue(artifactReceipt) : null;
          onTestFinished(() => { storageMode.mockRestore(); backupOwner.mockRestore(); restore.mockRestore(); capture?.mockRestore(); });
        }
        const prepareRemote = vi.spyOn(nativeExecutionDriver, "prepareNativeRemoteRunner");
        const backendsBefore = state.createBackend.mock.calls.length;
        const selectedExecute = provider === "opencode-continuation-missing" || cold
          ? async (command: { command: string; args?: string[] }) => command.args?.[0] === "--build-metadata"
            ? { ...await execute(command), stdout: JSON.stringify({
              schema: "paperclip-runner/runnerd-build-metadata/v1", binaryName: "paperclip-runnerd",
              packageName: "@paperclipai/paperclip-runner", binaryContractVersion: 2,
              durableSessionCapabilities: ["unlimited_runtime", "connection_lease_renewal"], prpTransportModes: ["listen_ws"],
              providerPacks: [{ root: "/opt/paperclip-runner/provider-pack", manifest: next, immutable: true }],
            }) } : (cold || legacyDurable) && command.args?.[1]?.startsWith("const os=require")
              ? { ...await execute(command), stdout: JSON.stringify({ home: "/home/runtime-account", uid: 1000 }) } : execute(command)
          : legacyDurable || priorReceipt ? async (command: { command: string; args?: string[] }) => command.args?.[1]?.startsWith("const os=require")
            ? { ...await execute(command), stdout: JSON.stringify({ home: "/home/runtime-account", uid: 1000 }) } : execute(command) : execute;
        const continuation = createRunnerdBackend({ db: priorReceipt
            ? leaseDb(remoteExecution, {}, {}, [], { nativeProviderArtifacts: artifactReceipt }) : leaseDb(remoteExecution),
          execution: remoteExecution, runnerInstanceId: identity.runnerInstanceId, runnerIngressAuthorized: true,
          ...(legacyDurable || priorReceipt ? { controllerPersistence: { bootId: randomUUID() } } : {}),
          ...(cold ? { controllerPersistence: { bootId: randomUUID() }, providerPackAdmissionSource: {
            runId: remoteExecution.binding.runId, receipt: coldAdmission, state: { schema: "paperclip.native-provider-pack-admission-state.v1",
              state: "verified", admissionEpoch: randomUUID() }, artifacts: artifactReceipt } } : {}),
          runnerEnvironment: configuredEnvironmentProjection(provider === "opencode-continuation-replacement" || priorReceiptReplacement ? {} : { PAPERCLIP_OPENCODE_PERFORMANCE_DIAGNOSTICS: "1" }),
          runnerExecutionTarget: { kind: "remote", transport: "sandbox", remoteCwd: cold ? "/workspace-new-allocation-lease" : "/workspace",
            environmentId: "environment", leaseId: "lease", providerKey: "daytona",
            effectiveCapabilities: { runnerWebSocketIngress: true }, runner: { execute: selectedExecute, syncIn,
              ...(cold || legacyDurable || priorReceipt ? { syncOut: vi.fn() } : {}) } } as never });
        if (provider === "opencode-continuation-missing" || provider === "opencode-continuation-no-receipt") {
          await expect(continuation).rejects.toThrow("image provider pack did not match the bundled release identity");
          expect(state.createBackend).toHaveBeenCalledTimes(backendsBefore);
          if (provider === "opencode-continuation-missing") expect(await readFile(receiptPath, "utf8")).toBe(receiptBefore);
          else expect(existsSync(receiptPath)).toBe(false);
          return;
        }
        const continued = await continuation;
        if (legacyDurable) {
          await expect(continued.providerAdmissionPersisted?.()).resolves.toBeUndefined();
          expect(providerArtifactStorage.retainNativeProviderArtifacts).not.toHaveBeenCalled();
        }
        if (priorReceipt) {
          await continued.providerAdmissionPersisted?.();
          expect(retainExisting).toHaveBeenCalledWith(expect.objectContaining({ receipt: artifactReceipt }));
        }
        state.createBackend.mock.calls.at(-1)![1].codexTransportFactory!();
        expect(state.createTransport.mock.calls.at(-1)![0]).toMatchObject({
          providerPackAuthorityDigest: installed.digest,
          opencodeProxySha256: installed.payload.artifacts.opencodeProxy.sha256,
          opencodeProxyPath: cold || priorReceipt ? `${launchRoot}/${installed.payload.artifacts.opencodeProxy.path}`
            : "/opt/paperclip-runner/provider-pack/dist/cli/opencode-app-server-proxy.cjs",
          runnerArtifact: { version: transport.runnerArtifact!.version, digest: "sha256:" + createHash("sha256").update(currentDaemon).digest("hex") },
        });
        if (cold || priorReceipt) {
          expect(providerArtifactStorage.restoreNativeProviderArtifacts).toHaveBeenCalledWith(expect.objectContaining({
            companyId: remoteExecution.binding.companyId, receipt: artifactReceipt }));
          expect(state.createTransport.mock.calls.at(-1)![0]).toMatchObject({
            providerNodeCommand: `${launchRoot}/${installed.payload.artifacts.nodeCommand.path}`,
            opencodeCommand: `${launchRoot}/${installed.payload.artifacts.opencodeExecutable.path}`,
          });
        }
        if (provider === "opencode-continuation-replacement") {
          const preparation = prepareRemote.mock.calls.at(-1)![0];
          const backend = state.createBackend.mock.results.at(-1)!.value;
          Object.assign(backend, { openSession: async () => {
            await nativeExecutionDriver.prepareNativeRemoteRunner(preparation);
            return { identity: () => ({ ...remoteExecution.binding, sessionId: remoteExecution.session.normalizedSessionId! }) };
          } });
          const priorIdentity = { ...remoteExecution.binding, sessionId: remoteExecution.session.normalizedSessionId! };
          await continued.openReplacementSession!({ identity: priorIdentity }, {
            backendKind: "runner", identity: priorIdentity, sessionId: priorIdentity.sessionId,
            providerSessionId: "prior-provider-session", activeTurnId: null, terminal: null,
          });
          state.createBackend.mock.calls.at(-1)![1].codexTransportFactory!();
          expect(state.createTransport.mock.calls.at(-1)![0]).toMatchObject({ providerPackAuthorityDigest: installed.digest });
        }
        if (priorReceiptReplacement) {
          // A provider session restored from saved artifacts launches from the
          // artifact root and never selects a pack root. When exact resume fails
          // and the session is replaced, the replacement transport is built
          // before its Runner is staged, so it must already carry the OpenCode
          // launch inputs (staging, 2026-11-25: "OpenCode executable is missing
          // from the provider pack").
          const backend = state.createBackend.mock.results.at(-1)!.value;
          const factory = state.createBackend.mock.calls.at(-1)![1].codexTransportFactory!;
          let replacementOptions: Record<string, unknown> | undefined;
          const preparationsBefore = prepareRemote.mock.calls.length;
          Object.assign(backend, { openSession: async () => {
            // The replacement stages its launch inputs itself, before its transport is built.
            expect(prepareRemote.mock.calls.length).toBe(preparationsBefore + 1);
            factory();
            replacementOptions = state.createTransport.mock.calls.at(-1)![0] as Record<string, unknown>;
            return { identity: () => ({ ...remoteExecution.binding, sessionId: remoteExecution.session.normalizedSessionId! }) };
          } });
          const priorIdentity = { ...remoteExecution.binding, sessionId: remoteExecution.session.normalizedSessionId! };
          await continued.openReplacementSession!({ identity: priorIdentity }, {
            backendKind: "runner", identity: priorIdentity, sessionId: priorIdentity.sessionId,
            providerSessionId: "prior-provider-session", activeTurnId: null, terminal: null,
          });
          expect(replacementOptions).toMatchObject({
            providerNodeCommand: `${launchRoot}/${installed.payload.artifacts.nodeCommand.path}`,
            opencodeCommand: `${launchRoot}/${installed.payload.artifacts.opencodeExecutable.path}`,
            opencodeProxyPath: `${launchRoot}/${installed.payload.artifacts.opencodeProxy.path}`,
          });
        }
      }
      if (provider === "claude-x64" || provider === "opencode") {
        const admitted = opencode ? installed : manifest;
        const identity = transport.prpIdentity!;
        const artifact = { version: "0.0.0", digest: "sha256:" + createHash("sha256").update(daemon).digest("hex") };
        resolveRemoteProviderPackAuthority({ stateDirectory: transport.stateDirectory!,
          binding: { companyId: remoteExecution.binding.companyId, agentId: remoteExecution.binding.agentId,
            workspaceId: remoteExecution.binding.executionWorkspaceId, sessionId: remoteExecution.session.normalizedSessionId!,
            runnerInstanceId: identity.runnerInstanceId, environmentLeaseId: identity.environmentLeaseId,
            remoteCwd: "/workspace", providerDigest: nativeSha256(remoteExecution.provider) },
          reattach: false, current: () => admitted, runnerArtifact: () => artifact }).verified();
        await mkdir(join(transport.stateDirectory!, "control-plane"), { recursive: true });
        await writeFile(join(transport.stateDirectory!, "control-plane", "control-plane-state.json"), JSON.stringify(durableControlPlaneState(identity)));
        const next = structuredClone(manifest);
        next.payload.runnerSourceRevision = "b".repeat(40);
        next.digest = "sha256:" + createHash("sha256").update(canonical(next.payload)).digest("hex");
        await writeFile(state.bundledPackManifestPath!, JSON.stringify(next));
        await writeFile(state.bundledRunnerBinary!, Buffer.concat([daemon, Buffer.from("new release")]));
        let recoveredRunnerStopped = false;
        const recoveryExecute = vi.fn(async (request: { args: string[] }) => {
          if (request.args[2] === "paperclip-runner-recovery-check" && request.args[1]?.includes('kill -"$6"')) {
            const exitCode = recoveredRunnerStopped ? 45 : 0;
            recoveredRunnerStopped = true;
            return { exitCode, timedOut: false, stderr: "", stdout: "" };
          }
          if (request.args[2] === "paperclip-runner-recovery-check" && recoveredRunnerStopped) {
            return { exitCode: 45, timedOut: false, stderr: "", stdout: "" };
          }
          if (request.args[0] === "--build-metadata") return { exitCode: 0, timedOut: false, stderr: "", stdout: JSON.stringify({
            schema: "paperclip-runner/runnerd-build-metadata/v1", binaryName: "paperclip-runnerd",
            packageName: "@paperclipai/paperclip-runner", binaryContractVersion: 2,
            durableSessionCapabilities: ["unlimited_runtime", "connection_lease_renewal"], prpTransportModes: ["listen_ws"],
            providerPacks: [{ root: "/opt/paperclip-runner/provider-pack", manifest: admitted, immutable: true }],
          }) };
          if (request.args[0] === "-e" || request.args[0] === "--version") return { exitCode: 0, timedOut: false, stderr: "", stdout: request.args[0] === "--version" ? "1.18.34" : "" };
          const script = request.args[1];
          const stdout = script.includes("base64") ? Buffer.from(JSON.stringify({ ...identity, lifecycle: "running" })).toString("base64")
            : script.includes("cat --") ? `nonce\n123\n2026-09-19T10:00:00.000Z\n${identity.runnerInstanceId}\nlinux:abcd-1234:100\n` : "";
          return { stdout, stderr: "", exitCode: 0, timedOut: false };
        });
        const recoveryInput: Parameters<typeof createRunnerdBackend>[0] = { db: leaseDb(remoteExecution), execution: remoteExecution,
          runnerInstanceId: identity.runnerInstanceId, runnerIngressAuthorized: true,
          ...(opencode ? { runnerEnvironment: configuredEnvironmentProjection({ PAPERCLIP_OPENCODE_PERFORMANCE_DIAGNOSTICS: "1" }) } : {}),
          runnerExecutionTarget: { kind: "remote", transport: "sandbox", remoteCwd: "/workspace",
            environmentId: "environment", leaseId: "lease", providerKey: "daytona", effectiveCapabilities: { runnerWebSocketIngress: true },
            runner: { execute: recoveryExecute, syncIn: vi.fn(async () => undefined), syncOut: vi.fn(async () => undefined) },
            sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId: "sandbox" } } as never,
          restartRecovery: { kind: "reattach_remote_runner", runId: remoteExecution.binding.runId,
            leaseOwner: "controller", controllerGeneration: 2, providerAttempt: 1, restartKind: "graceful", recoveryRequestId: null,
            remote: { providerLeaseId: "sandbox", remoteCwd: "/workspace" } },
        };
        // Staging failure (OpenCode and ACPX): a same-run
        // retry under a persisted runner artifact found the runner settled and
        // exited. Nothing is adopted, so the transport relaunches it from its
        // durable state and needs the admitted provider pack's launch inputs.
        const settledExecute = vi.fn(async (request: { args: string[] }) => {
          if (request.args[2] === "paperclip-runner-recovery-check") return { exitCode: 45, timedOut: false, stderr: "", stdout: "" };
          if (request.args[1]?.includes("base64")) return { exitCode: 0, timedOut: false, stderr: "", stdout: Buffer.from(JSON.stringify({
            ...identity, lifecycle: "suspended", outbox: [], pendingTerminalDelivery: null, pendingProviderCleanup: null, warmTransition: null,
          })).toString("base64") };
          return recoveryExecute(request);
        });
        const settledTarget = { ...(recoveryInput.runnerExecutionTarget as unknown as Record<string, unknown>),
          runner: { execute: settledExecute, syncIn: vi.fn(async () => undefined), syncOut: vi.fn(async () => undefined) } };
        await createRunnerdBackend({ ...recoveryInput, runnerExecutionTarget: settledTarget as never,
          controllerPersistence: { bootId: "replacement-controller", runnerArtifact: artifact } });
        state.createBackend.mock.calls.at(-1)![1].codexTransportFactory!();
        const relaunched = state.createTransport.mock.calls.at(-1)![0] as RunnerTransportOptions;
        expect(relaunched.adoptExistingRunner).toBeUndefined();
        expect(relaunched).toMatchObject({ providerPackAuthorityDigest: admitted.digest, runnerArtifact: artifact,
          providerNodeCommandSha256: admitted.payload.artifacts.nodeCommand.sha256,
          ...(opencode
            ? { opencodeCommand: `/opt/paperclip-runner/provider-pack/${admitted.payload.artifacts.opencodeExecutable.path}`,
              opencodeCommandSha256: admitted.payload.artifacts.opencodeExecutable.sha256 }
            : { acpxSidecarSha256: (admitted.payload.artifacts as Record<string, { sha256: string }>).acpxSidecar.sha256 }) });
        for (const restricted of [true, false]) {
          const restore = setHostProcessRestriction(() => restricted);
          await createRunnerdBackend({ ...recoveryInput, runnerExecutionTarget: settledTarget as never,
            controllerPersistence: { bootId: "replacement-controller", runnerArtifact: artifact } }).finally(restore);
          state.createBackend.mock.calls.at(-1)![1].codexTransportFactory!();
          expect((state.createTransport.mock.calls.at(-1)![0] as RunnerTransportOptions).inheritControllerNetworkSettings).toBe(!restricted);
        }
        if (opencode) {
          // Staging failure after an upgrade: the run first launched OpenCode
          // from its admitted artifact root. The relaunched Runner replays that
          // launch, so it must get the same root, not the provider pack root.
          const launchRoot = `/home/runtime-account/.paperclip-runtime/paperclip-runner/provider-artifacts/${admitted.digest.slice(7)}`;
          const artifactReceipt = { schema: "paperclip.native-provider-artifacts.v1" as const, artifactId: randomUUID(),
            closureDigest: "sha256:" + "9".repeat(64), providerPackDigest: admitted.digest, manifest: admitted, launchRoot, accountUid: 1000 };
          const storageMode = vi.spyOn(harnessStorage, "durableNativeHarnessStorage").mockReturnValue({} as never);
          const backupOwner = vi.spyOn(harnessStorage, "nativeHarnessBackupOwner").mockResolvedValue({} as never);
          const restore = vi.spyOn(providerArtifactStorage, "restoreNativeProviderArtifacts").mockImplementation(restoreArtifactFixture);
          onTestFinished(() => { storageMode.mockRestore(); backupOwner.mockRestore(); restore.mockRestore(); });
          const artifactExecute = vi.fn(async (request: { args: string[] }) => request.args?.[1]?.startsWith("const os=require")
            ? { exitCode: 0, timedOut: false, stderr: "", stdout: JSON.stringify({ home: "/home/runtime-account", uid: 1000 }) }
            : settledExecute(request));
          await createRunnerdBackend({ ...recoveryInput,
            runnerExecutionTarget: { ...settledTarget, runner: { execute: artifactExecute,
              syncIn: vi.fn(async () => undefined), syncOut: vi.fn(async () => undefined) } } as never,
            controllerPersistence: { bootId: "replacement-controller", runnerArtifact: artifact },
            providerPackAdmissionSource: { runId: remoteExecution.binding.runId, receipt: null, state: null, artifacts: artifactReceipt } });
          state.createBackend.mock.calls.at(-1)![1].codexTransportFactory!();
          expect(restore).toHaveBeenCalledWith(expect.objectContaining({ receipt: artifactReceipt }));
          expect(state.createTransport.mock.calls.at(-1)![0]).toMatchObject({ providerPackAuthorityDigest: admitted.digest,
            providerNodeCommand: `${launchRoot}/${admitted.payload.artifacts.nodeCommand.path}`,
            opencodeProxyPath: `${launchRoot}/${admitted.payload.artifacts.opencodeProxy.path}`,
            opencodeCommand: `${launchRoot}/${admitted.payload.artifacts.opencodeExecutable.path}` });
          storageMode.mockRestore();
          backupOwner.mockRestore();
          restore.mockRestore();
        }
        const recoveredBackend = await createRunnerdBackend(recoveryInput);
        state.createBackend.mock.calls.at(-1)![1].codexTransportFactory!();
        const recovered = state.createTransport.mock.calls.at(-1)![0];
        expect(recovered).toMatchObject({ providerPackAuthorityDigest: admitted.digest, runnerArtifact: artifact, adoptExistingRunner: { pid: 123 } });
        if (provider === "opencode") {
          const nativeIdentity = { ...remoteExecution.binding, sessionId: remoteExecution.session.normalizedSessionId! };
          const restored = { identity: () => nativeIdentity } as never;
          const checkpoint = { backendKind: "runner", identity: nativeIdentity, sessionId: nativeIdentity.sessionId } as never;
          Object.assign(state.createBackend.mock.results.at(-1)!.value, {
            recoverSession: async () => ({ recovered: true, session: restored }),
          });
          const result = await recoveredBackend.recoverSession!(checkpoint, { signal: new AbortController().signal });
          expect(result.recovered).toBe(true);
          expect(admittedNativeProviderPack(result.session!, nativeIdentity)).toBeNull();
          const storageMode = vi.spyOn(harnessStorage, "durableNativeHarnessStorage").mockReturnValue({} as never);
          const backupOwner = vi.spyOn(harnessStorage, "nativeHarnessBackupOwner").mockResolvedValue({} as never);
          const restoreArtifacts = vi.spyOn(providerArtifactStorage, "restoreNativeProviderArtifacts")
            .mockRejectedValue(new Error("Object storage must not gate a live runner reattachment"));
          const captureArtifacts = vi.spyOn(providerArtifactStorage, "retainNativeProviderArtifacts");
          onTestFinished(() => { storageMode.mockRestore(); backupOwner.mockRestore(); restoreArtifacts.mockRestore(); captureArtifacts.mockRestore(); });
          const legacyBackend = await createRunnerdBackend({ ...recoveryInput,
            controllerPersistence: { bootId: "replacement-controller", runnerArtifact: artifact } });
          await expect(legacyBackend.providerAdmissionPersisted?.()).resolves.toBeUndefined();
          expect(restoreArtifacts).not.toHaveBeenCalled();
          expect(captureArtifacts).not.toHaveBeenCalled();
          const legacy = { identity: () => nativeIdentity } as never;
          Object.assign(state.createBackend.mock.results.at(-1)!.value, {
            recoverSession: async () => ({ recovered: true, session: legacy }),
          });
          const legacyResult = await legacyBackend.recoverSession!(checkpoint, { signal: new AbortController().signal });
          expect(legacyResult.recovered).toBe(true);
          expect(admittedNativeProviderPack(legacyResult.session!, nativeIdentity)).toBeNull();
          const withPrior = new Proxy(recoveryInput.db, {
            get(target, key, receiver) {
              if (key !== "select") return Reflect.get(target, key, receiver);
              return (fields?: Record<string, unknown>) => fields && "receipt" in fields
                ? { from: () => ({ where: () => ({ limit: async () => [{ receipt: coldAdmission,
                  state: { ...nativeProviderPackAdmissionPending(randomUUID()), state: "verified" } }] }) }) }
                : target.select(fields as never);
            },
          });
          for (const pinned of [false, true]) {
            const knownBackend = await createRunnerdBackend({ ...recoveryInput, db: withPrior,
              ...(pinned ? { controllerPersistence: { bootId: "replacement-controller", runnerArtifact: artifact }, runnerRemoteBinaryPath: state.bundledRunnerBinary! } : {}) });
            const known = { identity: () => nativeIdentity } as never;
            Object.assign(state.createBackend.mock.results.at(-1)!.value, {
              recoverSession: async () => ({ recovered: true, session: known }),
            });
            const knownResult = await knownBackend.recoverSession!(checkpoint, { signal: new AbortController().signal });
            expect(knownResult.recovered).toBe(true);
            expect(admittedNativeProviderPack(knownResult.session!, nativeIdentity)).toEqual(coldAdmission);
            if (pinned) {
              const replacement = { identity: () => nativeIdentity } as never;
              const recoveredBackendMock = state.createBackend.mock.results.at(-1)!.value;
              state.createBackend.mockReturnValueOnce({ kind: "test", openSession: async () => replacement } as never);
              const freshPreparation = vi.spyOn(nativeExecutionDriver, "prepareNativeRemoteRunner").mockResolvedValue(undefined as never);
              onTestFinished(() => freshPreparation.mockRestore());
              const replaced = await knownBackend.openReplacementSession!({ identity: nativeIdentity }, checkpoint);
              expect(freshPreparation).toHaveBeenCalled();
              expect(replaced).toBe(replacement);
              expect(state.createBackend.mock.results.at(-1)!.value).not.toBe(recoveredBackendMock);
              expect(admittedNativeProviderPack(replaced, nativeIdentity)).toBeNull();
            }
          }
        }
      }
    } finally {
      state.bundledPackManifestPath = null; state.bundledRunnerBinary = null;
      await rm(root, { recursive: true, force: true });
    }
  });

  it("accepts a fully digested pack and rejects artifact tampering", async () => {
    const root = await mkdtemp(join(tmpdir(), "paperclip-provider-pack-"));
    await mkdir(join(root, "dist", "cli"), { recursive: true });
    await mkdir(join(root, "node_modules", "node", "bin"), { recursive: true });
    await mkdir(join(root, "node_modules", ".bin"), { recursive: true });
    await mkdir(join(root, "node_modules", "opencode-ai", "bin"), {
      recursive: true,
    });
    const proxy = "export const proxy = true;\n";
    const sidecar = "export const sidecar = true;\n";
    const node = "provider-node\n";
    const lockfile = "lockfileVersion: '9.0'\n";
    const opencodeCommand = "#!/bin/sh\n";
    const opencodeExecutable = "opencode-binary\n";
    const grokLauncher = "grok-binary\n";
    await mkdir(join(root, "dist/providers/grok"), { recursive: true });
    await writeFile(join(root, "dist/providers/grok/launcher.cjs"), grokLauncher);
    await writeFile(
      join(root, "dist", "cli", "opencode-app-server-proxy.cjs"),
      proxy,
    );
    await writeFile(
      join(root, "dist", "cli", "acpx-runtime-sidecar.cjs"),
      sidecar,
    );
    await writeFile(join(root, "node_modules", "node", "bin", "node"), node);
    await writeFile(join(root, "pnpm-lock.yaml"), lockfile);
    await writeFile(
      join(root, "node_modules", ".bin", "opencode"),
      opencodeCommand,
    );
    await writeFile(
      join(root, "node_modules", "opencode-ai", "bin", "opencode.exe"),
      opencodeExecutable,
    );
    const digest = (value: string) =>
      `sha256:${createHash("sha256").update(value).digest("hex")}`;
    const proxySha = `sha256:${createHash("sha256").update(proxy).digest("hex")}`;
    const sidecarSha = `sha256:${createHash("sha256").update(sidecar).digest("hex")}`;
    const payload = {
      pins: {
        nodeMinimum: "24.11.0",
        codex: "0.177.4",
        opencode: "1.18.34",
        acpx: "0.22.0",
        claudeAcp: "0.73.0",
        codexAcp: "1.6.2",
        grok: "1.0.13",
      },
      target: { platform: "linux", architecture: "x64" },
      runnerSourceRevision: "1".repeat(40),
      distDigest: sha256DirectoryTree(join(root, "dist")),
      bridgeDigest: "",
      acpxProfileDigests: {
        grok: QUALIFIED_ACPX_PROFILES.grok.commandDigest,
        claude:
          "sha256:9d73d1f0f121fb96cc8badb28c22d5bff02d8582eb2e40360a81c189e1b9422a",
        codex:
          "sha256:443491f4e814501a5dc47347e4510e84faeec9c9382e2d4e53bfe69386d5aabc",
      },
      artifacts: {
        grokLauncher: { path: "dist/providers/grok/launcher.cjs", sha256: digest(grokLauncher) },
        nodeCommand: {
          path: "node_modules/node/bin/node",
          sha256: digest(node),
        },
        productionLock: { path: "pnpm-lock.yaml", sha256: digest(lockfile) },
        opencodeCommand: {
          path: "node_modules/.bin/opencode",
          sha256: digest(opencodeCommand),
        },
        opencodeExecutable: {
          path: "node_modules/opencode-ai/bin/opencode.exe",
          sha256: digest(opencodeExecutable),
        },
        opencodeProxy: {
          path: "dist/cli/opencode-app-server-proxy.cjs",
          sha256: proxySha,
        },
        acpxSidecar: {
          path: "dist/cli/acpx-runtime-sidecar.cjs",
          sha256: sidecarSha,
        },
      },
    };
    payload.bridgeDigest = `sha256:${createHash("sha256")
      .update(proxySha)
      .update("\n")
      .update(sidecarSha)
      .update("\n")
      .update(payload.distDigest)
      .digest("hex")}`;
    const writeManifest = async () =>
      writeFile(
        join(root, "provider-pack.json"),
        JSON.stringify({
          schema: "paperclip-runner/remote-provider-pack/v1",
          digest: `sha256:${createHash("sha256").update(canonical(payload)).digest("hex")}`,
          payload,
        }),
      );
    await writeManifest();
    expect(readRemoteProviderPackManifest(root).payload.pins.opencode).toBe(
      "1.18.34",
    );
    // Both execution and setup Test consume this same normal installer. Reuse
    // the complete controller fixture here instead of inventing a thin pack.
    const selectedPack = resolveRemoteProviderPackSource(root);
    for (const mode of ["staged", "preinstalled", "uploaded", "failed-final", "missing-transport"] as const) {
      let transferred = false;
      const syncIn = vi.fn(async (operations: { files: { sourcePath?: string; targetPath: string; kind: string }[] }[]) => {
        expect(operations[0]?.files[0]).toMatchObject({ sourcePath: root,
          targetPath: "/workspace/.paperclip-runtime/paperclip-runner/provider-pack", kind: "directory" });
        transferred = true;
        return { operations: [] };
      });
      const execute = vi.fn(async (command: { command: string; args?: string[]; timeoutMs?: number }) => {
        expect(command.timeoutMs).toBeGreaterThan(0);
        // Smarty seam: only the stale-pack delete gets 120 s (a 3 GB tree on a busy sandbox); every other command stays <= 30 s.
        if (command.args?.[1]?.startsWith("rm -rf -- ")) expect(command.timeoutMs).toBe(120_000);
        else expect(command.timeoutMs).toBeLessThanOrEqual(30_000);
        const verification = command.args?.[0] === "-e";
        const packRoot = command.args?.[2];
        const valid = mode === "staged" || mode === "preinstalled" && packRoot === "/opt/paperclip-runner/provider-pack"
          || transferred && mode !== "failed-final";
        return { pid: null, startedAt: null, exitCode: verification && !valid ? 1 : 0, timedOut: false, signal: null,
          stdout: command.args?.[0] === "--version" ? "1.18.34\n"
            : command.args?.some(value => value.includes("for candidate in")) ? "/opt/paperclip-runner/provider-pack\n" : "",
          stderr: verification && !valid ? "manifest mismatch" : "" };
      });
      const runner = { execute, ...(mode === "missing-transport" ? {} : { syncIn }) };
      const preparation = prepareRemoteProviderPackOnTarget({
        target: { kind: "remote", transport: "sandbox", remoteCwd: "/workspace", runner } as never,
        runner, configuredProviderPackRoot: selectedPack.configuredRoot, manifest: selectedPack.manifest,
      });
      if (mode === "failed-final") await expect(preparation).rejects.toThrow("provider pack verification");
      else if (mode === "missing-transport") await expect(preparation).rejects.toThrow("transport cannot stage a provider pack");
      else await expect(preparation).resolves.toMatchObject({ source: mode, root: "/workspace/.paperclip-runtime/paperclip-runner/provider-pack",
        manifest: selectedPack.manifest });
      expect(syncIn).toHaveBeenCalledTimes(mode === "uploaded" || mode === "failed-final" ? 1 : 0);
    }
    {
      let sshTransferred = false;
      const streamSpy = vi.spyOn(adapterSsh, "streamDirectoryToSsh").mockImplementation(async (call) => {
        expect(call.spec).toMatchObject({ host: "remote-host.example", username: "runner" });
        expect(call).toMatchObject({
          sourceDir: root,
          targetDir: "/Users/runner/workspace/.paperclip-runtime/paperclip-runner/provider-pack",
          mode: 0o700,
        });
        sshTransferred = true;
      });
      try {
        const sshExecute = vi.fn(async (command: { command: string; args?: string[]; timeoutMs?: number }) => {
          expect(command.timeoutMs).toBeGreaterThan(0);
          // Fork seam (provider-pack-upload.ts, stale-pack delete): only the stale-pack delete gets 120 s; every other command stays <= 30 s.
          if (command.args?.[1]?.startsWith("rm -rf -- ")) expect(command.timeoutMs).toBe(120_000);
          else expect(command.timeoutMs).toBeLessThanOrEqual(30_000);
          const verification = command.args?.[0] === "-e";
          return {
            pid: null,
            startedAt: null,
            exitCode: verification && !sshTransferred ? 1 : 0,
            timedOut: false,
            signal: null,
            stdout: command.args?.[0] === "--version" ? "1.18.34\n" : "",
            stderr: verification && !sshTransferred ? "manifest mismatch" : "",
          };
        });
        const sshRunner = { execute: sshExecute };
        const sshSpec = {
          host: "remote-host.example",
          port: 22,
          username: "runner",
          remoteWorkspacePath: "/Users/runner/workspace",
          privateKey: null,
          knownHosts: null,
          strictHostKeyChecking: true,
        };
        await expect(
          prepareRemoteProviderPackOnTarget({
            target: {
              kind: "remote",
              transport: "ssh",
              remoteCwd: "/Users/runner/workspace",
              spec: sshSpec,
              runner: sshRunner,
            } as never,
            runner: sshRunner,
            configuredProviderPackRoot: selectedPack.configuredRoot,
            manifest: selectedPack.manifest,
          }),
        ).resolves.toMatchObject({
          source: "uploaded",
          root: "/Users/runner/workspace/.paperclip-runtime/paperclip-runner/provider-pack",
          manifest: selectedPack.manifest,
        });
        expect(streamSpy).toHaveBeenCalledTimes(1);
        expect(
          sshExecute.mock.calls.some(([command]) => command.args?.[2] === "paperclip-ssh-provider-pack-cache-populate"),
        ).toBe(true);
        const expectedDigestHex = selectedPack.manifest.digest.replace(/^sha256:/, "");
        const cachedPackRoot = `/Users/runner/.local/share/paperclip-runner/cache/provider-pack/${expectedDigestHex}`;
        const secondWorkspaceExecute = vi.fn(async (command: { command: string; args?: string[]; timeoutMs?: number }) => {
          expect(command.timeoutMs).toBeGreaterThan(0);
          // Fork seam (provider-pack-upload.ts, stale-pack delete): only the stale-pack delete gets 120 s.
          if (command.args?.[1]?.startsWith("rm -rf -- ")) expect(command.timeoutMs).toBe(120_000);
          else expect(command.timeoutMs).toBeLessThanOrEqual(30_000);
          if (command.args?.[2] === "paperclip-ssh-provider-pack-discover") {
            return { pid: null, startedAt: null, exitCode: 0, timedOut: false, signal: null, stdout: `${cachedPackRoot}\n`, stderr: "" };
          }
          const verification = command.args?.[0] === "-e";
          const packRoot = command.args?.[2];
          return {
            pid: null,
            startedAt: null,
            exitCode: verification && packRoot !== cachedPackRoot ? 1 : 0,
            timedOut: false,
            signal: null,
            stdout: command.args?.[0] === "--version" ? "1.18.34\n" : "",
            stderr: verification && packRoot !== cachedPackRoot ? "manifest mismatch" : "",
          };
        });
        const secondSshRunner = { execute: secondWorkspaceExecute };
        await expect(
          prepareRemoteProviderPackOnTarget({
            target: {
              kind: "remote",
              transport: "ssh",
              remoteCwd: "/Users/runner/workspace-2",
              spec: { ...sshSpec, remoteWorkspacePath: "/Users/runner/workspace-2" },
              runner: secondSshRunner,
            } as never,
            runner: secondSshRunner,
            configuredProviderPackRoot: selectedPack.configuredRoot,
            manifest: selectedPack.manifest,
          }),
        ).resolves.toMatchObject({
          source: "preinstalled",
          root: "/Users/runner/workspace-2/.paperclip-runtime/paperclip-runner/provider-pack",
          manifest: selectedPack.manifest,
        });
        expect(streamSpy).toHaveBeenCalledTimes(1);
        expect(
          secondWorkspaceExecute.mock.calls.some(([command]) => command.args?.[2] === "paperclip-ssh-provider-pack-cache-install"),
        ).toBe(true);
        let repairedUpload = false;
        const repairExecute = vi.fn(async (command: { command: string; args?: string[]; timeoutMs?: number }) => {
          expect(command.timeoutMs).toBeGreaterThan(0);
          // Fork seam (provider-pack-upload.ts, stale-pack delete): only the stale-pack delete gets 120 s.
          if (command.args?.[1]?.startsWith("rm -rf -- ")) expect(command.timeoutMs).toBe(120_000);
          else expect(command.timeoutMs).toBeLessThanOrEqual(30_000);
          if (command.args?.[2] === "paperclip-ssh-provider-pack-discover") {
            return { pid: null, startedAt: null, exitCode: 0, timedOut: false, signal: null, stdout: `${cachedPackRoot}\n`, stderr: "" };
          }
          const verification = command.args?.[0] === "-e";
          const packRoot = command.args?.[2];
          if (verification && packRoot === cachedPackRoot) {
            return { pid: null, startedAt: null, exitCode: 1, timedOut: false, signal: null, stdout: "", stderr: "corrupted cached pack" };
          }
          return {
            pid: null,
            startedAt: null,
            exitCode: verification && !repairedUpload ? 1 : 0,
            timedOut: false,
            signal: null,
            stdout: command.args?.[0] === "--version" ? "1.18.34\n" : "",
            stderr: verification && !repairedUpload ? "manifest mismatch" : "",
          };
        });
        streamSpy.mockImplementationOnce(async () => { repairedUpload = true; });
        const repairRunner = { execute: repairExecute };
        await expect(
          prepareRemoteProviderPackOnTarget({
            target: {
              kind: "remote",
              transport: "ssh",
              remoteCwd: "/Users/runner/workspace-3",
              spec: { ...sshSpec, remoteWorkspacePath: "/Users/runner/workspace-3" },
              runner: repairRunner,
            } as never,
            runner: repairRunner,
            configuredProviderPackRoot: selectedPack.configuredRoot,
            manifest: selectedPack.manifest,
          }),
        ).resolves.toMatchObject({
          source: "uploaded",
          root: "/Users/runner/workspace-3/.paperclip-runtime/paperclip-runner/provider-pack",
        });
        const repairPopulate = repairExecute.mock.calls.find(([command]) => command.args?.[2] === "paperclip-ssh-provider-pack-cache-populate")?.[0];
        expect(repairPopulate?.args?.[7]).toBe("1");
      } finally {
        streamSpy.mockRestore();
      }
    }
    const cursorPath = "provider-assets/cursor/linux-x64";
    await mkdir(join(root, cursorPath), { recursive: true });
    await writeFile(join(root, cursorPath, "runtime"), "pinned Cursor runtime");
    const cursor = { version: QUALIFIED_ACPX_PROFILES.cursor.agentServerVersion, profileDigest: QUALIFIED_ACPX_PROFILES.cursor.commandDigest,
      closureDigest: `sha256:${CURSOR_DISTRIBUTION_PINS["linux-x64"].closureSha256}`, qualification: "qualified", path: cursorPath,
      sha256: sha256DirectoryTree(join(root, cursorPath)) };
    Object.assign(payload, { providers: { cursor } });
    await writeManifest();
    expect(readRemoteProviderPackManifest(root).payload.providers?.cursor?.version).toBe(QUALIFIED_ACPX_PROFILES.cursor.agentServerVersion);
    // The run path streams the same checks off the event loop.
    await expect(verifyRemoteProviderPackManifest(root)).resolves.toEqual(readRemoteProviderPackManifest(root));
    const releaseMetadata = await mkdtemp(join(tmpdir(), "paperclip-image-identity-"));
    const manifestPath = join(releaseMetadata, "provider-pack.json");
    await cp(join(root, "provider-pack.json"), manifestPath);
    expect(readBundledRemoteProviderPackManifest(manifestPath).digest).toBe(readRemoteProviderPackManifest(root).digest);
    // Rehashing an internally valid old pack must not admit a different release.
    for (const field of ["version", "profileDigest", "closureDigest"] as const) {
      const previous = cursor[field];
      Object.assign(cursor, { [field]: field === "version" ? "older-cursor" : digest(`old-${field}`) });
      await writeManifest(); await cp(join(root, "provider-pack.json"), manifestPath);
      expect(() => readRemoteProviderPackManifest(root)).toThrow("Cursor profile or closure");
      expect(() => readBundledRemoteProviderPackManifest(manifestPath)).toThrow("Cursor profile or closure");
      Object.assign(cursor, { [field]: previous });
    }
    await writeManifest(); await cp(join(root, "provider-pack.json"), manifestPath);
    // A metadata-only release identity is never accepted as a host asset tree.
    expect(() => readRemoteProviderPackManifest(releaseMetadata)).toThrow();
    const originalTarget = payload.target;
    payload.target = { platform: "darwin", architecture: "arm64" };
    await writeManifest(); await cp(join(root, "provider-pack.json"), manifestPath);
    expect(() => readBundledRemoteProviderPackManifest(manifestPath)).toThrow();
    payload.target = originalTarget; await writeManifest();
    await rm(releaseMetadata, { recursive: true, force: true });
    await writeFile(join(root, cursorPath, "runtime"), "substitute Cursor runtime");
    expect(() => readRemoteProviderPackManifest(root)).toThrow("asset tree digest mismatch");
    await expect(verifyRemoteProviderPackManifest(root)).rejects.toThrow("asset tree digest mismatch");
    await writeFile(join(root, cursorPath, "runtime"), "pinned Cursor runtime");
    const kimiPath = "provider-assets/kimi/linux-x64";
    await mkdir(join(root, kimiPath), { recursive: true });
    await writeFile(join(root, kimiPath, "runtime"), "pinned Kimi runtime");
    const kimi = { version: QUALIFIED_ACPX_PROFILES.kimi.agentServerVersion,
      profileDigest: QUALIFIED_ACPX_PROFILES.kimi.commandDigest,
      closureDigest: `sha256:${KIMI_DISTRIBUTION_CLOSURE_SHA256["linux-x64"]}`,
      qualification: "qualified", path: kimiPath, sha256: sha256DirectoryTree(join(root, kimiPath)) };
    Object.assign(payload, { providers: { cursor, kimi } });
    await mkdir(releaseMetadata, { recursive: true });
    const writeKimiManifest = async () => {
      await writeManifest();
      await cp(join(root, "provider-pack.json"), manifestPath);
    };
    await writeKimiManifest();
    expect(readRemoteProviderPackManifest(root).payload.providers?.kimi).toEqual(kimi);
    expect(readBundledRemoteProviderPackManifest(manifestPath).payload.providers?.kimi?.qualification).toBe("qualified");
    for (const field of ["version", "profileDigest", "closureDigest"] as const) {
      const previous = kimi[field];
      kimi[field] = field === "version" ? "older-kimi" : digest(`old-kimi-${field}`);
      await writeKimiManifest();
      expect(() => readRemoteProviderPackManifest(root)).toThrow("Kimi profile or closure");
      expect(() => readBundledRemoteProviderPackManifest(manifestPath)).toThrow("Kimi profile or closure");
      kimi[field] = previous;
    }
    kimi.closureDigest = `sha256:${KIMI_DISTRIBUTION_CLOSURE_SHA256["darwin-arm64"]}`;
    await writeKimiManifest();
    expect(() => readBundledRemoteProviderPackManifest(manifestPath)).toThrow("Kimi profile or closure");
    kimi.closureDigest = `sha256:${KIMI_DISTRIBUTION_CLOSURE_SHA256["linux-x64"]}`;
    for (const target of [{ platform: "linux", architecture: "arm64" }, { platform: "darwin", architecture: "arm64" }]) {
      payload.target = target;
      kimi.path = `provider-assets/kimi/${target.platform}-${target.architecture}`;
      Object.assign(payload, { providers: {} });
      await writeKimiManifest();
      expect(() => readBundledRemoteProviderPackManifest(manifestPath)).toThrow("bundled image pack must target linux-x64");
    }
    payload.target = originalTarget;
    kimi.path = kimiPath;
    Object.assign(payload, { providers: { cursor, kimi } });
    kimi.qualification = "pending";
    await writeKimiManifest();
    expect(() => readBundledRemoteProviderPackManifest(manifestPath)).toThrow("invalid candidate identity");
    kimi.qualification = "qualified";
    Object.assign(payload, { providers: { cursor, kimi }, candidateProviders: { kimi } });
    await writeKimiManifest();
    expect(() => readBundledRemoteProviderPackManifest(manifestPath)).toThrow("Kimi profile or closure");
    Object.assign(payload, { providers: { cursor, kimi } });
    Reflect.deleteProperty(payload, "candidateProviders");
    await writeKimiManifest();
    await writeFile(join(root, kimiPath, "runtime"), "substitute Kimi runtime");
    expect(() => readRemoteProviderPackManifest(root)).toThrow("candidate asset tree digest mismatch");
    await writeFile(join(root, kimiPath, "runtime"), "pinned Kimi runtime");
    // Google Antigravity image pack contract: the patched Linux closure under
    // candidateProviders while pending, under providers after the flip, never both.
    const antigravityPath = "provider-assets/antigravity/linux-x64";
    await mkdir(join(root, antigravityPath), { recursive: true });
    await writeFile(join(root, antigravityPath, "agy"), "pinned Antigravity runtime");
    const antigravity = { version: QUALIFIED_ACPX_PROFILES.antigravity.agentServerVersion,
      profileDigest: QUALIFIED_ACPX_PROFILES.antigravity.commandDigest,
      closureDigest: `sha256:${antigravityPack.linuxClosure}`, qualification: "pending", path: antigravityPath,
      sha256: sha256DirectoryTree(join(root, antigravityPath)) };
    try {
      const inventories = payload as unknown as Record<"providers" | "candidateProviders", Record<string, unknown>>;
      for (const released of [false, true]) {
        antigravityPack.released = released;
        antigravity.qualification = released ? "qualified" : "pending";
        const [admitted, refused] = released ? ["providers", "candidateProviders"] as const : ["candidateProviders", "providers"] as const;
        Object.assign(payload, { providers: { cursor, kimi }, candidateProviders: {} });
        Object.assign(inventories[admitted], { antigravity });
        await writeKimiManifest();
        expect(readRemoteProviderPackManifest(root).payload[admitted]?.antigravity).toEqual(antigravity);
        expect(readBundledRemoteProviderPackManifest(manifestPath).payload[admitted]?.antigravity?.qualification)
          .toBe(released ? "qualified" : "pending");
        Object.assign(payload, { providers: { cursor, kimi }, candidateProviders: {} });
        Object.assign(inventories[refused], { antigravity: { ...antigravity, qualification: "pending" } });
        await writeKimiManifest();
        expect(() => readRemoteProviderPackManifest(root)).toThrow("runner_remote_provider_artifact_incompatible: Antigravity is listed under the wrong pack inventory");
        Object.assign(payload, { providers: { cursor, kimi, antigravity }, candidateProviders: { antigravity } });
        await writeKimiManifest();
        expect(() => readRemoteProviderPackManifest(root)).toThrow("runner_remote_provider_artifact_incompatible");
        for (const closureDigest of [digest("stale-closure"),
          `sha256:${distributions.platforms["darwin-arm64"].closureSha256}`, digest("other-closure")]) {
          Object.assign(payload, { providers: { cursor, kimi }, candidateProviders: {} });
          Object.assign(inventories[admitted], { antigravity: { ...antigravity, closureDigest } });
          await writeKimiManifest();
          expect(() => readRemoteProviderPackManifest(root)).toThrow("runner_remote_provider_artifact_incompatible: Antigravity closure is not this release's patched closure");
        }
        Object.assign(payload, { providers: { cursor, kimi }, candidateProviders: {} });
        Object.assign(inventories[admitted], { antigravity: { ...antigravity, version: "0.0.1" } });
        await writeKimiManifest();
        expect(() => readRemoteProviderPackManifest(root)).toThrow("runner_remote_provider_artifact_incompatible: Antigravity profile does not match this release");
        Object.assign(payload, { providers: { cursor, kimi }, candidateProviders: {} });
        Object.assign(inventories[admitted], { antigravity });
        await writeKimiManifest();
        await writeFile(join(root, antigravityPath, "agy"), "tampered Antigravity runtime");
        expect(() => readRemoteProviderPackManifest(root)).toThrow("runner_remote_provider_artifact_incompatible: candidate asset tree digest mismatch");
        await writeFile(join(root, antigravityPath, "agy"), "pinned Antigravity runtime");
      }
      // Until the Linux runtime is pinned, no Antigravity image pack verifies.
      antigravityPack.linuxClosure = "";
      await writeKimiManifest();
      expect(() => readRemoteProviderPackManifest(root)).toThrow("Antigravity closure is not this release's patched closure");
    } finally {
      antigravityPack.released = false; antigravityPack.linuxClosure = "b".repeat(64);
      Object.assign(payload, { providers: { cursor, kimi } });
      Reflect.deleteProperty(payload, "candidateProviders");
      await writeKimiManifest();
    }
    const threeCandidates = { cursor,
      pi: { ...kimi, version: "1.0.0", qualification: "qualified", path: "provider-assets/pi/linux-x64" },
      copilot: { ...kimi, qualification: "pending", version: QUALIFIED_ACPX_PROFILES.copilot.agentServerVersion,
        profileDigest: QUALIFIED_ACPX_PROFILES.copilot.commandDigest,
        closureDigest: "sha256:a3d8f4367cfa1694d79e3f8b7930b6fbfe42a229c272b375b11951d631db8d07",
        path: "provider-assets/copilot/linux-x64" } };
    for (const candidate of [threeCandidates.pi, threeCandidates.copilot]) {
      await mkdir(join(root, candidate.path), { recursive: true });
      await writeFile(join(root, candidate.path, "runtime"), "candidate runtime");
      candidate.sha256 = sha256DirectoryTree(join(root, candidate.path));
    }
    Object.assign(payload, { candidateProviders: threeCandidates });
    await writeKimiManifest();
    expect(Object.keys(readRemoteProviderPackManifest(root).payload.candidateProviders!)).toHaveLength(3);
    Object.assign(payload, { candidateProviders: { ...threeCandidates, unknown: kimi, other: kimi } });
    await writeKimiManifest();
    expect(() => readBundledRemoteProviderPackManifest(manifestPath)).toThrow("invalid candidate inventory");
    Object.assign(payload, { candidateProviders: { unknown: kimi } });
    await writeKimiManifest();
    expect(() => readBundledRemoteProviderPackManifest(manifestPath)).toThrow("invalid candidate identity");
    await rm(releaseMetadata, { recursive: true, force: true });
    const candidatePath = "provider-assets/pi/linux-x64";
    await mkdir(join(root, candidatePath), { recursive: true });
    await writeFile(join(root, candidatePath, "runtime"), "pinned runtime");
    const candidates = { pi: { version: "1.0.0", profileDigest: digest("profile"),
      closureDigest: digest("closure"), qualification: "qualified", path: candidatePath,
      sha256: sha256DirectoryTree(join(root, candidatePath)) } };
    Object.assign(payload, { candidateProviders: candidates });
    await writeManifest();
    expect(readRemoteProviderPackManifest(root).payload.candidateProviders?.pi?.qualification).toBe("qualified");
    // The normal pack builder publishes Pi in both inventories. A Pi image
    // must pass the same reader used by real remote runtime preparation.
    Object.assign(payload, { providers: { cursor, pi: candidates.pi } });
    await writeManifest();
    expect(readRemoteProviderPackManifest(root).payload.providers?.pi?.qualification).toBe("qualified");
    await mkdir(releaseMetadata, { recursive: true });
    await cp(join(root, "provider-pack.json"), manifestPath);
    expect(readBundledRemoteProviderPackManifest(manifestPath).payload.providers?.pi?.qualification).toBe("qualified");
    Object.assign(payload, { providers: { cursor } });
    await rm(releaseMetadata, { recursive: true, force: true });
    await writeManifest();
    await writeFile(join(root, candidatePath, "runtime"), "substitute runtime");
    expect(() => readRemoteProviderPackManifest(root)).toThrow("candidate asset tree digest mismatch");
    await writeFile(join(root, candidatePath, "runtime"), "pinned runtime");
    candidates.pi.qualification = "pending";
    await writeManifest();
    expect(() => readRemoteProviderPackManifest(root)).toThrow("invalid candidate identity");
    candidates.pi.qualification = "qualified";
    for (const invalid of [{ path: "../outside" }, { qualification: "unknown" }]) {
      const original = { ...candidates.pi };
      Object.assign(candidates.pi, invalid);
      await writeManifest();
      expect(() => readRemoteProviderPackManifest(root)).toThrow("invalid candidate identity");
      candidates.pi = original;
    }
    for (const provider of ["cursor", "copilot"]) {
      Object.assign(candidates, { [provider]: { ...candidates.pi, path: `provider-assets/${provider}/linux-x64` } });
      await writeManifest();
      expect(() => readRemoteProviderPackManifest(root)).toThrow(provider === "cursor" ? "Cursor profile or closure does not match this release" : "invalid candidate identity");
      delete (candidates as Record<string, unknown>)[provider];
    }
    await writeManifest();
    for (const [artifactName, substituteName] of [
      ["nodeCommand", "productionLock"],
      ["opencodeExecutable", "opencodeCommand"],
      ["opencodeProxy", "acpxSidecar"],
      ["acpxSidecar", "opencodeProxy"],
    ] as const) {
      const original = payload.artifacts[artifactName];
      payload.artifacts[artifactName] = {
        ...payload.artifacts[substituteName],
      };
      await writeManifest();
      expect(() => readRemoteProviderPackManifest(root)).toThrow(
        /path must be/,
      );
      payload.artifacts[artifactName] = original;
    }
    await writeManifest();
    await writeFile(
      join(root, "dist", "cli", "opencode-app-server-proxy.cjs"),
      "tampered\n",
    );
    expect(() => readRemoteProviderPackManifest(root)).toThrow(
      "OpenCode proxy digest mismatch",
    );
    await writeFile(
      join(root, "dist", "cli", "opencode-app-server-proxy.cjs"),
      proxy,
    );
    await writeFile(
      join(root, "dist", "cli", "transitive-runtime.js"),
      "changed transitive module\n",
    );
    expect(() => readRemoteProviderPackManifest(root)).toThrow(
      "provider dist tree digest mismatch",
    );
    await rm(root, { recursive: true, force: true });
  });
});

const execution = {
  schema: "paperclip.native-execution-input.v1",
  provider: { kind: "codex", model: null },
  binding: {
    companyId: "company",
    runId: "run-native-cancel",
    issueId: "issue",
    agentId: "agent",
    executionWorkspaceId: "workspace",
  },
  task: {
    identifier: "PAP-NATIVE",
    title: "Exercise the native session",
    description: null,
    prompt: "Complete the native session test task.",
    workMode: "standard",
  },
  workspace: {
    cwd: "/tmp/paperclip-native-session-test",
    repoUrl: null,
    repoRef: null,
    branchName: null,
  },
  session: {
    normalizedSessionId: "session-native-cancel",
    driverKind: "codex_app_server",
    protocolVersion: 1,
    lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null },
  },
  completionContract: {
    id: "contract",
    sha256: "sha",
    schemaVersion: "paperclip.completion-contract.v1",
    contract: {
      revision: "1",
      objective: "Exercise the native session.",
      criteria: [{ id: "objective", requirement: "The session completes." }],
    },
  },
  interactionResponses: [],
  credentialBindings: [],
} as NativeExecutionInputV1;

type LeaseCoordinator = {
  controllerBootId?: string;
  controllerPid?: number;
  controllerGeneration?: number;
  recoveryState?: string;
  recoveryHistory?: Array<Record<string, unknown>>;
  runId: string;
  companyId: string;
  issueId: string;
  phase: string;
  attempt: number;
  leaseOwner: string | null;
  leaseExpiresAt: Date | null;
  resultId: string | null;
};

/** A backup-stamp write (Smarty seam, Astra T1): `coalesce(metadata, '{}') || $json` on the row's current metadata.
 * Returns whether it is that merge and the JSON it merges, which must be the stamp alone (the row's other keys stay). */
function stampMerge(metadata: unknown): { merges: boolean; set: unknown } {
  const chunks = (metadata as { queryChunks?: unknown[] } | null)?.queryChunks ?? [];
  const text = chunks.map(chunk => {
    const value = chunk && typeof chunk === "object" ? (chunk as { value?: unknown }).value : undefined;
    return Array.isArray(value) ? value.join("") : "";
  }).join("");
  const json = chunks.map(chunk => typeof chunk === "string" ? chunk
    : chunk && typeof chunk === "object" && typeof (chunk as { value?: unknown }).value === "string" ? (chunk as { value: string }).value : null)
    .find(value => typeof value === "string" && value.startsWith("{"));
  return { merges: /coalesce\(/.test(text) && /\|\|/.test(text), set: json ? JSON.parse(json) : undefined };
}

/** Fork: stands in for the receipt's write. It comes before the launch command goes out. */
function launchReceipt(execute: { mock: { calls: Array<Array<{ args?: string[] }>> } }) {
  const receipt = vi.spyOn(runEventWriter, "appendHeartbeatRunEvent").mockImplementation(async (_db, event) => {
    expect(event.eventType).toBe("native.runner_launch_sent");
    expect(execute.mock.calls.some(([command]) => command!.args?.[2] === "paperclip-runner-launch")).toBe(false);
    return { row: { seq: 1 }, disposition: "committed", highestContiguousSourceSeq: 1 } as never;
  });
  onTestFinished(() => receipt.mockRestore());
  return receipt;
}

function leaseDb(
  boundExecution: NativeExecutionInput = execution,
  coordinatorOverrides: Partial<LeaseCoordinator> = {},
  runResultJson: Record<string, unknown> = {},
  updates: Array<{ table: unknown; values: Record<string, unknown> }> = [],
  runnerProfileJson: Record<string, unknown> = {},
  runStatus = "running",
  priorAccountingEvents: PrpEvent[] = [],
  environmentLeaseRows: Array<Record<string, unknown>> = [],
): Db {
  const coordinator: LeaseCoordinator = {
    runId: boundExecution.binding.runId,
    companyId: boundExecution.binding.companyId,
    issueId: boundExecution.binding.issueId,
    phase: "observed",
    attempt: 0,
    leaseOwner: null,
    leaseExpiresAt: null,
    resultId: null,
    ...coordinatorOverrides,
  };
  const update = (table: unknown) => ({
    set: (values: Record<string, unknown>) => {
      return {
        where: () => {
          updates.push({ table, values });
          const result = Promise.resolve([]) as unknown as Promise<
            unknown[]
          > & {
            returning: () => Promise<Array<{ runId: string }>>;
          };
          result.returning = () =>
            Promise.resolve(table === environmentLeases && environmentLeaseRows.length > 0
              ? environmentLeaseRows.map(row => ({ ...row, runId: coordinator.runId }))
              : [{ runId: coordinator.runId, nextEventSeq: 2 }]);
          return result;
        },
      };
    },
  });
  const select = () => ({
    from: (table: unknown) => {
      const rows =
        table === nativeRunFinalizations
          ? [coordinator]
          : table === heartbeatRuns
            ? [
                {
                  id: boundExecution.binding.runId,
                  agentId: boundExecution.binding.agentId,
                  companyId: boundExecution.binding.companyId,
                  nativeIssueId: boundExecution.binding.issueId,
                  nativeSessionId: boundExecution.session.normalizedSessionId ?? `session-${boundExecution.binding.runId}`,
                  runnerInstanceId: "runner",
                  completionContractId: boundExecution.completionContract.id,
                  completionContractSha256: boundExecution.completionContract.sha256,
                  resultJson: runResultJson,
                  runnerProfileJson,
                  runtimeMode: "native",
                  status: runStatus,
                },
              ]
            : table === issues
              ? [
                  {
                    id: boundExecution.binding.issueId,
                    companyId: boundExecution.binding.companyId,
                    assigneeAgentId: boundExecution.binding.agentId,
                    status: "in_progress",
                    executionRunId: boundExecution.binding.runId,
                    checkoutRunId: null,
                  },
                ]
              : table === environmentLeases
                ? environmentLeaseRows
              : table === budgetReservations
                ? [{ id: "original-held-reservation" }]
              : table === activityLog
                ? [{ id: (runResultJson.nativeCancellation as Record<string, unknown> | undefined)?.intentAuditId }]
              : table === heartbeatRunEvents
                ? priorAccountingEvents.map((event, seq) => ({ seq, eventType: event.eventType, sourceSeq: event.sourceSeq, payload: { prpEvent: event } }))
                : [];
      const query = {
        then: Promise.resolve(rows).then.bind(Promise.resolve(rows)),
        leftJoin: () => query,
        where: () => query,
        orderBy: () => query,
        for: () => query,
        limit: () => query,
      };
      return query;
    },
  });
  const insert = (table: unknown) => ({
    values: (values: Record<string, unknown>) => {
      updates.push({ table, values });
      const query = { returning: async () => [values], onConflictDoUpdate: () => query, onConflictDoNothing: () => query,
        then: Promise.resolve([values]).then.bind(Promise.resolve([values])) };
      return query;
    },
  });
  const tx = {
    insert,
    execute: async () => [],
    select,
    update,
  };
  return {
    insert,
    select,
    transaction: async (operation: (transaction: Db) => Promise<unknown>) =>
      operation(tx as unknown as Db),
    update,
  } as unknown as Db;
}

function cancellationDb(options?: {
  runId?: string;
  coordinator?: {
    runId: string;
    assessmentId: string | null;
    decisionId?: string | null;
    phase?: string;
    failureCode?: string | null;
    companyId?: string;
    issueId?: string;
    resultId?: string | null;
    failureDetail?: Record<string, unknown> | null;
  } | null;
  status?: string;
  failResultJsonUpdateAt?: number;
  ownershipHeld?: boolean;
  resultJson?: Record<string, unknown>;
}) {
  const initialRun = {
    id: options?.runId ?? execution.binding.runId,
    agentId: execution.binding.agentId,
    companyId: execution.binding.companyId,
    nativeIssueId: execution.binding.issueId,
    runtimeMode: "native",
    status: options?.status ?? "running",
    ...(options?.ownershipHeld
      ? {
          status: "running",
          nativePhase: "terminal_failure",
          errorCode: "native_execution_ownership_unverified",
        }
      : {}),
    contextSnapshot: { issueId: "untrusted-context-issue" },
    resultJson: { staleSnapshot: true },
  };
  let currentResultJson: Record<string, unknown> = {
    durableReceipt: { operationId: "operation-1" },
    ...options?.resultJson,
  };
  const issue = {
    status: "in_progress",
    statusVersion: 3,
    lastStatusDecisionId: null,
  };
  const coordinator =
    options && "coordinator" in options
      ? options.coordinator
      : { runId: initialRun.id, assessmentId: null };
  let forUpdateCount = 0;
  let resultJsonUpdateCount = 0;
  const updates: Array<{ table: unknown; values: Record<string, unknown> }> =
    [];
  const select = vi.fn(() => ({
    from: (table: unknown) => {
      const rows =
        table === heartbeatRuns
          ? [{ ...initialRun, resultJson: currentResultJson }]
          : table === issues
            ? [issue]
            : table === nativeRunFinalizations && coordinator
              ? [coordinator]
              : [];
      const result = Promise.resolve(rows);
      type Query = {
        where: () => Query;
        for: () => Query;
        limit: () => Promise<typeof rows>;
      };
      const query = {} as Query;
      Object.assign(query, {
        where: () => query,
        for: () => {
          forUpdateCount += 1;
          return query;
        },
        limit: () => result,
      });
      return query;
    },
  }));
  const update = vi.fn((table: unknown) => ({
    set: (values: Record<string, unknown>) => ({
      where: () => {
        updates.push({ table, values });
        if (table === nativeRunFinalizations && coordinator) Object.assign(coordinator, values);
        const updatesResultJson = "resultJson" in values;
        if (updatesResultJson) resultJsonUpdateCount += 1;
        const shouldFail =
          updatesResultJson &&
          resultJsonUpdateCount === options?.failResultJsonUpdateAt;
        if (updatesResultJson && !shouldFail) {
          currentResultJson = values.resultJson as Record<string, unknown>;
        }
        const result = Promise.resolve([]) as unknown as Promise<unknown[]> & {
          returning: () => Promise<Array<{ id: string }>>;
        };
        result.returning = () =>
          shouldFail
            ? Promise.reject(new Error("post_dispatch_db_failure"))
            : Promise.resolve([{ id: initialRun.id }]);
        return result;
      },
    }),
  }));
  const tx = { select, update };
  const db = {
    select,
    update,
    transaction: async (operation: (transaction: Db) => Promise<unknown>) =>
      operation(tx as unknown as Db),
  } as unknown as Db;
  return {
    db,
    updates,
    getForUpdateCount: () => forUpdateCount,
    getResultJson: () => currentResultJson,
    getResultJsonUpdateCount: () => resultJsonUpdateCount,
    tx,
  };
}

describe("native startup cancellation fence", () => {
  it.each(["stop", "lease-loss"])("cancels the actual per-turn OpenCode code-source wait on %s before provider dispatch", async mode => {
    const root = await mkdtemp(join(tmpdir(), "native-pack-source-caller-"));
    const daemonPath = join(root, "paperclip-runnerd");
    const daemon = Buffer.alloc(64); daemon.set([0x7f, 0x45, 0x4c, 0x46, 2, 1]); daemon.writeUInt16LE(62, 18);
    await writeFile(daemonPath, daemon);
    const sha = "sha256:" + "a".repeat(64);
    const artifacts = Object.fromEntries(Object.entries({ grokLauncher: "dist/providers/grok/launcher.cjs", nodeCommand: "node_modules/node/bin/node",
      productionLock: "pnpm-lock.yaml", opencodeCommand: "node_modules/.bin/opencode", opencodeExecutable: "node_modules/opencode-ai/bin/opencode.exe",
      opencodeProxy: "dist/cli/opencode-app-server-proxy.cjs", acpxSidecar: "dist/cli/acpx-runtime-sidecar.cjs" }).map(([name, path]) => [name, { path, sha256: sha }]));
    const payload = { compatibility: PROVIDER_PACK_COMPATIBILITY, contractDigest: sha, target: { platform: "linux", architecture: "x64" }, runnerSourceRevision: "a".repeat(40),
      pins: { nodeMinimum: "24.11.0", codex: QUALIFIED_ACPX_PROFILES.codex.agentRuntimeVersion, opencode: "1.18.34", acpx: "0.22.0",
        grok: QUALIFIED_ACPX_PROFILES.grok.agentRuntimeVersion, claudeAcp: QUALIFIED_ACPX_PROFILES.claude.agentServerVersion, codexAcp: QUALIFIED_ACPX_PROFILES.codex.agentServerVersion },
      acpxProfileDigests: Object.fromEntries(["grok", "claude", "codex"].map(agent => [agent, QUALIFIED_ACPX_PROFILES[agent as "grok" | "claude" | "codex"].commandDigest])),
      artifacts, distDigest: sha, bridgeDigest: "sha256:" + createHash("sha256").update(sha + "\n" + sha + "\n" + sha).digest("hex") };
    await writeFile(join(root, "provider-pack.json"), JSON.stringify({ schema: "paperclip-runner/remote-provider-pack/v1", payload,
      digest: "sha256:" + createHash("sha256").update(canonicalProviderPackJson(payload)).digest("hex") }));
    const current = { ...execution, binding: { ...execution.binding, runId: randomUUID(), executionWorkspaceId: randomUUID() },
      workspace: { ...execution.workspace, cwd: root }, provider: { kind: "opencode", model: "openai/test" },
      session: { ...execution.session, normalizedSessionId: randomUUID(), driverKind: "opencode_server", lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } } } as NativeExecutionInputV1;
    const execute = vi.fn(async (command: { args?: string[] }) => ({ exitCode: command.args?.[0] === "-e" ? 1 : 0, timedOut: false, signal: null, stderr: "", stdout: command.args?.[0] === "--build-metadata" ? JSON.stringify({
      schema: "paperclip-runner/runnerd-build-metadata/v1", binaryName: "paperclip-runnerd", packageName: "@paperclipai/paperclip-runner", binaryContractVersion: 2,
      durableSessionCapabilities: ["unlimited_runtime", "connection_lease_renewal"], prpTransportModes: ["listen_ws"], providerPacks: [],
    }) : "" }));
    const syncIn = vi.fn(async (_operations: Array<{ files: Array<{ targetPath?: string }> }>) => ({ operations: [] }));
    let entered!: () => void, release!: () => void, sourceSignal: AbortSignal | undefined, lost: (() => Promise<unknown>) | undefined;
    const reached = new Promise<void>(done => { entered = done; });
    const source = vi.spyOn(retainedPackSource, "resolveProviderPackUploadSource").mockImplementation(input => {
      sourceSignal = input.signal; entered();
      return new Promise((_resolve, reject) => {
        release = () => reject(new Error("owned fixture cleanup"));
        input.signal?.addEventListener("abort", () => reject(input.signal!.reason), { once: true });
      });
    });
    const originalRenewal = nativeLeaseRenewal.startNativeSessionExecutionLeaseRenewal;
    const renewal = vi.spyOn(nativeLeaseRenewal, "startNativeSessionExecutionLeaseRenewal").mockImplementation(input => {
      lost = () => Promise.resolve(input.onLost());
      return originalRenewal(input);
    });
    const running = executePaperclipNativeSession({ db: leaseDb(current), execution: current, useRunnerd: true,
      runnerInstanceId: "source-caller-runner", runnerRemoteBinaryPath: daemonPath, runnerRemoteProviderPackPath: root,
      runnerEnvironment: { ...configuredEnvironmentProjection({}), PAPERCLIP_NATIVE_MCP_NAME: "source-caller", PAPERCLIP_NATIVE_MCP_URL: "http://127.0.0.1/mcp/gateways/source-caller", PAPERCLIP_NATIVE_MCP_TOKEN: "owned-fixture" },
      runnerIngressAuthorized: true, runnerExecutionTarget: { kind: "remote", transport: "sandbox", remoteCwd: "/workspace", environmentId: "environment", leaseId: "lease", providerKey: "daytona",
        effectiveCapabilities: { runnerWebSocketIngress: true }, runner: { execute, syncIn } } as never });
    const failure = running.then(() => { throw Error("unexpected provider completion"); }, error => error);
    try {
      await Promise.race([reached, failure.then(error => { throw error; })]);
      expect(sourceSignal).toBeInstanceOf(AbortSignal);
      const stopping = mode === "stop" ? cancelNativeSession(current.binding.runId, "owned source wait Stop") : lost!();
      expect(await failure).toMatchObject({ message: mode === "stop" ? "native_cancellation_pending_recovery" : "native_controller_detached_for_restart" });
      await stopping;
      expect(sourceSignal!.reason).toMatchObject({ message: mode === "stop" ? "native_cancellation_pending_recovery" : "native_session_lease_lost" });
      expect(sourceSignal!.aborted).toBe(true);
      expect(state.createBackend).not.toHaveBeenCalled();
      expect(syncIn.mock.calls.flatMap(call => (call[0] as { files?: Array<{ targetPath?: string }> } | undefined)?.files ?? []).some(file => file.targetPath?.endsWith("/provider-pack"))).toBe(false);
    } finally {
      release?.(); await failure; source.mockRestore(); renewal.mockRestore(); await rm(root, { recursive: true, force: true });
    }
  });
});

describe("native session same-turn steering", () => {
  const capabilities = vi.fn();
  const snapshot = vi.fn();
  const steer = vi.fn();
  const interrupt = vi.fn();

  beforeEach(() => {
    state.release = null;
    capabilities.mockReset().mockResolvedValue({ steering: true });
    snapshot.mockReset().mockResolvedValue({ activeTurnId: "provider-turn-1" });
    steer.mockReset().mockResolvedValue(undefined);
    interrupt.mockReset().mockResolvedValue(undefined);
    state.execute.mockReset().mockImplementation(async (options) => {
      await options.onSession?.({ capabilities, snapshot, steer, interrupt, cancel: vi.fn() });
      await new Promise<void>((resolve) => {
        state.release = resolve;
      });
      options.onSession?.(null);
      return {
        result: { summary: "completed" },
        terminal: { runTerminalState: "succeeded" },
        turnId: "provider-turn-1",
        normalizedSessionId: "session",
        providerSessionId: null,
        driverKind: "test",
        driverVersion: "1",
        nativeEventCount: 1,
        highestContiguousSourceSeq: 1,
      };
    });
  });

  async function startActiveSession(input = execution, db = leaseDb(input), conversationMode = false) {
    const running = executePaperclipNativeSession({
      db,
      execution: input,
      conversationMode,
      runnerInstanceId: "runner",
    });
    await vi.waitFor(() => expect(state.release).toBeTypeOf("function"));
    return { running };
  }

  it.each(["pi_rpc", "codex", "opencode"].flatMap(provider => ["task", "chat", "conversation"].flatMap(mode =>
    ["before", "capabilities", "snapshot", "accepted", "rejected", "reattached", "reattached-rejected", "reattached-corrected", "unclaimed"]
      .map(when => ({ provider, mode, when })))))("task claim fences new steering ($provider, $mode, $when)", async ({ provider, mode, when }) => {
    const pi = { ...execution, provider: { kind: provider, model: "openai/gpt-5", conversationMode: mode === "chat" } } as NativeExecutionInputV1;
    const claim: PrpEvent = { schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceKind: "runner", sourceSeq: 1,
      priority: 0, emittedAt: new Date().toISOString(), sourceInstanceId: "runner", normalizedSessionId: "session-native-cancel",
      eventType: "run.result.proposed", runId: execution.binding.runId, sourceEventId: "claim", payload: {} };
    const updates: Array<{ table: unknown; values: Record<string, unknown> }> = [];
    const result = { queuedSteeringAcknowledgements: {} };
    let reservations: Map<string, unknown> | undefined;
    const set = Map.prototype.set;
    vi.spyOn(Map.prototype, "set").mockImplementation(function (this: Map<string, unknown>, key, value) {
      if (key === "queued-after-claim" && value && typeof value === "object" && "preparing" in value) reservations = this;
      return set.call(this, key, value);
    });
    const rejected: PrpEvent = { ...claim, eventType: "run.result.rejected", sourceEventId: "rejected", sourceSeq: 2 };
    const accepted: PrpEvent = { ...claim, eventType: "run.result.accepted", sourceEventId: "accepted", sourceSeq: 2 };
    const corrected: PrpEvent = { ...claim, sourceEventId: "corrected", sourceSeq: 3 };
    const prior = when === "reattached" ? [claim] : when === "reattached-rejected" ? [claim, rejected]
      : when === "reattached-corrected" ? [claim, rejected, corrected] : [];
    const db = leaseDb(pi, {}, result, updates, {}, "running", prior);
    const select = db.select.bind(db);
    // Preserve the database's latest-first ordering for the claim projection.
    db.select = ((fields?: Record<string, unknown>) => fields?.eventType === heartbeatRunEvents.eventType
      ? { from: () => ({ where: () => ({ orderBy: () => ({ limit: async () => [...prior].reverse() }), limit: async () => prior }) }) }
      : select(fields as never)) as Db["select"];
    const { running } = await startActiveSession(pi, db, mode === "conversation");
    try {
      if (["before", "accepted", "rejected"].includes(when)) await accountingEvents.committed!(claim);
      if (when === "accepted") await accountingEvents.committed!(accepted);
      if (when === "rejected") await accountingEvents.committed!(rejected);
      if (when === "capabilities") capabilities.mockImplementationOnce(async () => { await accountingEvents.committed!(claim); return { steering: true }; });
      if (when === "snapshot") snapshot.mockImplementationOnce(async () => { await accountingEvents.committed!(claim); return { activeTurnId: "provider-turn-1" }; });
      const acknowledged = vi.fn();
      const pending = steerNativeSession({ runId: execution.binding.runId, message: "Still queued", correlationId: "queued-after-claim", onAcknowledged: acknowledged });
      const refused = provider === "pi_rpc" && mode === "task" && !["unclaimed", "rejected", "reattached-rejected"].includes(when);
      if (refused) {
        await expect(pending).rejects.toMatchObject({ code: "steering_stale_turn",
          message: "This task run has finished its work; your message will start the next run." });
        expect(steer).not.toHaveBeenCalled();
        expect(acknowledged).not.toHaveBeenCalled();
        if (when === "capabilities" || when === "snapshot") expect(reservations).toBeDefined();
        expect(reservations?.size ?? 0).toBe(0);
        expect(result.queuedSteeringAcknowledgements).toEqual({});
      } else {
        await expect(pending).resolves.toEqual({ turnId: "provider-turn-1" });
        expect(steer).toHaveBeenCalledOnce();
        expect(reservations?.size).toBe(1);
      }
      expect((await getNativeSessionSteeringState(execution.binding.runId)).disposition).toBe(refused ? "temporarily_unavailable" : "available");
    } finally { state.release?.(); await running; vi.restoreAllMocks(); }
  });

  it("restores the latest committed task claim from PostgreSQL when the executor reattaches", async () => {
    const tables = await import("@paperclipai/db");
    const { eq } = await import("drizzle-orm");
    const { startRecoveryPostgres } = await import("../../__tests__/helpers/recovery-postgres.js");
    const { prepareNativeHeartbeatRun } = await import("./prepare-native-run.js");
    const database = await startRecoveryPostgres("task-claim-reattach-");
    const db = tables.createDb(database.connectionString);
    try {
      const companyId = randomUUID(), agentId = randomUUID();
      await db.insert(tables.companies).values({ id: companyId, name: "Task claim recovery", issuePrefix: "CLAIM" });
      await db.insert(tables.agents).values({ id: agentId, companyId, name: "Task worker", adapterType: "paperclip_runner", status: "active" });
      for (const rejected of [false, true]) {
        state.release = null;
        steer.mockClear();
        const runId = randomUUID(), issueId = randomUUID(), sessionId = randomUUID();
        const [issue] = await db.insert(tables.issues).values({ id: issueId, companyId, title: "Resume task work",
          status: "in_progress", assigneeAgentId: agentId }).returning();
        const [run] = await db.insert(tables.heartbeatRuns).values({ id: runId, companyId, agentId,
          status: "running", runtimeMode: "native", nativeIssueId: issueId, nativeSessionId: sessionId, runnerInstanceId: sessionId }).returning();
        await db.update(tables.issues).set({ executionRunId: runId }).where(eq(tables.issues.id, issueId));
        await db.insert(tables.nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
        await prepareNativeHeartbeatRun({ db, run: run!, issue: issue!, environmentLeaseId: randomUUID() });
        const [contract] = await db.select().from(tables.completionContracts).where(eq(tables.completionContracts.issueId, issueId));
        const current: NativeExecutionInputV1 = { ...execution, binding: { companyId, agentId, runId, issueId, executionWorkspaceId: runId },
          provider: { kind: "pi_rpc", model: "fixture/model" }, session: { ...execution.session, driverKind: "pi_rpc", normalizedSessionId: sessionId },
          completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
            contract: contract!.contractJson as unknown as NativeExecutionInputV1["completionContract"]["contract"] } };
        const committed: PrpEvent["eventType"][] = rejected ? ["run.result.proposed", "run.result.rejected"] : ["run.result.proposed"];
        await db.transaction(async tx => {
          for (const [index, eventType] of committed.entries()) {
            const event: PrpEvent = { schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceKind: "runner", priority: 0,
              emittedAt: new Date().toISOString(), sourceInstanceId: sessionId, normalizedSessionId: sessionId, runId,
              sourceSeq: index + 1, sourceEventId: randomUUID(), eventType, payload: {} };
            await tx.insert(tables.heartbeatRunEvents).values({ companyId, agentId, runId, seq: index + 1, eventType,
              sourceInstanceId: sessionId, sourceSeq: event.sourceSeq, sourceEventId: event.sourceEventId, payload: { prpEvent: event } });
          }
        });
        expect((await db.select().from(tables.heartbeatRunEvents).where(eq(tables.heartbeatRunEvents.runId, runId)).orderBy(tables.heartbeatRunEvents.seq))
          .map(event => event.eventType)).toEqual(committed);
        // No live event callback is delivered: the replacement executor must read the committed journal.
        const running = executePaperclipNativeSession({ db, execution: current, runnerInstanceId: sessionId });
        try {
          await vi.waitFor(() => expect(state.release).toBeTypeOf("function"));
          const pending = steerNativeSession({ runId, message: "Continue the task", correlationId: randomUUID() });
          if (rejected) {
            await expect(pending).resolves.toEqual({ turnId: "provider-turn-1" });
            expect(steer).toHaveBeenCalledWith({ turnId: "provider-turn-1", message: { role: "user", text: "Continue the task" }, correlationId: expect.any(String) });
          } else {
            await expect(pending).rejects.toMatchObject({ code: "steering_stale_turn",
              message: "This task run has finished its work; your message will start the next run." });
            expect(steer).not.toHaveBeenCalled();
          }
        } finally { (state.release as (() => void) | null)?.(); await running; }
      }
    } finally { await database.cleanup(); }
  });

  // An ACK is pending until continuousReplies attributes a committed answer.
  async function wrappedControlFailure(error: Error, operation: "steer" | "interrupt" = "steer") {
    const { FakeCodexTransport, makeDriver, WORKSPACE } = await import(new URL("../../../../packages/paperclip-runner/src/drivers/codex/codex-app-server-driver.test-support.ts", import.meta.url).href);
    const transport = new FakeCodexTransport();
    const session = await makeDriver([transport]).openSession({ runId: "wrapped-control", normalizedSessionId: "wrapped-control", workingDirectory: WORKSPACE });
    const { turnId } = await session.startTurn({ message: { role: "user", text: "Start." } });
    transport.rejectMethods.set(`turn/${operation}`, error);
    try { return await (operation === "steer" ? session.steer!({ turnId, message: { role: "user", text: "Follow-up" } }) : session.interrupt!({ turnId })).catch((failure: Error) => failure); }
    finally { await session.close({ reason: "fixture complete" }); }
  }

  it.each([
    {
      label: "unsupported provider",
      prepare: () => capabilities.mockResolvedValue({ steering: false }),
      code: "steering_unsupported",
    },
    {
      label: "stale turn",
      prepare: () => snapshot.mockResolvedValue({ activeTurnId: null }),
      code: "steering_stale_turn",
    },
    {
      label: "provider rejection",
      prepare: () => steer.mockRejectedValue(new Error("turn/steer requires a message")),
      code: "steering_rejected",
    },
  ])("keeps $label retryable with a stable code", async ({ prepare, code }) => {
    prepare();
    const { running } = await startActiveSession();

    const error = await steerNativeSession({
      runId: execution.binding.runId,
      message: "Retryable steering",
      correlationId: "queued-comment-error",
    }).catch((value) => value);
    expect(error).toBeInstanceOf(NativeSessionSteeringError);
    expect(error.code).toBe(code);

    state.release?.();
    await running;
  });

  /** The Runner's own answer to the command, as the transport hands it on. */
  const runnerFailure = (message: string, code = "command_execution_failed") => {
    const result = { status: "failed", result: { code, message } };
    return Object.defineProperty(new Error(`PRP command turn.steer failed: ${JSON.stringify(result)}`), "runnerCommandResult", { value: result, enumerable: false });
  };
  const refusal = (message: string) => runnerFailure(`Codex turn steer failed: Codex turn/steer failed: ${JSON.stringify({ code: -32600, message })}`);
  it.each(["codex", "opencode", "acpx"].flatMap(provider => [
    { label: "rejection", error: refusal("the message was refused"), code: "steering_rejected" },
    { label: "unsupported", error: refusal("unsupported capability"), code: "steering_unsupported" },
    { label: "stale", error: refusal("no active turn to steer"), code: "steering_stale_turn" },
    { label: "a turn that is over before the send", error: new Error("turn/steer named a stale turn"), code: "steering_stale_turn" },
  ].map(row => ({ ...row, provider }))))("stock $provider steering keeps $label classification and permits retry", async ({ provider, error, code }) => {
    const failure = await wrappedControlFailure(error);
    steer.mockRejectedValueOnce(failure);
    const stockExecution = { ...execution, provider: provider === "acpx"
      ? { kind: "acpx", agent: "claude", model: "fixture-model" }
      : { kind: provider, model: "fixture-model" } } as NativeExecutionInputV1;
    const { running } = await startActiveSession(stockExecution);
    const input = { runId: execution.binding.runId, message: "Follow-up", correlationId: "stock-retry" };
    try {
      await expect(steerNativeSession(input)).rejects.toMatchObject({ code });
      await expect(steerNativeSession(input)).resolves.toEqual({ turnId: "provider-turn-1" });
      expect(steer).toHaveBeenCalledTimes(2);
    } finally { state.release?.(); await running; }
  });

  it.each(["codex", "opencode", "acpx"].flatMap(provider => [
    { label: "no answer in time", error: runnerFailure("Codex turn steer failed: Codex turn/steer response timed out") },
    { label: "a closed stream", error: runnerFailure("Codex turn steer failed: Codex turn/steer process exited before responding (exitCode=Some(1), signal=None)") },
    { label: "a Runner that does not know", error: runnerFailure("not executed twice", "execution_indeterminate") },
    { label: "no answer from the Runner", error: new Error("provider_transport_failed: PRP command turn.steer timed out") },
    { label: "a Runner that is gone", error: new Error("runnerd exited while waiting for turn.steer") },
    { label: "an error without a reason", error: new Error("Provider request failed") },
  ].map(row => ({ ...row, provider }))))("$provider steering counts $label as open and sends nothing twice", async ({ provider, error }) => {
    steer.mockRejectedValueOnce(await wrappedControlFailure(error));
    const { running } = await startActiveSession({ ...execution, provider: provider === "acpx"
      ? { kind: "acpx", agent: "claude", model: "fixture-model" } : { kind: provider, model: "fixture-model" } } as NativeExecutionInputV1);
    const input = { runId: execution.binding.runId, message: "Follow-up", correlationId: `open-${error.message.length}` };
    try {
      await expect(steerNativeSession(input)).rejects.toMatchObject({ code: "steering_timeout" });
      await expect(steerNativeSession(input)).rejects.toMatchObject({ code: "steering_timeout" });
      expect(steer).toHaveBeenCalledTimes(1);
    } finally { state.release?.(); await running; }
  });
});

describe("native warm session supervision", () => {
  it.each(["collect", "close-failure", "stopped", "destroyed", "missing-lease", "foreign-run", "foreign-environment", "deleted-environment", "claim-edit", "claim-add", "claim-remove", "claim-remove-entry", "claim-canonical", "claim-config", "claim-uncertain"])("composes remote warm ownership with real DB successor leases and current-run collection: %s", async ending => {
    const tables = await import("@paperclipai/db");
    const { eq, sql } = await import("drizzle-orm");
    const { randomUUID } = await import("node:crypto");
    const { promisify } = await import("node:util");
    const { execFile } = await import("node:child_process");
    const executeCommand = promisify(execFile);
    const { startRecoveryPostgres } = await import("../../__tests__/helpers/recovery-postgres.js");
    const { agentInstructionWorkingCopyService } = await import("../agent-instruction-working-copies.js");
    const { buildNativeRuntimeContext } = await import("./runtime-context.js");
    const { prepareNativeHeartbeatRun } = await import("./prepare-native-run.js");
    const { buildNativeCompletionContract } = await import("./completion-contracts.js");
    const home = await realpath(await mkdtemp(join(tmpdir(), "warm-remote-db-")));
    const previousHome = process.env.PAPERCLIP_HOME;
    process.env.PAPERCLIP_HOME = home;
    const database = await startRecoveryPostgres("warm-remote-db-");
    const db = tables.createDb(database.connectionString);
    const companyId = randomUUID(), agentId = randomUUID(), userId = randomUUID(), environmentId = randomUUID(), issueId = randomUUID();
    const { resolveManagedInstructionsRoot } = await import("../agent-instructions.js");
    const canonical = resolveManagedInstructionsRoot({ id: agentId, companyId, name: "Warm remote", adapterConfig: {} }), remoteCwd = join(home, "remote");
    let currentLease = "", failCleanup = false, failProbe = false, closed = false;
    const commands: Array<{ leaseId: string; command: string }> = [];
    const commandRunner = (leaseId: string): import("@paperclipai/adapter-utils/command-managed-runtime").CommandManagedRuntimeRunner => ({ execute: async input => {
      expect(leaseId).toBe(currentLease); // The replaced collector must never execute.
      commands.push({ leaseId, command: `${input.command} ${(input.args ?? []).join(" ")}` });
      if (failProbe) {
        failProbe = false;
        expect(commands.at(-1)!.command).toContain("Agent directory probe deadline");
        return { exitCode: 1, signal: null, timedOut: false, stdout: "", stderr: "injected uncertain observation", pid: null, startedAt: new Date().toISOString() };
      }
      if (failCleanup && commands.at(-1)!.command.includes("rm -rf --")) {
        failCleanup = false;
        return { exitCode: 1, signal: null, timedOut: false, stdout: "", stderr: "injected cleanup failure", pid: null, startedAt: new Date().toISOString() };
      }
      const env = { PATH: process.env.PATH, ...input.env }, args = [...(input.args ?? [])];
      if (input.stdin != null && (args[0] === "-c" || args[0] === "-lc")) {
        Object.assign(env, { PAPERCLIP_TEST_STDIN: input.stdin });
        args[1] = `printf '%s' "$PAPERCLIP_TEST_STDIN" | (${args[1]})`;
      }
      const result = await executeCommand(input.command, args, { cwd: input.cwd, env, timeout: input.timeoutMs, maxBuffer: 32 * 1024 * 1024 });
      return { exitCode: 0, signal: null, timedOut: false, ...result, pid: null, startedAt: new Date().toISOString() };
    } });
    let copies = agentInstructionWorkingCopyService(db);
    const agent = { id: agentId, companyId, name: "Warm remote", adapterConfig: {
      instructionsBundleMode: "managed", instructionsRootPath: canonical, instructionsEntryFile: "AGENTS.md" } };
    let active: Awaited<ReturnType<typeof copies.prepare>>;
    const session = { close: vi.fn(async () => { closed = true; }) };
    state.execute.mockReset().mockImplementation(async options => {
      await options.onSession?.(session);
      return { result: { summary: "completed" }, terminal: { runTerminalState: "succeeded" },
        turnId: "warm-turn", normalizedSessionId: environmentId, providerSessionId: environmentId,
        driverKind: "test", driverVersion: "1", nativeEventCount: 1, highestContiguousSourceSeq: 1, usage: null };
    });
    let bodyFailure: unknown;
    try {
      await db.insert(tables.companies).values({ id: companyId, name: "Warm tests", issuePrefix: "WARM" });
      await db.insert(tables.authUsers).values({ id: userId, name: "Editor", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
      await db.insert(tables.agents).values(agent);
      await db.insert(tables.companyMemberships).values([{ companyId, principalType: "user", principalId: userId, membershipRole: "operator" }, { companyId, principalType: "agent", principalId: agentId, membershipRole: "member" }]);
      await db.insert(tables.principalPermissionGrants).values({ companyId, principalType: "user", principalId: userId, permissionKey: "agents:configure", scope: { agentIds: [agentId] } });
      await db.insert(tables.environments).values({ id: environmentId, name: "Owned fake remote", driver: "sandbox" });
      const [issue] = await db.insert(tables.issues).values({ id: issueId, companyId, title: "Warm remote", status: "in_progress", assigneeAgentId: agentId }).returning();
      await mkdir(canonical, { recursive: true }); await mkdir(remoteCwd);
      await writeFile(join(canonical, "AGENTS.md"), "Retain this exact directory.\n");
      await writeFile(join(canonical, "optional-memory.txt"), "Optional memory\n");
      let prior: NativeExecutionInputV3 | undefined;
      let originalRoot = "", materializationRunId = "";
      for (let turn = 0; turn < 3; turn++) {
        const runId = randomUUID();
        if (currentLease) {
          await db.update(tables.environmentLeases).set({ status: "expired", releasedAt: new Date(), cleanupStatus: "success" }).where(eq(tables.environmentLeases.id, currentLease));
          await db.update(tables.heartbeatRuns).set({ status: "succeeded" }).where(eq(tables.heartbeatRuns.id, prior!.binding.runId));
        }
        currentLease = randomUUID();
        const [run] = await db.insert(tables.heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "on_demand", responsibleUserId: userId,
          status: "running", runtimeMode: "native", nativeIssueId: issueId, nativeSessionId: environmentId, runnerInstanceId: environmentId,
          contextSnapshot: { issueId } }).returning();
        await db.insert(tables.nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
        await db.update(tables.issues).set({ executionRunId: runId }).where(eq(tables.issues.id, issueId));
        await db.insert(tables.environmentLeases).values({ id: currentLease, companyId, environmentId, heartbeatRunId: runId,
          provider: "daytona", providerLeaseId: "same-owned-allocation", leasePolicy: "reuse_by_environment", metadata: { remoteCwd } });
        // Match the production preparation seam and existing native DB tests:
        // pin the issue's completion contract and durable run/lease identities.
        await prepareNativeHeartbeatRun({ db, run: run!, issue: issue!, environmentLeaseId: currentLease });
        const [contract] = await db.select().from(tables.completionContracts).where(eq(tables.completionContracts.issueId, issueId));
        const target = { kind: "remote" as const, transport: "sandbox" as const, providerKey: "daytona", environmentId, leaseId: currentLease, remoteCwd, runner: commandRunner(currentLease) };
        const current: NativeExecutionInputV3 = { ...execution, schema: "paperclip.native-execution-input.v3",
          executionMode: "default", planningContext: null, runtimeContext: nativeRuntimeContextFixture(),
          completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
            contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }) }, binding: { companyId, agentId, issueId, runId, executionWorkspaceId: runId },
          workspace: { cwd: remoteCwd, repoUrl: null, repoRef: null, branchName: null },
          session: { ...execution.session, normalizedSessionId: environmentId, lifecyclePolicy: { mode: "warm", idleTimeoutMs: 60_000 } } };
        const preparationKey = turn === 1 && ending === "claim-config" ? "changed-config" : "same-config";
        let retiredReceipt: Record<string, unknown> | null = null;
        const capability = () => ({ runId, preparationKey, hasChanges: () => copies.hasChanges({ companyId, runId, target }),
          collectStopped: async () => { expect(closed).toBe(true); retiredReceipt = (await copies.get(companyId, runId))?.receipt ?? null;
            const { collectStoppedInstructionCopyWithRetries } = await import("../agent-instruction-working-copies.js");
            await collectStoppedInstructionCopyWithRetries(() => copies.collectStopped({ companyId, runId, target }));
          }, retirementFailed: async () => { await copies.reportRetirementUnconfirmed(companyId, runId); } });
        let release: (() => Promise<void>) | null = null;
        if (prior) {
          // Same environment is insufficient: reject a different physical allocation.
          await db.update(tables.environmentLeases).set({ providerLeaseId: "foreign-allocation" }).where(eq(tables.environmentLeases.id, currentLease));
          const before = commands.length;
          expect(await copies.adopt({ companyId, agentId, runId, previousRunId: prior.binding.runId, target, cwd: remoteCwd })).toBeNull();
          expect(commands).toHaveLength(before);
          await db.update(tables.environmentLeases).set({ providerLeaseId: "same-owned-allocation" }).where(eq(tables.environmentLeases.id, currentLease));
          if (ending === "claim-edit") await writeFile(join(originalRoot, "AGENTS.md"), "Remote edit before next claim\n");
          if (ending === "claim-add") await writeFile(join(originalRoot, "memory.txt"), "Remote addition before next claim\n");
          if (ending === "claim-remove") await rm(join(originalRoot, "optional-memory.txt"));
          if (ending === "claim-remove-entry") await rm(join(originalRoot, "AGENTS.md"));
          if (ending === "claim-canonical") await writeFile(join(canonical, "AGENTS.md"), "Canonical edit before next claim\n");
          if (["claim-edit", "claim-add", "claim-remove", "claim-remove-entry", "claim-canonical"].includes(ending)) {
            // Ordinary adoption remains unchanged-only and cannot alias this owner.
            expect(await copies.adopt({ companyId, agentId, runId, previousRunId: prior.binding.runId, target, cwd: remoteCwd })).toBeNull();
            expect((await copies.get(companyId, prior.binding.runId))?.receipt?.retainedByRunId).toBeUndefined();
          }
          failProbe = ending === "claim-uncertain";
          release = await claimWarmNativeInstructionCopy({ priorExecution: prior, companyId, agentId, executionWorkspaceId: runId,
            workspace: current.workspace, environmentId, runId, preparationKey, adopt: async previousRunId => {
              active = await copies.adopt({ companyId, agentId, runId, previousRunId, target, cwd: remoteCwd, allowRetirementHandoff: true });
              return active ? capability() : null;
            } });
          if (ending.startsWith("claim-")) {
            expect(release).toBeNull();
            expect(session.close).toHaveBeenCalledOnce();
            expect(state.execute).toHaveBeenCalledOnce(); // No reuse was admitted.
            if (ending !== "claim-config") expect(retiredReceipt).toMatchObject({ retirementRequired: true });
            expect(retiredReceipt).toMatchObject({ materializationRunId, cleanup: { leaseId: currentLease, remoteCwd } });
            expect((await copies.get(companyId, runId))?.processStoppedAt).toBeInstanceOf(Date);
            const compact = (await copies.get(companyId, runId))!.receipt;
            if (ending === "claim-remove-entry") {
              expect(compact).toMatchObject({ materializationRunId, cleanupPending: true, retainedForRecovery: true });
              expect(compact?.baseline).toBeDefined();
              expect((await lstat(originalRoot)).isDirectory()).toBe(true);
            } else {
              expect(compact).toMatchObject({ materializationRunId, cleanupPending: false });
              expect(compact?.baseline).toBeUndefined();
              await expect(access(originalRoot)).rejects.toMatchObject({ code: "ENOENT" });
            }
            if (ending === "claim-edit") expect(await readFile(join(canonical, "AGENTS.md"), "utf8")).toBe("Remote edit before next claim\n");
            if (ending === "claim-add") expect(await readFile(join(canonical, "memory.txt"), "utf8")).toBe("Remote addition before next claim\n");
            if (ending === "claim-remove") await expect(access(join(canonical, "optional-memory.txt"))).rejects.toMatchObject({ code: "ENOENT" });
            if (ending === "claim-remove-entry") {
              expect((await copies.get(companyId, runId))!).toMatchObject({ state: "unavailable", errorCode: "AGENT_FILES_SAVE_FAILED" });
              expect(await readFile(join(canonical, "AGENTS.md"), "utf8")).toBe("Retain this exact directory.\n");
            }
            if (ending === "claim-canonical") expect(await readFile(join(canonical, "AGENTS.md"), "utf8")).toBe("Canonical edit before next claim\n");
            // Heartbeat rematerializes only after the successor proved retirement.
            const retainedHostRoot = ending === "claim-remove-entry" ? (await copies.get(companyId, runId))!.localRoot : null;
            active = await copies.prepare({ companyId, agentId, runId, target, cwd: remoteCwd });
            if (retainedHostRoot) {
              const { dirname, basename } = await import("node:path");
              const runRoot = dirname(retainedHostRoot), runsRoot = dirname(runRoot);
              const siblings = (await readdir(runsRoot)).filter(name => name.startsWith(`${basename(runRoot)}.unsaved-`));
              expect(siblings).toHaveLength(1);
              expect(siblings[0]).toMatch(/\.unsaved-\d+$/);
              const retainedLive = join(runsRoot, siblings[0]!, "live");
              expect((await lstat(retainedLive)).isDirectory()).toBe(true);
              await expect(access(join(retainedLive, "AGENTS.md"))).rejects.toMatchObject({ code: "ENOENT" });
              expect(await readFile(join(retainedLive, "optional-memory.txt"), "utf8")).toBe("Optional memory\n");
              expect(await readFile(join(active!.localRoot, "AGENTS.md"), "utf8")).toBe("Retain this exact directory.\n");
            }
            expect(active).toMatchObject({ state: "prepared", executionRoot: originalRoot, processStoppedAt: null });
            expect(active!.receipt?.retirementRequired).toBeUndefined();
            expect(await copies.hasChanges({ companyId, runId, target })).toBe(false);
            await copies.reportUnavailable(companyId, prior.binding.runId);
            await copies.release(companyId, prior.binding.runId);
            expect((await lstat(originalRoot)).isDirectory()).toBe(true);
            await copies.collectStopped({ companyId, runId, target });
            return;
          }
          expect(release).toBeTypeOf("function");
          await copies.reportUnavailable(companyId, prior.binding.runId);
          await copies.release(companyId, prior.binding.runId);
          expect(active!.receipt).toMatchObject({ materializationRunId, cleanup: { leaseId: currentLease, remoteCwd } });
        } else {
          active = await copies.prepare({ companyId, agentId, runId, target, cwd: remoteCwd });
          originalRoot = active!.executionRoot; materializationRunId = runId;
        }
        expect(active!.executionRoot).toBe(originalRoot);
        current.runtimeContext = await buildNativeRuntimeContext({ db, agent, runId, runtimeConfig: {}, runtimeSkillEntries: [],
          instructionWorkingCopy: { rootPath: active!.executionRoot, entryPath: "AGENTS.md", kind: "agent_files" } });
        expect(current.runtimeContext.instructions.workingCopy?.rootPath).toBe(originalRoot);
        await executePaperclipNativeSession({ db, execution: current, runnerInstanceId: environmentId, runnerExecutionTarget: target, instructionWorkingCopy: capability() });
        if (prior) expect(state.execute.mock.calls.at(-1)?.[0].existingSession).toBe(session);
        expect(closed).toBe(false);
        await release?.(); expect(closed).toBe(false);
        prior = current;
      }
      // A write after the live unchanged probe is still collected on retirement.
      await writeFile(join(originalRoot, "late-memory.txt"), "Latest owner's remote bytes");
      if (["missing-lease", "foreign-run", "foreign-environment", "deleted-environment"].includes(ending)) {
        if (ending === "missing-lease") await db.delete(tables.environmentLeases).where(eq(tables.environmentLeases.id, currentLease));
        if (ending === "foreign-run") await db.update(tables.environmentLeases).set({ heartbeatRunId: materializationRunId }).where(eq(tables.environmentLeases.id, currentLease));
        if (ending === "foreign-environment") {
          const other = randomUUID(); await db.insert(tables.environments).values({ id: other, name: "Other", driver: "sandbox" });
          await db.update(tables.environmentLeases).set({ environmentId: other }).where(eq(tables.environmentLeases.id, currentLease));
        }
        if (ending === "deleted-environment") await db.delete(tables.environments).where(eq(tables.environments.id, environmentId));
        const before = commands.length;
        await closeWarmNativeSessionsForEnvironment({ environmentId, reason: "lease identity changed" });
        expect(commands).toHaveLength(before);
        const pending = (await copies.get(companyId, prior!.binding.runId))!;
        expect(pending.state).toBe("pending_collection");
        expect(pending.receipt?.baseline).toBeDefined();
        expect(await readFile(join(originalRoot, "late-memory.txt"), "utf8")).toBe("Latest owner's remote bytes");
        return;
      }
      if (ending === "close-failure") {
        session.close.mockImplementationOnce(async () => { throw new Error("owned close not yet confirmed"); });
        const before = commands.length;
        expect(await closeWarmNativeSessionsForEnvironment({ environmentId, reason: "first retirement" })).toMatchObject({ failed: 1 });
        await copies.reportUnavailable(companyId, prior!.binding.runId);
        await copies.reportUnavailable(companyId, materializationRunId);
        await copies.release(companyId, prior!.binding.runId);
        await copies.release(companyId, materializationRunId);
        expect(await copies.get(companyId, prior!.binding.runId)).toMatchObject({ state: "pending_collection", errorCode: "INSTRUCTION_STOP_UNCONFIRMED", processStoppedAt: null });
        expect(commands).toHaveLength(before);
        expect(await readFile(join(originalRoot, "late-memory.txt"), "utf8")).toBe("Latest owner's remote bytes");
        expect(await closeWarmNativeSessionsForEnvironment({ environmentId, reason: "verified later retirement" })).toMatchObject({ closed: 1, failed: 0 });
        expect(await copies.get(companyId, prior!.binding.runId)).toMatchObject({ state: "saved", receipt: { cleanupPending: false } });
        expect(await readFile(join(canonical, "late-memory.txt"), "utf8")).toBe("Latest owner's remote bytes");
        await expect(access(originalRoot)).rejects.toMatchObject({ code: "ENOENT" });
        return;
      }
      if (ending !== "collect") {
        const { remoteTerminationReceipt } = await import("../remote-execution-termination.js");
        const [lease] = await db.select().from(tables.environmentLeases).where(eq(tables.environmentLeases.id, currentLease));
        await db.update(tables.environmentLeases).set({ status: "released", releasedAt: new Date(), cleanupStatus: "success",
          metadata: { ...lease!.metadata, remoteExecutionTermination: remoteTerminationReceipt(lease!, { providerLeaseId: lease!.providerLeaseId, state: ending }) } }).where(eq(tables.environmentLeases.id, currentLease));
        await db.update(tables.heartbeatRuns).set({ status: "succeeded" }).where(eq(tables.heartbeatRuns.id, prior!.binding.runId));
        const before = commands.length;
        await copies.recoverStopped(); // The original remote collector is still cached.
        expect(commands).toHaveLength(before);
        const recovered = (await copies.get(companyId, prior!.binding.runId))!;
        expect(recovered.state).toBe(ending === "destroyed" ? "unavailable" : "pending_collection");
        await expect(access(join(canonical, "late-memory.txt"))).rejects.toMatchObject({ code: "ENOENT" });
        if (ending === "stopped") {
          expect(await readFile(join(originalRoot, "late-memory.txt"), "utf8")).toBe("Latest owner's remote bytes");
          expect(recovered.receipt?.baseline).toBeDefined();
          await copies.collectStopped({ companyId, runId: prior!.binding.runId });
          await copies.release(companyId, prior!.binding.runId);
          expect(commands).toHaveLength(before);
        } else await expect(access(active!.localRoot)).rejects.toMatchObject({ code: "ENOENT" });
        await closeWarmNativeSessionsForEnvironment({ environmentId, reason: "already terminated owner" });
        expect(commands).toHaveLength(before);
        return;
      }
      failCleanup = true;
      await closeWarmNativeSessionsForEnvironment({ environmentId, reason: "test retirement" });
      expect(session.close).toHaveBeenCalledOnce();
      expect(await readFile(join(canonical, "late-memory.txt"), "utf8")).toBe("Latest owner's remote bytes");
      const saved = (await copies.get(companyId, prior!.binding.runId))!;
      expect(saved).toMatchObject({ state: "saved", receipt: { cleanupPending: true, materializationRunId, cleanup: { leaseId: currentLease } } });
      const cleanup = vi.fn(async input => {
        expect(input.lease.id).toBe(currentLease);
        expect(input.lease.heartbeatRunId).toBe(prior!.binding.runId);
        return commandRunner(currentLease).execute(input);
      });
      copies = agentInstructionWorkingCopyService(db, { environmentRuntime: { execute: cleanup } as never });
      await db.update(tables.agentInstructionWorkingCopies).set({ nextAttemptAt: null }).where(eq(tables.agentInstructionWorkingCopies.runId, prior!.binding.runId));
      await copies.recoverCaptured();
      expect(cleanup).toHaveBeenCalledOnce();
      await expect(access(originalRoot)).rejects.toMatchObject({ code: "ENOENT" });
      expect((await copies.get(companyId, prior!.binding.runId))!.receipt?.cleanupPending).toBe(false);
    } catch (error) { bodyFailure = error; throw error; }
    finally {
      const cleanupFailures: unknown[] = [];
      try { await closeWarmNativeSessionsForEnvironment({ environmentId, reason: "test cleanup" }); } catch (error) { cleanupFailures.push(error); }
      try { await database.cleanup(); } catch (error) { cleanupFailures.push(error); }
      if (previousHome === undefined) delete process.env.PAPERCLIP_HOME; else process.env.PAPERCLIP_HOME = previousHome;
      try {
        const writable = async (directory: string): Promise<void> => {
          await chmod(directory, 0o700);
          for (const entry of await readdir(directory, { withFileTypes: true })) if (entry.isDirectory()) await writable(join(directory, entry.name));
        };
        await writable(home); await rm(home, { recursive: true, force: true });
      } catch (error) { cleanupFailures.push(error); }
      if (cleanupFailures.length) throw new AggregateError([...(bodyFailure ? [bodyFailure] : []), ...cleanupFailures], "Warm DB test body/cleanup failure");
    }
  }, 90_000);

  // A real long-lived child is the provider boundary: reading its process.env
  // catches reuse of the old owner, not merely passing new config to a double.
  it("native warm process receives the new configured value without changing session", async () => {
    const name = `process-environment-${randomUUID()}`, before = randomUUID(), after = randomUUID();
    const current = { ...execution, provider: { kind: "pi_rpc", model: "fixture/model" },
      binding: { ...execution.binding, runId: `${name}-one`, executionWorkspaceId: name },
      session: { ...execution.session, normalizedSessionId: name, driverKind: "pi_rpc", lifecyclePolicy: { mode: "warm" as const, idleTimeoutMs: 20 } },
    } as NativeExecutionInputV1;
    let launchEnvironment: NodeJS.ProcessEnv | undefined;
    const children: Array<ReturnType<typeof spawn>> = [];
    const sessions: Array<{ child: ReturnType<typeof spawn>; close: () => Promise<void> }> = [];
    const deliveries: boolean[] = [];
    state.createBackend.mockImplementation((_input, options) => {
      launchEnvironment = (options as BackendFactoryOptions & { environment?: NodeJS.ProcessEnv }).environment;
      return { kind: "test" };
    });
    state.execute.mockReset().mockImplementation(async options => {
      let session = options.existingSession as typeof sessions[number] | undefined;
      if (!session) {
        const child = spawn(process.execPath, ["-e", "process.on('message',()=>process.send({value:process.env.CONTEXT_REVISION}));"],
          { env: launchEnvironment, stdio: ["ignore", "ignore", "ignore", "ipc"] });
        children.push(child);
        session = { child, close: vi.fn(async () => {
          if (child.exitCode !== null || child.signalCode !== null) return;
          const stopped = once(child, "exit"); child.kill(); await stopped;
        }) };
        sessions.push(session);
      }
      await options.onSession?.(session);
      const response = once(session.child, "message"); session.child.send!("read environment");
      const [message] = await response;
      deliveries.push((message as { value?: string }).value === (deliveries.length === 0 ? before : after));
      return { result: { summary: "done" }, terminal: { runTerminalState: "succeeded" }, turnId: name,
        normalizedSessionId: name, providerSessionId: "retained-provider-thread", driverKind: "pi_rpc", driverVersion: "1",
        nativeEventCount: 1, highestContiguousSourceSeq: 1, usage: null };
    });
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
    try {
      await executePaperclipNativeSession({ db: leaseDb(current), execution: current, runnerInstanceId: name,
        runnerEnvironment: configuredEnvironmentProjection({ CONTEXT_REVISION: before }) });
      const next = { ...current, binding: { ...current.binding, runId: `${name}-two` } };
      const result = await executePaperclipNativeSession({ db: leaseDb(next), execution: next, runnerInstanceId: name,
        runnerEnvironment: configuredEnvironmentProjection({ CONTEXT_REVISION: after }) });
      expect(deliveries, "each process sees its admitted revision").toEqual([true, true]);
      expect(sessions).toHaveLength(2);
      expect(sessions[0].close).toHaveBeenCalledWith({ reason: "warm native session configuration changed" });
      expect(children[0].pid).not.toBe(children[1].pid);
      expect(result).toMatchObject({ sessionId: name, sessionDisplayId: "retained-provider-thread",
        nativeFinalization: { normalizedSessionId: name, providerSessionId: "retained-provider-thread" } });
      await vi.advanceTimersByTimeAsync(20);
    } finally {
      await Promise.all(sessions.map(session => session.close()));
      vi.useRealTimers();
    }
  });

  function fakeRetainedRunnerSandbox(input: { runId: string; normalizedSessionId: string; remoteCwd: string;
    lifecycle?: string; stopsOn?: "TERM" | "never"; runnerIdCarriers?: number[]; unreadableProcesses?: number;
    settled?: boolean; stateRunId?: string; answers?: boolean }) {
    const runnerInstanceId = "runner-instance-retained";
    const sessionDirectory = createHash("sha256").update(input.normalizedSessionId).digest("hex");
    const stateDirectory = `${input.remoteCwd}/.paperclip-runtime/paperclip-runner/sessions/${sessionDirectory}/runner`;
    const identity = `retainednonce\n522\n2026-11-16T00:47:54.000Z\n${runnerInstanceId}\nlinux:abcd-1234:100\n`;
    const runnerState = { runnerInstanceId, runId: input.runId, normalizedSessionId: input.normalizedSessionId,
      lifecycle: input.lifecycle ?? "ready", outbox: [], pendingTerminalDelivery: null, pendingProviderCleanup: null, warmTransition: null };
    const sandbox = { alive: true, answers: input.answers ?? true, signals: [] as string[], labels: [] as string[] };
    const encode = (value: string) => Buffer.from(value).toString("base64");
    const runner = { execute: vi.fn(async (request: { args?: string[] }) => {
      const args = request.args ?? [];
      const label = args[2] ?? "";
      sandbox.labels.push(label);
      if (label === "paperclip-runner-port-holders") {
        const compact = { runnerInstanceId, runId: input.runId, outbox: [], pendingTerminalDelivery: null };
        const rows = `${stateDirectory}/runner-process.identity\t${encode(identity)}\t${encode(JSON.stringify(compact))}\n`;
        return { exitCode: 0, timedOut: false, stderr: "",
          stdout: `${rows}END\t1\t${createHash("sha256").update(rows).digest("hex")}\n` };
      }
      if (label === "paperclip-runner-port-holder-check" || label === "paperclip-runner-exit-check") {
        const signal = args[8];
        if (signal) {
          sandbox.signals.push(signal);
          if (input.stopsOn !== "never") sandbox.alive = false;
          return { exitCode: 0, timedOut: false, stdout: "", stderr: "" };
        }
        return { exitCode: sandbox.alive ? 0 : 45, timedOut: false, stdout: "", stderr: "" };
      }
      if (label === "paperclip-runner-session-inspect") {
        expect(args[4]).toBe(stateDirectory);
        if (!sandbox.answers) return { exitCode: null, timedOut: true, stdout: "", stderr: "" };
        return { exitCode: 0, timedOut: false, stderr: "", stdout: JSON.stringify({
          state: { lifecycle: runnerState.lifecycle, runId: input.stateRunId ?? input.runId, normalizedSessionId: input.normalizedSessionId,
            runnerInstanceId, settled: input.settled ?? true },
          markerPid: 522, markerRunnerIdMatchesState: true, procfs: true, unreadableProcesses: input.unreadableProcesses ?? 0,
          processes: (input.runnerIdCarriers ?? (sandbox.alive && runnerState.lifecycle !== "suspended" ? [522] : []))
            .map(pid => ({ pid, state: "S", carriesRunnerId: true })),
        }) };
      }
      return { exitCode: 1, timedOut: false, stdout: "", stderr: "" };
    }) };
    return { sandbox, runner };
  }

  async function startRetainedWarmOwner(name: string, close: () => Promise<void>, sandboxInput: Omit<Parameters<typeof fakeRetainedRunnerSandbox>[0], "runId" | "normalizedSessionId" | "remoteCwd">) {
    const runId = randomUUID();
    const current = { ...execution,
      binding: { ...execution.binding, runId, executionWorkspaceId: name },
      session: { ...execution.session, normalizedSessionId: name, lifecyclePolicy: { mode: "warm" as const, idleTimeoutMs: 60_000 } },
    } as NativeExecutionInputV1;
    const fake = fakeRetainedRunnerSandbox({ runId, normalizedSessionId: name, remoteCwd: `/tmp/${name}`, ...sandboxInput });
    const target = { kind: "remote" as const, transport: "sandbox" as const, environmentId: name, remoteCwd: `/tmp/${name}`,
      sandboxLeaseAcquisition: { outcome: "created" as const, providerLeaseId: name }, runner: fake.runner };
    state.execute.mockReset().mockImplementationOnce(async options => {
      await options.onSession?.({ close });
      return { result: { summary: "completed" }, terminal: { runTerminalState: "succeeded" },
        turnId: name, normalizedSessionId: name, providerSessionId: name, driverKind: "test", driverVersion: "1",
        nativeEventCount: 1, highestContiguousSourceSeq: 1, usage: null };
    });
    await expect(executePaperclipNativeSession({ db: leaseDb(current), execution: current, runnerInstanceId: name,
      runnerExecutionTarget: target as never })).resolves.toMatchObject({ exitCode: 0 });
    return { current, ...fake, finishedDb: leaseDb(current, {}, {}, [], {}, "succeeded") };
  }

  // Fork seam: the retained Runner's identity probe answers rows ending in END\t1\t<sha256> (fakeRetainedRunnerSandbox above).
  // These are upstream's cases with the fork fixture; upstream's own copies in native-session-executor.test.ts stay red.
  it("stops the retained Runner of a finished warm owner that refused suspend and releases it without a checkpoint when its environment is deleted", async () => {
    const name = "warm-retained-runner-refused-suspend";
    const close = vi.fn<() => Promise<void>>(async () => { throw refusedSuspend(); });
    const { sandbox, finishedDb, current } = await startRetainedWarmOwner(name, close, {});
    state.persistActivity.mockClear();
    expect(await closeWarmNativeSessionsForEnvironment({ environmentId: name, reason: "environment deleted",
      forceStopUnsettled: true, db: finishedDb })).toEqual({ closed: 1, busy: 0, failed: 0, failures: [] });
    expect(close).toHaveBeenCalledOnce();
    expect(sandbox.signals).toEqual(["TERM"]);
    expect(sandbox.alive).toBe(false);
    expect(sandbox.labels).toContain("paperclip-runner-exit-check");
    expect(state.persistActivity).toHaveBeenCalledWith(finishedDb, expect.objectContaining({
      action: "native.runner_port_holder_retired", details: expect.objectContaining({ holderRunId: current.binding.runId, outcome: "stopped" }) }));
    expect(readNativeSessionIdleWork()).toBe("none");
  });

  it("keeps a finished warm owner whose retained Runner survives the stop", async () => {
    const name = "warm-retained-runner-survives";
    const close = vi.fn<() => Promise<void>>(async () => { throw refusedSuspend(); });
    const { sandbox, finishedDb } = await startRetainedWarmOwner(name, close, { stopsOn: "never" });
    const wait = { ...warmRetainedRunnerStopWait };
    Object.assign(warmRetainedRunnerStopWait, { waitMs: 20, pollMs: 5 });
    try {
      expect(await closeWarmNativeSessionsForEnvironment({ environmentId: name, reason: "environment deleted",
        forceStopUnsettled: true, db: finishedDb })).toMatchObject({ closed: 0, failed: 1 });
    } finally { Object.assign(warmRetainedRunnerStopWait, wait); }
    expect(sandbox.signals).toEqual(["TERM", "KILL"]);
    expect(sandbox.labels).not.toContain("paperclip-runner-exit-check");
    expect(readNativeSessionIdleWork()).toBe("present");
    close.mockResolvedValue(undefined);
    expect(await closeWarmNativeSessionsForEnvironment({ environmentId: name, reason: "test cleanup" })).toMatchObject({ closed: 1 });
  });

  // Fork: the Runner's last events were confirmed too late, so the close failed; the Runner had suspended all the same.
  const suspendedInFailedClose = () => new NativeSessionCloseUnrecoverableError({ runnerSuspended: true, runnerRetained: false,
    providerDrained: false, suspensionState: null, proofWindowEnd: "proven" });

  // Fork: the Runner suspended, but its answer to that never came.
  const unansweredSuspend = (commandStatus = "pending") => new NativeSessionCloseUnrecoverableError({ runnerSuspended: false, runnerRetained: false,
    providerDrained: true, suspensionState: { commandStatus, runnerLifecycle: "suspended", runnerIdentityMatches: true }, proofWindowEnd: "suspend_not_completed" });

  it.each([["its last events were confirmed too late", suspendedInFailedClose], ["its answer never came", unansweredSuspend]] as const)(
    "releases at its first failed close a warm owner whose Runner suspended and is gone from the sandbox: %s", async (label, failure) => {
    const close = vi.fn<() => Promise<void>>(async () => { throw failure(); });
    const { sandbox } = await startRetainedWarmOwner(`warm-suspended-in-failed-close-${label.replaceAll(" ", "-")}`, close, { lifecycle: "suspended" });
    sandbox.alive = false;
    expect(await closeIdleWarmNativeSessionsForRestart()).toEqual({ closed: 1, busy: 0, failed: 0, failures: [] });
    expect(close).toHaveBeenCalledOnce();
    expect(sandbox.signals).toEqual([]);
    expect(readNativeSessionIdleWork()).toBe("none");
  });

  it("keeps a warm owner whose suspended Runner the next close can still save", async () => {
    const close = vi.fn<() => Promise<void>>(async () => { throw unansweredSuspend("completed"); });
    const { sandbox } = await startRetainedWarmOwner("warm-suspended-saved-by-the-next-close", close, { lifecycle: "suspended" });
    sandbox.alive = false;
    expect(await closeIdleWarmNativeSessionsForRestart()).toMatchObject({ closed: 0, failed: 1 });
    close.mockResolvedValue(undefined);
    expect(await closeIdleWarmNativeSessionsForRestart()).toMatchObject({ closed: 1 });
    expect(close).toHaveBeenCalledTimes(2);
  });

  it("asks the sandbox again at a later close when it did not answer at the first", async () => {
    const failure = suspendedInFailedClose();
    const close = vi.fn<() => Promise<void>>(async () => { throw failure; });
    const { sandbox } = await startRetainedWarmOwner("warm-suspended-asked-again", close, { lifecycle: "suspended", answers: false });
    sandbox.alive = false;
    expect(await closeIdleWarmNativeSessionsForRestart()).toMatchObject({ closed: 0, failed: 1 });
    expect(readNativeSessionIdleWork()).toBe("present");
    sandbox.answers = true;
    expect(await closeIdleWarmNativeSessionsForRestart()).toMatchObject({ closed: 1, failed: 0 });
    expect(readNativeSessionIdleWork()).toBe("none");
  });

  it("asks a sandbox that does not answer only at the first closes, however often the session is closed", async () => {
    const failure = suspendedInFailedClose();
    const close = vi.fn<() => Promise<void>>(async () => { throw failure; });
    const { sandbox } = await startRetainedWarmOwner("warm-suspended-asked-a-few-times", close, { lifecycle: "suspended", answers: false });
    sandbox.alive = false;
    for (let sweep = 0; sweep < 7; sweep++) expect(await closeIdleWarmNativeSessionsForRestart()).toMatchObject({ closed: 0, failed: 1 });
    expect(close).toHaveBeenCalledTimes(7);
    expect(sandbox.labels.filter(label => label === "paperclip-runner-session-inspect")).toHaveLength(WARM_IDLE_CLOSE_MAX_RETRIES + 1);
    close.mockResolvedValue(undefined);
    expect(await closeIdleWarmNativeSessionsForRestart()).toMatchObject({ closed: 1 });
  });

  it.each([
    ["its state still holds unsent work", { settled: false }],
    ["its state is another run's", { stateRunId: "another-run" }],
    ["it is not suspended", { lifecycle: "ready", runnerIdCarriers: [] }],
    ["a process of it is left", { runnerIdCarriers: [522] }],
    ["a process could not be read", { unreadableProcesses: 1 }],
    ["the sandbox does not answer", { answers: false }],
  ] as const)("keeps a warm owner whose Runner suspended in a failed close while %s", async (label, sandboxInput) => {
    const close = vi.fn<() => Promise<void>>(async () => { throw suspendedInFailedClose(); });
    const { sandbox } = await startRetainedWarmOwner(`warm-suspended-not-over-${label.replaceAll(/[^a-z]+/g, "-")}`, close,
      { lifecycle: "suspended", ...sandboxInput } as never);
    sandbox.alive = false;
    expect(await closeIdleWarmNativeSessionsForRestart()).toMatchObject({ closed: 0, failed: 1 });
    expect(await closeIdleWarmNativeSessionsForRestart(), "nor at the next try").toMatchObject({ closed: 0, failed: 1 });
    expect(sandbox.signals).toEqual([]);
    expect(readNativeSessionIdleWork()).toBe("present");
    close.mockResolvedValue(undefined);
    expect(await closeIdleWarmNativeSessionsForRestart()).toMatchObject({ closed: 1 });
  });

  const refusedSuspend = () => new NativeSessionCloseUnrecoverableError({ runnerSuspended: false, runnerRetained: true,
    providerDrained: true, suspensionState: { commandStatus: "failed", runnerLifecycle: "ready", runnerIdentityMatches: true },
    proofWindowEnd: "suspend_not_completed" });

  describe("warm session identity transitions", () => {
    let previousHome: string | undefined;
    let isolatedHome: string;
    beforeEach(async () => {
      previousHome = process.env.PAPERCLIP_HOME;
      isolatedHome = await mkdtemp(join(tmpdir(), "native-identity-transition-"));
      process.env.PAPERCLIP_HOME = isolatedHome;
    });
    afterEach(async () => {
      await closeIdleWarmNativeSessionsForRestart();
      if (previousHome === undefined) delete process.env.PAPERCLIP_HOME;
      else process.env.PAPERCLIP_HOME = previousHome;
      await rm(isolatedHome, { recursive: true, force: true });
    });
    const result = {
      result: { summary: "completed" }, terminal: { runTerminalState: "succeeded" },
      turnId: "turn", normalizedSessionId: "old", providerSessionId: "provider",
      driverKind: "test", driverVersion: "1", nativeEventCount: 1,
      highestContiguousSourceSeq: 1, usage: null,
    };
    function fixture(name: string) {
      const base = {
        ...execution,
        binding: { ...execution.binding, runId: `${name}-first`, executionWorkspaceId: name },
        session: { ...execution.session, normalizedSessionId: `${name}-old`,
          lifecyclePolicy: { mode: "warm" as const, idleTimeoutMs: 60_000 } },
      } as NativeExecutionInputV1;
      const next = { ...base, binding: { ...base.binding, runId: `${name}-second` },
        session: { ...base.session, normalizedSessionId: `${name}-new` } };
      const run = (input: NativeExecutionInputV1) => executePaperclipNativeSession({
        db: leaseDb(input), execution: input, runnerInstanceId: "runner",
      });
      return { base, next, run };
    }

    it.each(["closed", "closed-missing-checkpoint", "rebootedAt", "restoredFromSnapshotAt", "healthy"] as const)("handles a dead cached owner without silently starting a fresh session: %s", async mode => {
      const actual = await vi.importActual<typeof import("../../vendor/paperclip-runner/index.js")>("../../vendor/paperclip-runner/index.js");
      if (mode === "closed-missing-checkpoint") {
        const issues = vi.spyOn(issueServiceModule, "issueService").mockReturnValue({
          update: vi.fn(async () => ({ status: "blocked", statusVersion: 1 })),
        } as unknown as ReturnType<typeof issueServiceModule.issueService>);
        onTestFinished(() => issues.mockRestore());
      }
      const { base } = fixture(`dead-owner-${mode}`);
      const next = { ...base, binding: { ...base.binding, runId: `dead-owner-${mode}-second` } };
      const detach = vi.fn(async () => undefined), close = vi.fn(async () => undefined);
      const snapshot = vi.fn(async () => ({ schema: "test", retained: "conversation" }));
      const owner = { close, detachControllerForRestart: detach, snapshot,
        identity: () => ({ ...base.binding, sessionId: base.session.normalizedSessionId }),
        attachRun: vi.fn(async () => { throw new actual.NativeRunnerClosedBeforeAttachmentError(); }) };
      const target = (signal = false) => ({ kind: "remote" as const, transport: "sandbox" as const,
        environmentId: "environment", leaseId: "lease", providerKey: "boat", remoteCwd: isolatedHome,
        sandboxLeaseAcquisition: { outcome: signal ? "resumed" as const : "created" as const, providerLeaseId: "same-box",
          ...(signal && mode !== "closed" && mode !== "closed-missing-checkpoint" && mode !== "healthy" ? { [mode]: "2026-11-25T12:00:00.000Z" } : {}) },
        // An empty holder inventory is complete only with its END line (count and digest of the rows).
        runner: { execute: vi.fn(async (request?: { args?: string[] }) => ({ exitCode: 0, signal: null, timedOut: false, stderr: "", pid: null, startedAt: new Date().toISOString(),
          stdout: request?.args?.[2] === "paperclip-runner-port-holders" ? `END\t0\t${createHash("sha256").update("").digest("hex")}\n` : "" })) } });
      const restore = vi.spyOn(controllerRecovery, "resolveNativeControllerRecovery").mockResolvedValue({ kind: "no_prior_execution" });
      onTestFinished(() => restore.mockRestore());
      let attachmentAttempts = 0;
      state.execute.mockReset().mockImplementationOnce(async options => {
        state.createBackend.mock.calls.at(-1)![1].codexTransportFactory!();
        const factory = state.createTransport.mock.calls.at(-1)![0];
        const identity = { ...factory.prpIdentity, normalizedSessionId: base.session.normalizedSessionId };
        await mkdir(join(factory.stateDirectory!, "control-plane"), { recursive: true });
        await mkdir(join(factory.stateDirectory!, "runner"), { recursive: true });
        await writeFile(join(factory.stateDirectory!, "control-plane", "control-plane-state.json"), JSON.stringify(durableControlPlaneState(identity)));
        await writeFile(join(factory.stateDirectory!, "runner", "runner-state.json"), JSON.stringify(durableRunnerState(identity, "suspended")));
        await options.onSession?.(owner);
        if (mode === "closed") await options.onCheckpoint?.({ ...await snapshot(),
          identity: { ...base.binding, sessionId: base.session.normalizedSessionId } });
        return { ...result, normalizedSessionId: base.session.normalizedSessionId };
      }).mockImplementationOnce(async options => {
        expect(options.input.binding.runId).toBe(next.binding.runId);
        expect(options.input.session.normalizedSessionId).toBe(base.session.normalizedSessionId);
        if (mode === "closed" || mode === "closed-missing-checkpoint" || mode === "healthy") {
          expect(options.existingSession).toBe(owner);
          attachmentAttempts++;
          if (mode !== "healthy") {
            Object.assign(options.backend, { descriptor: () => ({ kind: "test", name: "closed transport fixture" }) });
            return actual.executeNativeSession(options as never);
          }
        } else {
          expect(options.existingSession).toBeUndefined();
          expect(detach).toHaveBeenCalledOnce();
          expect(restore).toHaveBeenCalled();
        }
        return { ...result, normalizedSessionId: base.session.normalizedSessionId };
      }).mockImplementationOnce(async options => {
        expect(mode).toBe("closed");
        expect(options.input.binding.runId).toBe(next.binding.runId);
        expect(options.input.session.normalizedSessionId).toBe(base.session.normalizedSessionId);
        expect(options.existingSession).toBeUndefined();
        expect(detach).toHaveBeenCalledOnce();
        expect(restore).toHaveBeenCalled();
        return { ...result, normalizedSessionId: base.session.normalizedSessionId };
      });
      await executePaperclipNativeSession({ db: leaseDb(base), execution: base, runnerInstanceId: "runner", useRunnerd: true, runnerExecutionTarget: target() });
      // The first run makes the one backend the cached owner was built on.
      const firstRunBackends = state.createBackend.mock.calls.length;
      expect(firstRunBackends).toBe(1);
      const followUpBackends = () => state.createBackend.mock.invocationCallOrder.slice(firstRunBackends);
      restore.mockClear();
      const currentDb = leaseDb(next);
      const nextDb = { ...currentDb, select: (columns?: Record<string, unknown>) => columns?.status && columns?.runnerProfileJson
        ? { from: () => ({ where: () => ({ limit: () => Promise.resolve([{ status: "succeeded", runnerProfileJson: { nativeExecutionInput: base } }]) }) }) }
        : currentDb.select(columns as never) } as unknown as Db;
      const followUp = executePaperclipNativeSession({ db: nextDb, execution: next, runnerInstanceId: "runner", useRunnerd: true, runnerExecutionTarget: target(true) });
      if (mode === "closed-missing-checkpoint") {
        await expect(followUp).rejects.toThrow("native_runner_checkpoint_missing_after_closed_owner");
        expect(state.execute).toHaveBeenCalledTimes(2); // Initial run + failed attachment; no fresh session.
        // The attachment to the cached owner is the warm fast path, which makes no backend, and
        // no fallback backend is made after the dead owner is let go: the follow-up makes none.
        expect(detach).toHaveBeenCalledOnce();
        expect(followUpBackends()).toEqual([]);
        expect(close).not.toHaveBeenCalled();
        return;
      }
      const answer = await followUp;
      expect(answer.summary).toBe("completed");
      expect(state.execute).toHaveBeenCalledTimes(mode === "closed" ? 3 : 2);
      expect(attachmentAttempts).toBe(mode === "closed" || mode === "healthy" ? 1 : 0);
      // A healthy owner is attached on the warm fast path: no backend. Every other follow-up makes
      // exactly one, for its fresh owner, and only after the dead owner was let go.
      expect(followUpBackends()).toHaveLength(mode === "healthy" ? 0 : 1);
      if (mode !== "healthy") expect(followUpBackends()[0]).toBeGreaterThan(detach.mock.invocationCallOrder[0]!);
      expect(close).not.toHaveBeenCalled();
      if (mode === "healthy") expect(detach).not.toHaveBeenCalled();
    });
  });

  it("visits most-recently-used owners first and stops a retirement sweep between owners after abort", async () => {
    await closeIdleWarmNativeSessionsForRestart();
    const abort = new AbortController();
    const closes: ReturnType<typeof vi.fn>[] = [];
    vi.useFakeTimers();
    try {
      for (let index = 0; index < 3; index++) {
        vi.advanceTimersByTime(1);
        const name = `restart-abort-${index}`;
        const current = { ...execution, binding: { ...execution.binding, runId: name,
          agentId: "restart-abort-agent", issueId: name, executionWorkspaceId: name },
          session: { ...execution.session, normalizedSessionId: name,
            lifecyclePolicy: { mode: "warm" as const, idleTimeoutMs: 60_000 } } } as NativeExecutionInputV1;
        const close = vi.fn(async () => { abort.abort(); });
        closes.push(close);
        state.execute.mockReset().mockImplementationOnce(async options => {
          await options.onSession?.({ close });
          return { result: { summary: "Completed" }, terminal: { runTerminalState: "succeeded" },
            turnId: name, normalizedSessionId: name, providerSessionId: name, driverKind: "test", driverVersion: "1",
            nativeEventCount: 1, highestContiguousSourceSeq: 1, usage: null };
        });
        await executePaperclipNativeSession({ db: leaseDb(current), execution: current, runnerInstanceId: name });
      }
      expect(await closeIdleWarmNativeSessionsForRestart({ abort: abort.signal })).toMatchObject({ closed: 1 });
      expect(closes[2]).toHaveBeenCalledOnce();
      expect(closes[1]).not.toHaveBeenCalled();
      expect(closes[0]).not.toHaveBeenCalled();
    } finally { await closeIdleWarmNativeSessionsForRestart(); vi.useRealTimers(); }
  });

  it("closes idle warm sessions of different agents in parallel and one at a time within an agent", async () => {
    await closeIdleWarmNativeSessionsForRestart();
    const owners = [["agent-close-a", "first"], ["agent-close-a", "second"], ["agent-close-b", "only"]] as const;
    const finishers = new Map<string, () => void>();
    let released = false;
    const closes = new Map<string, ReturnType<typeof vi.fn<() => Promise<void>>>>();
    vi.useFakeTimers({ toFake: ["Date"] });
    try {
      for (const [index, [agentId, label]] of owners.entries()) {
        vi.setSystemTime(Date.UTC(2026, 0, 1, 0, 0, index));
        const name = `parallel-close-${agentId}-${label}`;
        const close = vi.fn(() => released ? Promise.resolve() : new Promise<void>(resolve => { finishers.set(name, resolve); }));
        closes.set(name, close);
        const warmExecution = { ...execution, binding: { ...execution.binding, agentId, issueId: name, runId: name, executionWorkspaceId: name },
          session: { ...execution.session, normalizedSessionId: name,
            lifecyclePolicy: { mode: "warm" as const, idleTimeoutMs: 60_000 } } } as NativeExecutionInputV1;
        state.execute.mockReset().mockImplementationOnce(async options => {
          await options.onSession?.({ close });
          return { result: { summary: "Completed" }, terminal: { runTerminalState: "succeeded" },
            turnId: name, normalizedSessionId: name, providerSessionId: name, driverKind: "test", driverVersion: "1",
            nativeEventCount: 1, highestContiguousSourceSeq: 1, usage: null };
        });
        await executePaperclipNativeSession({ db: leaseDb(warmExecution), execution: warmExecution, runnerInstanceId: name });
      }
      // Restart fairness visits the newest local owner first; keep the same
      // per-agent exclusion and cross-agent overlap assertions below.
      const first = closes.get("parallel-close-agent-close-a-second")!;
      const second = closes.get("parallel-close-agent-close-a-first")!;
      const other = closes.get("parallel-close-agent-close-b-only")!;
      const closing = closeIdleWarmNativeSessionsForRestart();
      await vi.waitFor(() => {
        expect(first).toHaveBeenCalledOnce();
        expect(other).toHaveBeenCalledOnce();
      });
      await new Promise(resolve => setTimeout(resolve, 50));
      expect(second).not.toHaveBeenCalled();
      finishers.get("parallel-close-agent-close-a-second")!();
      await vi.waitFor(() => expect(second).toHaveBeenCalledOnce());
      finishers.get("parallel-close-agent-close-a-first")!();
      finishers.get("parallel-close-agent-close-b-only")!();
      expect(await closing).toEqual({ closed: 3, busy: 0, failed: 0, failures: [] });
    } finally {
      released = true;
      for (const finish of finishers.values()) finish();
      await closeIdleWarmNativeSessionsForRestart();
      vi.useRealTimers();
    }
  });
});

describe("native session bounded recovery", () => {

  it("settles provider output without a result once, with one system failure notice and no recovery wake", async () => {
    const updates: Array<{ table: unknown; values: Record<string, unknown> }> = [];
    const failure = new Error("native_provider_output_without_result: provider produced output but no complete answer could be saved");
    state.execute.mockReset().mockRejectedValueOnce(failure);
    state.upsertRecoveryAction.mockReset().mockResolvedValue({});
    const addComment = vi.fn(async () => ({}));
    const service = vi.spyOn(issueServiceModule, "issueService").mockReturnValue({
      update: vi.fn(async () => ({ status: "blocked", statusVersion: 7 })), addComment,
    } as unknown as ReturnType<typeof issueServiceModule.issueService>);
    try {
      await expect(executePaperclipNativeSession({ db: leaseDb(execution, {}, {}, updates), execution, runnerInstanceId: "runner" })).rejects.toBe(failure);
      expect(updates.find(update => update.table === nativeRunFinalizations && update.values.phase === "terminal_failure")?.values).toMatchObject({
        failureCode: "native_provider_output_without_result", nextAttemptAt: null,
        failureDetail: { recoverable: false, nextAction: expect.stringContaining("nothing was re-sent") },
      });
      expect(state.upsertRecoveryAction).toHaveBeenCalledWith(expect.objectContaining({ cause: "native_provider_output_without_result", ownerType: "board", wakePolicy: null }));
      expect(addComment).toHaveBeenCalledExactlyOnceWith(execution.binding.issueId, expect.stringContaining("question remains unanswered"), {},
        expect.objectContaining({ authorType: "system", presentation: { kind: "system_notice", tone: "danger", detailsDefaultOpen: false } }), expect.anything());
      expect(state.execute).toHaveBeenCalledTimes(1);
    } finally { service.mockRestore(); }
  });

  it.each(["pending", "acknowledged"])("preserves a %s Stop when cancellation wins before the first turn", async (dispatchState) => {
    const updates: Array<{ table: unknown; values: Record<string, unknown> }> = [];
    const stop: Record<string, unknown> = {};
    const db = leaseDb(execution, {}, stop, updates);
    state.execute.mockReset().mockImplementationOnce(async (options) => {
      Object.assign(stop, { nativeCancellation: {
        schema: "paperclip.native-cancellation.v1", ...execution.binding,
        scope: "run", reasonCode: "cancellation_run_only", dispatchState,
        dispatched: true, intentAuditId: "intent", acknowledgementAuditId: "ack",
      } });
      vi.spyOn(db, "update").mockReturnValueOnce({ set: () => ({ where: () => ({ returning: async () => [] }) }) } as never);
      await options.getFirstTurnQueuedInput!();
      throw new Error("native_session_cancelled");
    });
    state.upsertRecoveryAction.mockClear();
    await expect(executePaperclipNativeSession({
      db, execution, runnerInstanceId: "stop-before-first-turn",
    })).rejects.toThrow("native_cancellation_pending_recovery");
    expect(updates.some(update => update.table === heartbeatRuns && update.values.status === "failed")).toBe(false);
    expect(state.upsertRecoveryAction).not.toHaveBeenCalled();
  });
});

describe("runnerd provider runtime wiring", () => {
  const copySyncedFiles = async (operations: Array<{ files: Array<{ sourcePath: string; targetPath: string }> }>) => {
    for (const operation of operations) for (const file of operation.files) await cp(file.sourcePath, file.targetPath);
  };

  function scopedNativeExecution(suffix: string): NativeExecutionInputV1 {
    return {
      ...execution,
      binding: {
        ...execution.binding,
        companyId: `company-${suffix}`,
        runId: `run-${suffix}`,
        agentId: `agent-${suffix}`,
        executionWorkspaceId: `workspace-${suffix}`,
      },
      session: { ...execution.session, normalizedSessionId: `session-${suffix}` },
    };
  }

  function priorNativeRunDb(priorExecution: NativeExecutionInput, status = "succeeded"): Db {
    return {
      select: () => ({ from: (table: unknown) => {
        const result = Promise.resolve(table === heartbeatRuns ? [{
          status, runnerProfileJson: { nativeExecutionInput: priorExecution },
        }] : []);
        const query = { then: result.then.bind(result), where: () => query, limit: () => query };
        return query;
      } }),
    } as unknown as Db;
  }

  async function initializeScopedRunnerRoot(current: NativeExecutionInput, runnerInstanceId: string) {
    state.createBackend.mockClear();
    state.createTransport.mockClear();
    await createRunnerdBackend({ db: leaseDb(current), execution: current, runnerInstanceId });
    state.createBackend.mock.calls[0]![1].codexTransportFactory!();
    return state.createTransport.mock.calls[0]![0].stateDirectory!;
  }

  async function writeRunnerAuthority(root: string, identity: Record<string, unknown>, lifecycle: string) {
    await mkdir(join(root, "control-plane"), { recursive: true });
    await mkdir(join(root, "runner"), { recursive: true });
    await writeFile(join(root, "control-plane", "control-plane-state.json"), JSON.stringify(durableControlPlaneState(identity)));
    await writeFile(join(root, "runner", "runner-state.json"), JSON.stringify(durableRunnerState(identity, lifecycle)));
  }

  let isolatedStateDirectory: string;
  let previousStateDirectory: string | undefined;

  beforeEach(async () => {
    previousStateDirectory = process.env.PAPERCLIP_RUNNER_STATE_DIR;
    isolatedStateDirectory = await mkdtemp(
      join(tmpdir(), "paperclip-runnerd-wiring-"),
    );
    process.env.PAPERCLIP_RUNNER_STATE_DIR = isolatedStateDirectory;
  });

  afterEach(async () => {
    if (previousStateDirectory === undefined) {
      delete process.env.PAPERCLIP_RUNNER_STATE_DIR;
    } else {
      process.env.PAPERCLIP_RUNNER_STATE_DIR = previousStateDirectory;
    }
    await rm(isolatedStateDirectory, { recursive: true, force: true });
  });

  // A released warm Runner is relaunched for the next turn: that run claims the cached owner and retires its
  // controller. If the relaunch is then refused just before the new Runner spawns (a configuration change since
  // the gate), the refused run must relinquish that exact owner, keeping its settled checkpoint: the next message
  // is answered, exactly once, instead of meeting the stranded owner busy.
  it("a relaunch refused before its Runner spawns relinquishes the cached owner, and the next message is answered once", async () => {
    await closeIdleWarmNativeSessionsForRestart();
    const previousHome = process.env.PAPERCLIP_HOME;
    process.env.PAPERCLIP_HOME = isolatedStateDirectory;
    const current = scopedNativeExecution("refused-relaunch");
    current.session.lifecyclePolicy = { mode: "warm", idleTimeoutMs: 60_000 };
    const source = { runnerInstanceId: "released-runner", environmentLeaseId: "released-lease", runId: current.binding.runId,
      normalizedSessionId: current.session.normalizedSessionId!, turnId: "settled-turn", itemId: "settled-item" };
    const root = await initializeScopedRunnerRoot(current, source.runnerInstanceId);
    await writeRunnerAuthority(root, source, "ready");
    const home = join(isolatedStateDirectory, "selected-account");
    await mkdir(home, { recursive: true });
    await writeFile(join(home, "auth.json"), JSON.stringify({ OPENAI_API_KEY: "synthetic-fixture" }), { mode: 0o600 });
    const runner = { version: "fixture", digest: `sha256:${"a".repeat(64)}` };
    const task = vi.fn(async (_operation: unknown) => ({ kind: "description", taskId: "retained-task",
      launchPreparationVersion: 1, projectAuthCheckVersion: 1, warmTaskVersion: 1, releaseResumeVersion: 1, resumeIdentityVersion: 1, runner }));
    const target = { kind: "remote" as const, transport: "sandbox" as const, remoteCwd: ".", environmentId: "retained-environment",
      leaseId: source.environmentLeaseId, runnerTask: task, sandboxLeaseAcquisition: { outcome: "resumed" as const, providerLeaseId: "retained-task" } };
    const release = vi.fn(async () => structuredClone(source));
    const retireReleasedController = vi.fn(async () => ({ source: structuredClone(source), runner }));
    const session = { release, close: vi.fn(async () => {}), detachControllerForRestart: vi.fn(async () => {}), retireReleasedController };
    const validated = validatePrpStructuredRunResult({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done",
      summary: "Completed", completionClaim: { contractRevision: current.completionContract.contract.revision,
        objectiveSatisfied: true, criteria: [], remainingWork: [] }, evidence: [], verification: [], artifacts: [], attentionRequests: [] });
    if (!validated.ok) throw new Error("Invalid completion fixture");
    const answered = (turnId: string) => ({ result: validated.result, terminal: { runTerminalState: "succeeded" }, turnId,
      normalizedSessionId: source.normalizedSessionId, providerSessionId: "provider-session", driverKind: "test", driverVersion: "1",
      nativeEventCount: 1, highestContiguousSourceSeq: 1, usage: null });
    const deliveries: string[] = [];
    // The fixture never runs the Launcher, so the retained task owner is rebound without its launch receipt.
    const createOwner = pluginTaskRuntime.createPluginRunnerTaskOwner;
    const owners = vi.spyOn(pluginTaskRuntime, "createPluginRunnerTaskOwner")
      .mockImplementation(ownerInput => Object.assign(createOwner(ownerInput), { rebind: () => undefined }));
    // The settled turn's heartbeat is terminal, as it is once its run finished.
    const settledPriorDb = (bound: NativeExecutionInput) => {
      const db = leaseDb(bound);
      const select = db.select.bind(db);
      db.select = ((fields?: Record<string, unknown>) => {
        if (fields?.status === heartbeatRuns.status && fields?.runnerProfileJson === heartbeatRuns.runnerProfileJson) {
          return { from: () => ({ where: () => ({ limit: async () => [{ status: "succeeded", runnerProfileJson: { nativeExecutionInput: current } }] }) }) };
        }
        return select(fields as never);
      }) as Db["select"];
      return db;
    };
    const common = { runnerInstanceId: source.runnerInstanceId, useRunnerd: true, runnerIngressAuthorized: true,
      managedAiCredentialHome: home, managedAiCredentialIdentity: "selected-revision", managedAiAccountIdentity: "selected-account",
      runnerEnvironment: {} };
    try {
      // The settled turn: its warm owner is released and cached for the next turn.
      state.execute.mockReset().mockImplementationOnce(async options => {
        await options.onCheckpoint?.({ backendKind: "runner", driverKind: current.session.driverKind, sessionId: "driver-session",
          identity: { ...current.binding, sessionId: source.normalizedSessionId }, providerSessionId: "provider-session",
          activeTurnId: null, pendingRuntimeRequests: [] });
        await options.onSession?.(session);
        return answered(source.turnId);
      });
      await executePaperclipNativeSession({ db: leaseDb(current), execution: current, runnerExecutionTarget: target, ...common });
      await vi.waitFor(() => expect(release).toHaveBeenCalledOnce());

      // The next turn relaunches the released Runner; its launch is refused before the new Runner spawns.
      const refused = { ...current, binding: { ...current.binding, runId: `${current.binding.runId}-refused` } };
      state.execute.mockImplementationOnce(async options => {
        await options.onSessionAdmission?.();
        deliveries.push(refused.binding.runId);
        return answered("refused-turn");
      });
      const admitFreshRunnerLaunch = vi.fn(async () => { throw new ConfigurationSupersededFailure({ beforeRunnerLaunch: true }); });
      const refusal = await executePaperclipNativeSession({ db: settledPriorDb(refused), execution: refused, runnerExecutionTarget: target,
        admitFreshRunnerLaunch, ...common }).then(() => null, (error: unknown) => error);
      expect(retireReleasedController, String(refusal instanceof Error ? refusal.stack : refusal)).toHaveBeenCalledOnce();
      expect(admitFreshRunnerLaunch, String(refusal instanceof Error ? refusal.stack : refusal)).toHaveBeenCalledOnce();
      expect(refusal).toBeInstanceOf(ConfigurationSupersededFailure);
      expect(deliveries).toEqual([]);

      // The person's next message on the same task is answered, once. The relaunch never attached: the Runner
      // stays stopped and saved under the settled turn's identity.
      await writeRunnerAuthority(root, source, "suspended");
      const next = { ...current, binding: { ...current.binding, runId: `${current.binding.runId}-next` } };
      state.execute.mockImplementationOnce(async options => {
        await options.onSessionAdmission?.();
        await options.onSession?.(session);
        deliveries.push(next.binding.runId);
        return answered("next-turn");
      });
      const outcome = await executePaperclipNativeSession({ db: settledPriorDb(next), execution: next, runnerExecutionTarget: target, ...common })
        .then(result => ({ ok: true as const, result }), (error: unknown) => ({ ok: false as const, error: error instanceof Error ? error.message : String(error) }));
      expect(outcome, JSON.stringify(outcome)).toMatchObject({ ok: true });
      expect(deliveries).toEqual([next.binding.runId]);
    } finally {
      owners.mockRestore();
      state.execute.mockReset();
      await closeIdleWarmNativeSessionsForRestart();
      if (previousHome === undefined) delete process.env.PAPERCLIP_HOME;
      else process.env.PAPERCLIP_HOME = previousHome;
    }
  });

  function cursorCloudExecution(suffix: string): NativeExecutionInput {
    const current = scopedNativeExecution(`cursor-cloud-${suffix}`);
    return { ...current, schema: "paperclip.native-execution-input.v5",
      executionMode: "default", planningContext: null, runtimeContext: nativeRuntimeContextFixture(),
      provider: { kind: "cursor_cloud", model: "explicit-cloud-model", cursorCloud: {
        schema: "paperclip.cursor-cloud.config.v1", repos: [{ url: "https://github.com/acme/fixture", startingRef: "test-ref" }], timeoutMs: 60_000,
      } }, session: { ...current.session, driverKind: "cursor_cloud_api" } };
  }

  function cursorCloudOrigin(): void {
    const prior = process.env.PAPERCLIP_PUBLIC_URL;
    process.env.PAPERCLIP_PUBLIC_URL = "https://cursor-relay.example.test";
    onTestFinished(() => { if (prior === undefined) delete process.env.PAPERCLIP_PUBLIC_URL; else process.env.PAPERCLIP_PUBLIC_URL = prior; });
  }

  function cloudRelayProbe(current: NativeExecutionInput, environment: NodeJS.ProcessEnv) {
    return forwardRemoteMcpRequest({ runId: current.binding.runId,
      authorization: `Bearer ${environment.PAPERCLIP_CURSOR_CLOUD_RELAY_TOKEN}`,
      body: { jsonrpc: "2.0", id: 1, method: "tools/list" } });
  }

  function cursorCloudTransportOptions(): RunnerTransportOptions {
    state.createBackend.mock.calls.at(-1)![1].codexTransportFactory!();
    const options = state.createTransport.mock.calls.at(-1)![0];
    onTestFinished(() => rm(dirname(options.environment!.PAPERCLIP_CURSOR_CLOUD_RELAY_SOCKET_PATH!), { recursive: true, force: true }));
    return options;
  }

  async function cursorCloudTestDriver(current: NativeExecutionInput, environment: NodeJS.ProcessEnv, client?: unknown) {
    const sourceUrl = new URL("../../../../packages/paperclip-runner/src/drivers/cursor-cloud/cursor-cloud-driver.ts", import.meta.url);
    const { CursorCloudDriver } = await import(sourceUrl.href);
    const { binding, ...config } = JSON.parse(await readFile(environment.PAPERCLIP_CURSOR_CLOUD_CONFIG_PATH!, "utf8"));
    return new CursorCloudDriver({ model: "explicit-cloud-model", config, binding, environment,
      runtimeDirectory: dirname(environment.PAPERCLIP_CURSOR_CLOUD_CONFIG_PATH!), instructions: "Controlled replacement test.",
      relay: { url: environment.PAPERCLIP_CURSOR_CLOUD_RELAY_URL!, token: environment.PAPERCLIP_CURSOR_CLOUD_RELAY_TOKEN!,
        socketPath: environment.PAPERCLIP_CURSOR_CLOUD_RELAY_SOCKET_PATH!, expiresAt: Number(environment.PAPERCLIP_CURSOR_CLOUD_RELAY_EXPIRES_AT) },
      dynamicToolHandler: async () => { throw new Error("Unexpected tool call"); }, client: client as never });
  }

  it.each((["codex", "claude"] as const).flatMap(provider => (["unchanged", "external-checkpoint", "suspension-receipt", "suspension-active-owner", "changed", "changed-external-checkpoint", "runtime-context", "retirement-failed", "stale-owner", "active-owner", "missing-owner", "foreign-environment", "plugin-replaced", "plugin-managed-github", "plugin-environment-upgrade", "plugin-environment-delivered", "plugin-reuse-missing-checkpoint"] as const).filter(scenario => provider === "codex" || scenario.startsWith("plugin-")).map(scenario => [provider, scenario] as const)))("rotates an owned warm %s remote runner before checking changed configuration: %s", async (provider, scenario) => {
    const plugin = scenario.startsWith("plugin-");
    const configuredScenario = scenario === "plugin-environment-upgrade" || scenario === "plugin-environment-delivered";
    const suspensionReceipt = scenario.startsWith("suspension-");
    const reusable = suspensionReceipt || ["unchanged", "external-checkpoint", "plugin-managed-github", "plugin-environment-delivered", "plugin-reuse-missing-checkpoint"].includes(scenario);
    const { permissionPolicy: _permissionPolicy, ...claudeProfile } = QUALIFIED_ACPX_PROFILES.claude;
    const first = { ...scopedNativeExecution(`warm-admission-${provider}-${scenario}`),
      schema: "paperclip.native-execution-input.v5" as const,
      provider: provider === "claude" ? { kind: "acpx" as const, agent: "claude" as const, model: "claude-sonnet-4-6", permissionMode: "approve-all" as const, profile: claudeProfile } : { kind: "codex" as const, model: null, approvalPolicy: "never" as const },
      executionMode: "default" as const, planningContext: null, runtimeContext: nativeRuntimeContextFixture() };
    if (provider === "claude") first.session.driverKind = "acpx_runtime";
    first.session.lifecyclePolicy = { mode: "warm", idleTimeoutMs: 60_000 };
    const next = { ...first, binding: { ...first.binding, runId: `${first.binding.runId}-next` },
      session: { ...first.session, lifecyclePolicy: { mode: "warm" as const, idleTimeoutMs: suspensionReceipt || ["unchanged", "external-checkpoint", "runtime-context", "stale-owner", "missing-owner", "plugin-replaced", "plugin-managed-github", "plugin-environment-upgrade", "plugin-environment-delivered", "plugin-reuse-missing-checkpoint"].includes(scenario) ? 60_000 : 90_000 } } };
    if (scenario === "runtime-context") {
      next.runtimeContext = { ...first.runtimeContext,
        mcp: { ...first.runtimeContext.mcp, digest: "1".repeat(64) } };
      next.runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(next.runtimeContext);
    }
    const environmentId = `warm-admission-${scenario}`;
    const target = { kind: "remote" as const, transport: "sandbox" as const, environmentId,
      remoteCwd: "/home/daytona/workspace", runner: { execute: vi.fn() } };
    const identity = { runId: first.binding.runId, normalizedSessionId: first.session.normalizedSessionId!,
      runnerInstanceId: `runner-${scenario}`, environmentLeaseId: first.binding.executionWorkspaceId };
    let replacementPending=false, advertiseEnvironment=false;
    const acquisition={outcome:"resumed" as "resumed"|"replacement",providerLeaseId:"task-first"};
    const task=vi.fn(async()=>{
      if(replacementPending) {acquisition.outcome="replacement";acquisition.providerLeaseId="task-next";replacementPending=false;}
      return {kind:"description",taskId:acquisition.providerLeaseId,launchPreparationVersion:1,projectAuthCheckVersion:1,warmTaskVersion:1,
        ...(advertiseEnvironment ? {configuredEnvironmentVersion:1} : {}),
        runner:{version:"fixture",digest:`sha256:${"a".repeat(64)}`}};
    });
    const pluginTarget=plugin ? {...target,remoteCwd:".",leaseId:identity.environmentLeaseId,
      runnerTask:task,sandboxLeaseAcquisition:acquisition} : target;
    const home=join(isolatedStateDirectory,"warm-plugin-home");
    if(plugin) {
      await mkdir(home,{recursive:true});await writeFile(join(home,"auth.json"),JSON.stringify({OPENAI_API_KEY:"synthetic-fixture"}),{mode:0o600});
    }
    const configuredVariables=configuredScenario ? {PAPERCLIP_CONFIGURED_ENV_KEYS:'["FEATURE_FLAG"]',FEATURE_FLAG:"on"} : {};
    const pluginOptions=plugin ? {runnerIngressAuthorized:true,runnerEnvironment:{...(provider === "claude" ? {ANTHROPIC_API_KEY:"synthetic-fixture"} : {}),...configuredVariables},managedGitHub:scenario === "plugin-managed-github",managedAiCredentialHome:home,
      managedAiCredentialIdentity:"revision",managedAiAccountIdentity:"account"} : {};
    const resume=scenario === "plugin-replaced" || scenario === "plugin-environment-upgrade" ? vi.spyOn(environmentTaskRuntime,"resolvePluginTaskResume").mockResolvedValue("task-first") : undefined;
    const createOwner = pluginTaskRuntime.createPluginRunnerTaskOwner;
    const owners=plugin ? vi.spyOn(pluginTaskRuntime,"createPluginRunnerTaskOwner") : undefined;
    const rebind = vi.fn();
    if (scenario === "plugin-managed-github") owners!.mockImplementation(input => ({...createOwner(input),rebind}));
    if (scenario === "plugin-environment-delivered") owners!.mockImplementation(input => ({...createOwner(input),rebind,configuredEnvironmentDelivered:() => true}));
    if (scenario === "plugin-reuse-missing-checkpoint") {
      owners!.mockImplementation(input => ({ ...createOwner(input), rebind, retiredBeforeClaim: () => true }));
      const issues = vi.spyOn(issueServiceModule, "issueService").mockReturnValue({
        update: vi.fn(async () => ({ status: "blocked", statusVersion: 1 })),
      } as unknown as ReturnType<typeof issueServiceModule.issueService>);
      onTestFinished(() => issues.mockRestore());
    }

    const root = await initializeScopedRunnerRoot(first, identity.runnerInstanceId);
    await writeRunnerAuthority(root, identity, "ready");
    // Use the real control plane and persistence callback, not a handwritten marker.
    const saved = new Map<string, import("../../vendor/paperclip-runner/index.js").DurablePrpCheckpoint>();
    let persistedController: DurablePrpControlPlane | undefined;
    const restore = scenario === "external-checkpoint" || scenario === "changed-external-checkpoint"
      ? vi.spyOn(runnerCheckpoint, "restoreNativeRunnerCheckpoint").mockImplementation(async (_db, binding, directory) => {
          const checkpoint = saved.get(binding.runId);
          if (!checkpoint) throw new Error("missing test checkpoint");
          checkpoint.restoreSessionDirectory(directory);
          return checkpoint;
        }) : undefined;
    const loadSaved = scenario === "changed-external-checkpoint"
      ? vi.spyOn(runnerCheckpoint, "loadNativeRunnerCheckpoint").mockImplementation(async (_db, binding) => saved.get(binding.runId) ?? null)
      : undefined;
    if (restore) {
      const completeIdentity = { ...identity, turnId: "turn-first", itemId: "item-first" };
      // The authority must begin from a complete real state envelope.
      await rm(join(root, "control-plane"), { recursive: true, force: true });
      persistedController = new DurablePrpControlPlane({ stateDirectory: join(root, "control-plane"), identity: completeIdentity,
        expectedRunnerVersion: "warm-test", expectedRunnerDigest: `sha256:${"a".repeat(64)}` });
    }
    const order: string[] = [];
    let failRetirement = scenario === "retirement-failed";
    const firstSession = { close: vi.fn(async () => {
      order.push("retire");
      if (failRetirement) throw new Error("retirement unconfirmed");
      if (scenario === "changed-external-checkpoint") {
        persistedController!.queueCommand("runner.drain", {}, "command_close_drain_fixture");
        persistedController!.queueCommand("runner.suspend", {}, "command_close_suspend_fixture");
        await persistedController!.flushCheckpoint();
        await writeFile(join(root, "runner/runner-state.json"), JSON.stringify(durableRunnerState(identity, "suspended")));
        return;
      }
      await writeRunnerAuthority(root, identity, "suspended");
    }) };
    let launchedJournal: string[] | undefined;
    const nextSession = { close: vi.fn(async () => undefined) };
    const validated = validatePrpStructuredRunResult({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done",
      summary: "done", completionClaim: { contractRevision: first.completionContract.contract.revision, objectiveSatisfied: true,
        criteria: [], remainingWork: [] }, evidence: [], verification: [], artifacts: [], attentionRequests: [] });
    if (!validated.ok) throw new Error("Invalid completion fixture");
    const result = { result: validated.result, terminal: { runTerminalState: "succeeded" },
      turnId: "turn", normalizedSessionId: first.session.normalizedSessionId!,
      providerSessionId: "provider", driverKind: "test", driverVersion: "1",
      nativeEventCount: 1, highestContiguousSourceSeq: 1, usage: null };
    const feedback = vi.spyOn(completionFeedback, "nativeCompletionFeedback").mockResolvedValue("accepted");
    const firstDb = leaseDb(first);
    let retainedFeedback: BackendFactoryOptions["completionFeedback"];
    state.execute.mockReset().mockImplementationOnce(async options => {
      retainedFeedback = state.createBackend.mock.calls.at(-1)![1].completionFeedback;
      await options.onSession?.(firstSession);
      if (persistedController) {
        persistedController.setCheckpointPersistence(async checkpoint => { saved.set(checkpoint.runId, checkpoint); });
        await persistedController.flushCheckpoint();
        expect(JSON.parse(await readFile(join(root, "control-plane/control-plane-state.json"), "utf8")).schema)
          .toBe("paperclip.runner.external-control-plane-state.v1");
      }
      return result;
    }).mockImplementationOnce(async options => {
      order.push("execute-next");
      if (scenario === "plugin-reuse-missing-checkpoint") {
        replacementPending = true;
        throw new Error("native_runner_reuse_unavailable");
      }
      if (scenario === "changed-external-checkpoint") {
        launchedJournal = (JSON.parse(await readFile(join(root, "control-plane/control-plane-state.json"), "utf8")).commands as
          Array<{ type: string }>).map(command => command.type);
      } else if (persistedController) {
        persistedController.rotateRunIdentity({ ...identity, runId: next.binding.runId, turnId: "turn-next", itemId: "item-next" });
        await persistedController.flushCheckpoint();
        await writeFile(join(root, "runner/runner-state.json"), JSON.stringify(durableRunnerState(
          { ...identity, runId: next.binding.runId }, "ready")));
      }
      if (reusable) {
        await expect(retainedFeedback!(result.result)).resolves.toBe("accepted");
        expect(feedback).toHaveBeenLastCalledWith(firstDb, next.binding.runId, result.result);
        expect(state.toolAuthorityDefinitions).toHaveBeenLastCalledWith(expect.objectContaining({ runId: next.binding.runId }));
        feedback.mockClear();
        state.toolAuthorityDefinitions.mockRejectedValueOnce(new Error("current authority denied"));
        await expect(retainedFeedback!(result.result)).rejects.toThrow("current authority denied");
        expect(feedback).not.toHaveBeenCalled();
      }
      expect(options.existingSession).toBe(reusable ? firstSession : undefined);
      await options.onSession?.(reusable ? firstSession : nextSession);
      return result;
    });
    const older = { ...first, binding: { ...first.binding, runId: `${first.binding.runId}-older` } };
    const nextDb = leaseDb(next);
    const ordinarySelect = nextDb.select.bind(nextDb);
    nextDb.select = ((fields?: Record<string, unknown>) => fields?.status === heartbeatRuns.status
      && fields?.runnerProfileJson === heartbeatRuns.runnerProfileJson
      ? priorNativeRunDb(scenario === "stale-owner" ? older : first, ["active-owner", "suspension-active-owner"].includes(scenario) ? "running" : "succeeded").select(fields as never)
      : ordinarySelect(fields as never)) as Db["select"];
    try {
      await executePaperclipNativeSession({ db: firstDb, execution: first,
        runnerInstanceId: identity.runnerInstanceId, useRunnerd: true, runnerExecutionTarget: pluginTarget as never,...pluginOptions });
      if (suspensionReceipt) {
        // Remote suspension leaves a local identity receipt, while the Runner
        // owns its full state in the sandbox. A resumed turn must retire it.
        await writeFile(join(root, "plugin-runner-state.json"), JSON.stringify(durableRunnerState(identity, "suspended")));
        await rm(join(root, "runner/runner-state.json"));
      }
      if (scenario === "stale-owner") await writeRunnerAuthority(root, { ...identity, runId: older.binding.runId }, "ready");
      if (scenario === "missing-owner") {
        await closeWarmNativeSessionsForEnvironment({ environmentId, reason: "fixture owner loss" });
        await writeRunnerAuthority(root, identity, "ready");
        order.length = 0;
        firstSession.close.mockClear();
      }
      if(scenario === "plugin-replaced") replacementPending=true;
      if(configuredScenario) advertiseEnvironment=true;
      const continuation = executePaperclipNativeSession({ db: nextDb, execution: next,
        runnerInstanceId: `runner-next-${scenario}`, useRunnerd: true,
        runnerExecutionTarget: (scenario === "foreign-environment" ? { ...target, environmentId: `${environmentId}-other` }
          : plugin ? {...pluginTarget,leaseId:"next-core-lease"} : target) as never,...pluginOptions });
      if (scenario === "plugin-reuse-missing-checkpoint") {
        await expect(continuation).rejects.toThrow("native_runner_checkpoint_missing_after_unavailable_reuse");
        expect(state.execute).toHaveBeenCalledTimes(2); // No checkpoint means no fresh session.
      } else if (["stale-owner", "active-owner", "suspension-active-owner", "missing-owner", "foreign-environment"].includes(scenario)) {
        await expect(continuation).rejects.toThrow(["active-owner", "suspension-active-owner"].includes(scenario)
          ? "prior_owner_active" : "prior_owner_terminal_state_indeterminate");
        expect(state.execute).toHaveBeenCalledOnce();
        expect(firstSession.close).not.toHaveBeenCalled();
        expect(order).toEqual([]);
        if (suspensionReceipt) expect(JSON.parse(await readFile(join(root, "plugin-runner-state.json"), "utf8")))
          .toMatchObject({ ...identity, lifecycle: "suspended" });
      } else if (scenario === "retirement-failed") {
        await expect(continuation).rejects.toThrow("retirement unconfirmed");
        expect(state.execute).toHaveBeenCalledOnce();
        expect(order).toEqual(["retire"]);
      } else {
        await expect(continuation).resolves.toMatchObject({ exitCode: 0 });
        if(scenario === "plugin-replaced") {
          expect(resume).toHaveBeenCalledWith(nextDb,expect.objectContaining({leaseId:"next-core-lease"}));
          expect(owners!.mock.calls.at(-1)![0]).toMatchObject({resumeFrom:"task-first"});
          expect(owners!.mock.calls.at(-1)![0].adoptIdentity).toBeUndefined();
        }
        if (scenario === "plugin-managed-github" || scenario === "plugin-environment-delivered") expect(rebind).toHaveBeenCalledOnce();
        if (scenario === "plugin-environment-upgrade") {
          expect(firstSession.close).toHaveBeenCalledWith({ reason: "warm native session configuration changed" });
          expect(owners!.mock.calls.at(-1)![0]).toMatchObject({ resumeFrom: "task-first", configuredEnvironmentVersion: 1, configuredEnvironment: { FEATURE_FLAG: "on" } });
        }
        expect(order).toEqual(reusable ? ["execute-next"] : ["retire", "execute-next"]);
        if (scenario === "changed-external-checkpoint") {
          expect(launchedJournal?.slice(-2)).toEqual(["runner.drain", "runner.suspend"]);
        }
        if (["unchanged", "external-checkpoint", "suspension-receipt"].includes(scenario)) {
          if (!persistedController) await writeRunnerAuthority(root, { ...identity, runId: next.binding.runId }, "ready");
          if (suspensionReceipt) await rm(join(root, "runner/runner-state.json"));
          const third = { ...next, binding: { ...next.binding, runId: `${next.binding.runId}-third` } };
          const thirdDb = leaseDb(third);
          const thirdSelect = thirdDb.select.bind(thirdDb);
          thirdDb.select = ((fields?: Record<string, unknown>) => fields?.status === heartbeatRuns.status
            && fields?.runnerProfileJson === heartbeatRuns.runnerProfileJson
            ? priorNativeRunDb(next).select(fields as never)
            : thirdSelect(fields as never)) as Db["select"];
          state.execute.mockImplementationOnce(async options => {
            expect(options.existingSession).toBe(firstSession);
            await options.onSession?.(firstSession);
            return result;
          });
          await expect(executePaperclipNativeSession({ db: thirdDb, execution: third,
            runnerInstanceId: `runner-third-${scenario}`, useRunnerd: true,
            runnerExecutionTarget: pluginTarget as never,...pluginOptions })).resolves.toMatchObject({ exitCode: 0 });
          expect(firstSession.close).not.toHaveBeenCalled();
          expect(state.execute).toHaveBeenCalledTimes(3);
          if (suspensionReceipt) {
            expect(existsSync(join(root, "plugin-runner-state.json"))).toBe(false);
            expect(JSON.parse(await readFile(join(root, "control-plane/control-plane-state.json"), "utf8")).identity)
              .toMatchObject({ ...identity, runId: next.binding.runId });
          }
          if (restore) {
            expect(restore.mock.calls.map(([, binding]) => binding.runId)).toEqual([first.binding.runId, next.binding.runId]);
            expect(existsSync(root)).toBe(true);
          }
        }
      }
    } finally {
      restore?.mockRestore();
      loadSaved?.mockRestore();
      await persistedController?.stop();
      failRetirement = false;
      resume?.mockRestore();owners?.mockRestore();feedback.mockRestore();
      await closeWarmNativeSessionsForEnvironment({ environmentId, reason: "test cleanup" });
    }
  });

  it.each(["suspended", "ready", "identity-mismatch", "pending-outbox", "pending-terminal"] as const)(
    "cold-restores only a settled suspended warm box after live admission: %s", async mode => {
      const first = scopedNativeExecution(`suspended-live-adoption-${mode}`);
      first.session.lifecyclePolicy = { mode: "warm", idleTimeoutMs: 60_000 };
      const next = { ...first, binding: { ...first.binding, runId: `${first.binding.runId}-next` } };
      const identity = { runId: first.binding.runId, normalizedSessionId: first.session.normalizedSessionId!,
        runnerInstanceId: "retained-runner", environmentLeaseId: "retained-lease", turnId: "prior-turn", itemId: "prior-item" };
      const root = await initializeScopedRunnerRoot(first, identity.runnerInstanceId);
      await writeRunnerAuthority(root, identity, "ready");
      const snapshot = { backendKind: "runner", driverKind: first.session.driverKind,
        identity: { ...first.binding, sessionId: identity.normalizedSessionId }, providerSessionId: "same-provider-session",
        activeTurnId: null, pendingRuntimeRequests: [] };
      const previousSession = { close: vi.fn(async () => undefined) };
      const adoptedSession = { close: vi.fn(async () => undefined) };
      const result = { result: { summary: "completed" }, terminal: { runTerminalState: "succeeded" }, turnId: "provider-turn",
        normalizedSessionId: identity.normalizedSessionId, providerSessionId: snapshot.providerSessionId,
        driverKind: "test", driverVersion: "1", nativeEventCount: 1, highestContiguousSourceSeq: 1, usage: null };
      state.execute.mockReset().mockImplementationOnce(async options => {
        await options.onCheckpoint?.(snapshot);
        await options.onSession?.(previousSession);
        return result;
      }).mockImplementationOnce(async options => {
        expect(options.existingSession).toBe(mode === "ready" ? adoptedSession : undefined);
        if (mode === "suspended") expect(options.persistedSession).toMatchObject({
          identity: { sessionId: identity.normalizedSessionId }, providerSessionId: snapshot.providerSessionId });
        return result;
      });
      const target = { kind: "remote" as const, transport: "sandbox" as const, environmentId: "retained-environment",
        remoteCwd: "/workspace", runner: { execute: vi.fn() } };
      const revalidate = vi.fn(async () => undefined);
      const createBackend = state.createBackend.getMockImplementation()!;
      const inspect = vi.spyOn(remoteWarmRecoveryRuntime, "inspectRemoteWarmSessionRecovery").mockImplementation(async request => ({
        identity, checkpoint: request.loadCheckpoint(first)!, previousExecution: first, reuseProcess: true,
        remote: { providerLeaseId: "retained-sandbox", remoteCwd: target.remoteCwd }, revalidate,
      }));
      const retainedBinding = vi.spyOn(controllerRecovery, "assertNativeRetainedSandboxBinding")
        .mockResolvedValue({ remoteCwd: target.remoteCwd } as never);
      const restore = vi.spyOn(runnerCheckpoint, "restoreNativeRunnerCheckpoint").mockResolvedValue(null);
      const issueProjection = vi.spyOn(issueServiceModule, "issueService")
        .mockReturnValue({ update: vi.fn(async () => null) } as never);
      try {
        await executePaperclipNativeSession({ db: leaseDb(first), execution: first, runnerInstanceId: identity.runnerInstanceId,
          useRunnerd: true, runnerExecutionTarget: target as never });
        await closeIdleWarmNativeSessionsForRestart();
        // The server checkpoint has no suspension receipt. Its two ordinary
        // restoration probes still see ready; only the live-adoption probe
        // observes the box's later suspension (the restart/idle-close race).
        await rm(join(root, "runner/runner-state.json"));
        let reads = 0;
        target.runner.execute.mockImplementation(async (request: { args: string[] }) => {
          const script = request.args[1]!;
          // First: the holder inventory's own script says base64 too, and must not get the state read below.
          if (request.args[2] === "paperclip-runner-port-holders") return { exitCode: 0, timedOut: false, stderr: "",
            stdout: `END\t0\t${createHash("sha256").update("").digest("hex")}\n` };
          if (script.includes("base64")) {
            // Merged runtime: one ordinary restoration probe precedes the live-adoption probe (it was two before the merge).
            const late = ++reads > 1;
            return { exitCode: 0, timedOut: false, stderr: "", stdout: Buffer.from(JSON.stringify({
              ...durableRunnerState(identity, late && mode !== "ready" ? "suspended" : "ready"),
              outbox: late && mode === "pending-outbox" ? [{ sourceSeq: 1 }] : [],
              pendingTerminalDelivery: late && mode === "pending-terminal" ? { commandId: "pending" } : null,
              ...(late && mode === "identity-mismatch" ? { runnerInstanceId: "foreign-runner" } : {}),
            })).toString("base64") };
          }
          return { exitCode: 0, timedOut: false, stderr: "", stdout: script.includes("cat --")
            ? "nonce\n123\n2026-09-19T10:00:00.000Z\nretained-runner\nlinux:abcd-1234:100\n" : "" };
        });
        const db = leaseDb(next), select = db.select.bind(db);
        db.select = ((fields?: Record<string, unknown>) => fields?.status === heartbeatRuns.status
          && fields?.runnerProfileJson === heartbeatRuns.runnerProfileJson
          ? priorNativeRunDb(first).select(fields as never) : select(fields as never)) as Db["select"];
        const recoverSession = vi.fn(async () => ({ recovered: true, session: adoptedSession }));
        state.createBackend.mockReturnValueOnce({ kind: "test", recoverSession } as never);
        const following = executePaperclipNativeSession({ db, execution: next, runnerInstanceId: identity.runnerInstanceId,
          useRunnerd: true, runnerExecutionTarget: { ...target, providerKey: "daytona", leaseId: "next-lease",
            sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId: "retained-sandbox" } } as never });
        if (mode === "ready" || mode === "suspended") {
          await expect(following).resolves.toMatchObject({ exitCode: 0, sessionId: identity.normalizedSessionId });
          expect(state.execute).toHaveBeenCalledTimes(2);
          expect(recoverSession).toHaveBeenCalledTimes(mode === "ready" ? 1 : 0);
          if (mode === "suspended") {
            expect(JSON.parse(await readFile(join(root, "plugin-runner-state.json"), "utf8")))
              .toMatchObject({ ...identity, lifecycle: "suspended" });
            expect(revalidate.mock.calls.length).toBeGreaterThanOrEqual(2);
          }
        } else {
          // Both refuse (fail closed): a foreign runner id is now rejected by the identity check that runs before the idle check.
          await expect(following).rejects.toThrow(mode === "identity-mismatch" ? "runner_remote_recovery_identity_mismatch" : "remote_warm_session_not_idle");
          expect(state.execute).toHaveBeenCalledOnce();
          expect(recoverSession).not.toHaveBeenCalled();
          expect(existsSync(join(root, "plugin-runner-state.json"))).toBe(false);
        }
      } finally {
        await closeIdleWarmNativeSessionsForRestart();
        // A refused live admission leaves the retained warm owner registered; close it so later cases start clean.
        await closeWarmNativeSessionsForEnvironment({ environmentId: "retained-environment", reason: "test cleanup" });
        // A refused admission never starts the second turn: drop its unused queued implementation.
        state.execute.mockReset();
        inspect.mockRestore(); retainedBinding.mockRestore(); restore.mockRestore(); issueProjection.mockRestore();
        state.createBackend.mockReset().mockImplementation(createBackend);
      }
    });

  it.each(["codex", "acpx"] as const)("opens a remote %s replacement as a new runner, not the surviving runner it archived", async provider => {
    const base = scopedNativeExecution(`replacement-after-reattach-${provider}`);
    const current = { ...base, ...(provider === "acpx" ? { provider: { kind: "acpx", agent: "claude", model: null },
      session: { ...base.session, driverKind: "acpx_runtime" } } : {}) } as NativeExecutionInputV1;
    const driver = vi.spyOn(nativeExecutionDriver, "createNativeRunnerExecutionDriver");
    onTestFinished(() => driver.mockRestore());
    const identity = { runId: current.binding.runId, normalizedSessionId: current.session.normalizedSessionId!,
      runnerInstanceId: "admitted-codex", environmentLeaseId: "admitted-lease",
      turnId: `turn_attachment_${randomUUID()}`, itemId: `item_attachment_${randomUUID()}` };
    const root = await initializeScopedRunnerRoot(current, identity.runnerInstanceId);
    await mkdir(join(root, "control-plane"), { recursive: true });
    await writeFile(join(root, "control-plane", "control-plane-state.json"), JSON.stringify(durableControlPlaneState(identity)));
    let installed: unknown = null;
    if (provider === "acpx") {
      const packRoot = await mkdtemp(join(tmpdir(), "paperclip-replacement-pack-"));
      onTestFinished(() => rm(packRoot, { recursive: true, force: true }));
      const digest = "sha256:" + "a".repeat(64);
      const canonical = (value: unknown): string => Array.isArray(value) ? `[${value.map(canonical).join(",")}]`
        : value && typeof value === "object" ? `{${Object.keys(value).sort().map(key =>
          `${JSON.stringify(key)}:${canonical((value as Record<string, unknown>)[key])}`).join(",")}}` : JSON.stringify(value);
      const artifacts = Object.fromEntries(Object.entries({
        grokLauncher: "dist/providers/grok/launcher.cjs", nodeCommand: "node_modules/node/bin/node",
        productionLock: "pnpm-lock.yaml", opencodeCommand: "node_modules/.bin/opencode",
        opencodeExecutable: "node_modules/opencode-ai/bin/opencode.exe",
        opencodeProxy: "dist/cli/opencode-app-server-proxy.cjs", acpxSidecar: "dist/cli/acpx-runtime-sidecar.cjs",
      }).map(([key, path]) => [key, { path, sha256: digest }]));
      const payload = { compatibility: PROVIDER_PACK_COMPATIBILITY, contractDigest: digest,
        target: { platform: "linux", architecture: "x64" }, runnerSourceRevision: "a".repeat(40),
        pins: { nodeMinimum: "24.11.0", codex: QUALIFIED_ACPX_PROFILES.codex.agentRuntimeVersion,
          opencode: "1.18.34", acpx: "0.22.0", grok: QUALIFIED_ACPX_PROFILES.grok.agentRuntimeVersion,
          claudeAcp: QUALIFIED_ACPX_PROFILES.claude.agentServerVersion, codexAcp: QUALIFIED_ACPX_PROFILES.codex.agentServerVersion },
        acpxProfileDigests: Object.fromEntries(["grok", "claude", "codex"].map(agent =>
          [agent, QUALIFIED_ACPX_PROFILES[agent as "grok" | "claude" | "codex"].commandDigest])),
        distDigest: digest, artifacts,
        bridgeDigest: "sha256:" + createHash("sha256").update(digest + "\n" + digest + "\n" + digest).digest("hex") };
      installed = { schema: "paperclip-runner/remote-provider-pack/v1", payload,
        digest: "sha256:" + createHash("sha256").update(canonical(payload)).digest("hex") };
      state.bundledPackManifestPath = join(packRoot, "provider-pack.json");
      await writeFile(state.bundledPackManifestPath, JSON.stringify(installed));
      state.bundledRunnerBinary = join(packRoot, "linux-paperclip-runnerd");
      const daemon = Buffer.alloc(64); daemon.set([0x7f, 0x45, 0x4c, 0x46, 2, 1]); daemon.writeUInt16LE(62, 18);
      await writeFile(state.bundledRunnerBinary, daemon);
      state.resolveRemoteRunnerBinary.mockResolvedValue(state.bundledRunnerBinary);
      state.resolveRunnerBinary.mockReturnValue(state.bundledRunnerBinary);
    }
    let runnerStopped = false, sessionArchived = false;
    const execute = vi.fn(async (request: { args: string[] }) => {
      const script = request.args[1] ?? "";
      if (script.includes(".continuity-break-")) sessionArchived = true;
      if (request.args[2] === "paperclip-runner-recovery-check") {
        const signalled = script.includes('kill -"$6"');
        const exitCode = runnerStopped ? 45 : 0;
        if (signalled) runnerStopped = true;
        return { exitCode, timedOut: false, stderr: "", stdout: "" };
      }
      if (sessionArchived && script.includes("runner-state.json")) return { exitCode: 1, timedOut: false, stderr: "", stdout: "" };
      return { exitCode: 0, timedOut: false, stderr: "",
        stdout: request.args[0] === "--build-metadata" ? JSON.stringify({
          schema: "paperclip-runner/runnerd-build-metadata/v1", binaryName: "paperclip-runnerd",
          packageName: "@paperclipai/paperclip-runner", binaryContractVersion: 2,
          durableSessionCapabilities: ["unlimited_runtime", "connection_lease_renewal"], prpTransportModes: ["listen_ws"],
          providerPacks: installed ? [{ root: "/opt/paperclip-runner/provider-pack", manifest: installed, immutable: true }] : [],
        }) : script.includes("base64") ? Buffer.from(JSON.stringify({ ...identity, lifecycle: "suspended" })).toString("base64")
          : script.includes("cat --") ? `nonce\n123\n2026-09-19T10:00:00.000Z\n${identity.runnerInstanceId}\nlinux:abcd-1234:100\n` : "" };
    });
    state.createBackend.mockClear(); state.createTransport.mockClear();
    const nativeIdentity = { ...current.binding, sessionId: current.session.normalizedSessionId! };
    const openSession = vi.fn(async () => ({ close: async () => undefined, identity: () => nativeIdentity }));
    const freshOpenSession = vi.fn(async () => ({ close: async () => undefined, identity: () => nativeIdentity }));
    state.createBackend.mockReturnValueOnce({ kind: "test", openSession, descriptor: () => ({ name: "reattached" }) } as never)
      .mockReturnValueOnce({ kind: "test", openSession: freshOpenSession, descriptor: () => ({ name: "replacement" }) } as never);
    const backend = await createRunnerdBackend({ db: leaseDb(current), execution: current, runnerInstanceId: identity.runnerInstanceId,
      runnerIngressAuthorized: true,
      controllerPersistence: { bootId: "successor", runnerArtifact: { version: "admitted-version", digest: `sha256:${"a".repeat(64)}` } },
      runnerExecutionTarget: { kind: "remote", transport: "sandbox", remoteCwd: "/workspace",
        environmentId: "environment", leaseId: identity.environmentLeaseId, providerKey: "daytona", runner: { execute },
        effectiveCapabilities: { runnerWebSocketIngress: true },
        sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId: "sandbox" } } as never,
      restartRecovery: { kind: "reattach_remote_runner", runId: current.binding.runId, leaseOwner: "controller",
        controllerGeneration: 2, providerAttempt: 1, restartKind: "hard", recoveryRequestId: null,
        remote: { providerLeaseId: "sandbox", remoteCwd: "/workspace" } },
    });
    const factory = state.createBackend.mock.calls.at(-1)![1].codexTransportFactory!;
    factory();
    expect(state.createTransport.mock.calls.at(-1)![0]).toMatchObject({ prpIdentity: identity, adoptExistingRunner: { pid: 123 } });
    const spawnedBefore = driver.mock.calls.at(-1)![0].processStarted;
    expect(backend.descriptor()).toEqual({ name: "reattached" });
    const replaced = await backend.openReplacementSession!({ identity: nativeIdentity } as never, {} as never);
    expect(runnerStopped).toBe(true);
    const signalIndex = execute.mock.calls.findIndex(([request]) => request.args[1]?.includes('kill -"$6"'));
    const archiveIndex = execute.mock.calls.findIndex(([request]) => request.args[1]?.includes(".continuity-break-"));
    expect(signalIndex).toBeGreaterThanOrEqual(0);
    expect(signalIndex).toBeLessThan(archiveIndex);
    expect(backend.descriptor()).toEqual({ name: "replacement" });
    expect(backend.bindManagedSession(replaced)).toBe(replaced);
    expect(openSession).not.toHaveBeenCalled();
    expect(freshOpenSession).toHaveBeenCalledOnce();
    expect(state.createBackend).toHaveBeenCalledTimes(2);
    expect(execute.mock.calls.some(([request]) => request.args[1]?.includes(".continuity-break-"))).toBe(true);
    state.createBackend.mock.calls.at(-1)![1].codexTransportFactory!();
    const replacement = state.createTransport.mock.calls.at(-1)![0];
    expect(replacement.adoptExistingRunner).toBeUndefined();
    expect(replacement.prpIdentity).toMatchObject({ runId: current.binding.runId, turnId: `turn-${current.binding.runId}`,
      itemId: `item-${current.binding.runId}` });
    const spawnedAfter = driver.mock.calls.at(-1)![0].processStarted!;
    expect(spawnedAfter).not.toBe(spawnedBefore);
    expect(await Promise.race([spawnedAfter.then(() => "spawned"), Promise.resolve("pending")])).toBe("pending");
    if (provider === "acpx") {
      expect(replacement).toMatchObject({ providerNodeCommand: expect.any(String), acpxSidecarPath: expect.any(String) });
      expect(admittedNativeProviderPack(replaced, nativeIdentity)).toMatchObject({
        authority: "core_verified_selection", providerPackDigest: (installed as { digest: string }).digest });
    }
  });

  async function setupRemoteReattachReplacementFixture(options: {
    scope: string;
    provider?: "codex" | "opencode";
    installedPack?: unknown;
  }) {
    const provider = options.provider ?? "codex";
    const base = scopedNativeExecution(options.scope);
    const current = {
      ...base,
      ...(provider === "opencode" ? {
        provider: { kind: "opencode", model: null },
        session: { ...base.session, driverKind: "opencode_server" },
      } : {}),
    } as NativeExecutionInputV1;
    const identity = {
      runId: current.binding.runId,
      normalizedSessionId: current.session.normalizedSessionId!,
      runnerInstanceId: `admitted-${provider}`,
      environmentLeaseId: "admitted-lease",
      turnId: `turn_attachment_${randomUUID()}`,
      itemId: `item_attachment_${randomUUID()}`,
    };
    const root = await initializeScopedRunnerRoot(current, identity.runnerInstanceId);
    await mkdir(join(root, "control-plane"), { recursive: true });
    await writeFile(join(root, "control-plane", "control-plane-state.json"), JSON.stringify(durableControlPlaneState(identity)));
    let runnerStopped = false, sessionArchived = false;
    const execute = vi.fn(async (request: { args: string[] }) => {
      const script = request.args[1] ?? "";
      if (script.includes(".continuity-break-")) sessionArchived = true;
      if (request.args[2] === "paperclip-runner-recovery-check") {
        const signalled = script.includes('kill -"$6"');
        const exitCode = runnerStopped ? 45 : 0;
        if (signalled) runnerStopped = true;
        return { exitCode, timedOut: false, stderr: "", stdout: "" };
      }
      if (sessionArchived && script.includes("runner-state.json")) return { exitCode: 1, timedOut: false, stderr: "", stdout: "" };
      return {
        exitCode: 0,
        timedOut: false,
        stderr: "",
        stdout: request.args[0] === "--build-metadata" ? JSON.stringify({
          schema: "paperclip-runner/runnerd-build-metadata/v1", binaryName: "paperclip-runnerd",
          packageName: "@paperclipai/paperclip-runner", binaryContractVersion: 2,
          durableSessionCapabilities: ["unlimited_runtime", "connection_lease_renewal"], prpTransportModes: ["listen_ws"],
          providerPacks: options.installedPack
            ? [{ root: "/opt/paperclip-runner/provider-pack", manifest: options.installedPack, immutable: true }]
            : [],
        }) : request.args[0] === "--version" ? "1.18.34\n"
          : script.includes("base64") ? Buffer.from(JSON.stringify({ ...identity, lifecycle: "suspended" })).toString("base64")
          : script.includes("cat --") ? `nonce\n123\n2026-09-19T10:00:00.000Z\n${identity.runnerInstanceId}\nlinux:abcd-1234:100\n` : "",
      };
    });
    const nativeIdentity = { ...current.binding, sessionId: current.session.normalizedSessionId! };
    const openSession = vi.fn(async () => ({ close: async () => undefined, identity: () => nativeIdentity }));
    const freshOpenSession = vi.fn(async () => ({ close: async () => undefined, identity: () => nativeIdentity }));
    state.createBackend.mockClear();
    state.createTransport.mockClear();
    state.createBackend
      .mockReturnValueOnce({ kind: "test", openSession, descriptor: () => ({ name: "reattached" }) } as never)
      .mockReturnValueOnce({ kind: "test", openSession: freshOpenSession, descriptor: () => ({ name: "replacement" }) } as never);
    return {
      current,
      identity,
      nativeIdentity,
      freshOpenSession,
      runnerExecutionTarget: {
        kind: "remote",
        transport: "sandbox",
        remoteCwd: "/workspace",
        environmentId: "environment",
        leaseId: identity.environmentLeaseId,
        providerKey: "daytona",
        runner: { execute },
        effectiveCapabilities: { runnerWebSocketIngress: true },
        sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId: "sandbox" },
      } as never,
      restartRecovery: {
        kind: "reattach_remote_runner" as const,
        runId: current.binding.runId,
        leaseOwner: "controller",
        controllerGeneration: 2,
        providerAttempt: 1,
        restartKind: "hard" as const,
        recoveryRequestId: null,
        remote: { providerLeaseId: "sandbox", remoteCwd: "/workspace" },
      },
    };
  }

  it.each(["codex", "opencode"] as const)("reuses the active run GitHub broker when %s reattachment opens a replacement session", async provider => {
    const previousBundledManifest = state.bundledPackManifestPath;
    const previousBundledBinary = state.bundledRunnerBinary;
    const previousResolveRemote = state.resolveRemoteRunnerBinary.getMockImplementation();
    const previousResolveLocal = state.resolveRunnerBinary.getMockImplementation();
    const service = vi.spyOn(issueServiceModule, "issueService").mockReturnValue({
      update: vi.fn(async () => ({ status: "blocked", statusVersion: 1 })),
    } as unknown as ReturnType<typeof issueServiceModule.issueService>);
    onTestFinished(() => {
      service.mockRestore();
      state.bundledPackManifestPath = previousBundledManifest;
      state.bundledRunnerBinary = previousBundledBinary;
      if (previousResolveRemote) state.resolveRemoteRunnerBinary.mockImplementation(previousResolveRemote);
      if (previousResolveLocal) state.resolveRunnerBinary.mockImplementation(previousResolveLocal);
    });
    let installedPack: unknown = null;
    if (provider === "opencode") {
      const packRoot = await mkdtemp(join(tmpdir(), "paperclip-replacement-github-pack-"));
      onTestFinished(() => rm(packRoot, { recursive: true, force: true }));
      const digest = "sha256:" + "a".repeat(64);
      const canonical = (value: unknown): string => Array.isArray(value) ? `[${value.map(canonical).join(",")}]`
        : value && typeof value === "object" ? `{${Object.keys(value).sort().map(key =>
          `${JSON.stringify(key)}:${canonical((value as Record<string, unknown>)[key])}`).join(",")}}` : JSON.stringify(value);
      const artifacts = Object.fromEntries(Object.entries({
        grokLauncher: "dist/providers/grok/launcher.cjs", nodeCommand: "node_modules/node/bin/node",
        productionLock: "pnpm-lock.yaml", opencodeCommand: "node_modules/.bin/opencode",
        opencodeExecutable: "node_modules/opencode-ai/bin/opencode.exe",
        opencodeProxy: "dist/cli/opencode-app-server-proxy.cjs", acpxSidecar: "dist/cli/acpx-runtime-sidecar.cjs",
      }).map(([key, path]) => [key, { path, sha256: digest }]));
      const payload = { compatibility: PROVIDER_PACK_COMPATIBILITY, contractDigest: digest,
        target: { platform: "linux", architecture: "x64" }, runnerSourceRevision: "a".repeat(40),
        pins: { nodeMinimum: "24.11.0", codex: QUALIFIED_ACPX_PROFILES.codex.agentRuntimeVersion,
          opencode: "1.18.34", acpx: "0.22.0", grok: QUALIFIED_ACPX_PROFILES.grok.agentRuntimeVersion,
          claudeAcp: QUALIFIED_ACPX_PROFILES.claude.agentServerVersion, codexAcp: QUALIFIED_ACPX_PROFILES.codex.agentServerVersion },
        acpxProfileDigests: Object.fromEntries(["grok", "claude", "codex"].map(agent =>
          [agent, QUALIFIED_ACPX_PROFILES[agent as "grok" | "claude" | "codex"].commandDigest])),
        distDigest: digest, artifacts,
        bridgeDigest: "sha256:" + createHash("sha256").update(digest + "\n" + digest + "\n" + digest).digest("hex") };
      installedPack = { schema: "paperclip-runner/remote-provider-pack/v1", payload,
        digest: "sha256:" + createHash("sha256").update(canonical(payload)).digest("hex") };
      state.bundledPackManifestPath = join(packRoot, "provider-pack.json");
      await writeFile(state.bundledPackManifestPath, JSON.stringify(installedPack));
      state.bundledRunnerBinary = join(packRoot, "linux-paperclip-runnerd");
      const daemon = Buffer.alloc(64); daemon.set([0x7f, 0x45, 0x4c, 0x46, 2, 1]); daemon.writeUInt16LE(62, 18);
      await writeFile(state.bundledRunnerBinary, daemon);
      state.resolveRemoteRunnerBinary.mockResolvedValue(state.bundledRunnerBinary);
      state.resolveRunnerBinary.mockReturnValue(state.bundledRunnerBinary);
    } else {
      const codexRunner = await mkdtemp(join(tmpdir(), "paperclip-replacement-codex-bin-"));
      onTestFinished(() => rm(codexRunner, { recursive: true, force: true }));
      const runnerBinary = join(codexRunner, "paperclip-runnerd");
      await writeFile(runnerBinary, "runner-binary");
      state.resolveRemoteRunnerBinary.mockResolvedValue(runnerBinary);
      state.resolveRunnerBinary.mockReturnValue(runnerBinary);
    }
    const {
      current,
      identity,
      nativeIdentity,
      freshOpenSession,
      runnerExecutionTarget,
      restartRecovery,
    } = await setupRemoteReattachReplacementFixture({
      scope: `replacement-github-reattach-${provider}`,
      provider,
      installedPack,
    });
    let githubActive = false;
    let githubStopped = false;
    const deactivate = vi.fn(() => { githubActive = false; });
    const activate = vi.fn(() => {
      if (githubStopped || githubActive) throw new Error("GitHub session is closed or busy");
      githubActive = true;
      return deactivate;
    });
    const stop = vi.fn(async () => { githubStopped = true; githubActive = false; });
    githubAccess.create.mockClear();
    githubAccess.create.mockImplementationOnce(async () => ({
      env: { PAPERCLIP_GITHUB_BROKER_TOKEN: "reattach-github-capability" },
      ready: true,
      duplexRequested: false,
      activate,
      stop,
    }));
    state.execute.mockClear();
    state.execute.mockImplementationOnce(async options => {
      const replaced = await options.backend.openReplacementSession!({ identity: nativeIdentity } as never, {} as never);
      await options.onSession?.(replaced);
      state.createBackend.mock.calls.at(-1)![1].codexTransportFactory!();
      return {
        result: { summary: "done" },
        terminal: { runTerminalState: "succeeded" },
        turnId: `turn-${current.binding.runId}`,
        normalizedSessionId: current.session.normalizedSessionId,
        providerSessionId: "provider",
        driverKind: current.session.driverKind,
        driverVersion: "1",
        nativeEventCount: 1,
        highestContiguousSourceSeq: 1,
        usage: null,
      };
    });
    const { currentNativeControllerIdentity } = await import("./native-restart-recovery.js");
    const controller = await currentNativeControllerIdentity();
    const db = leaseDb(current, {
      leaseOwner: "controller",
      controllerBootId: controller.bootId,
      controllerPid: controller.pid,
      controllerGeneration: 2,
      attempt: 1,
      recoveryState: "awaiting_runner_reattach",
      recoveryHistory: [{ disposition: "reattach_remote_runner", controllerGeneration: 2, providerAttempt: 1 }],
    });
    const executionResult = await executePaperclipNativeSession({
      db,
      execution: current,
      runnerInstanceId: identity.runnerInstanceId,
      useRunnerd: true,
      managedGitHub: true,
      runnerIngressAuthorized: true,
      leaseOwner: "controller",
      runnerExecutionTarget,
      restartRecovery,
    });
    expect(executionResult.exitCode).toBe(0);
    expect(githubAccess.create).toHaveBeenCalledOnce();
    expect(activate).toHaveBeenCalledExactlyOnceWith(current.binding);
    expect(deactivate).toHaveBeenCalledOnce();
    expect(stop).toHaveBeenCalledExactlyOnceWith({ preserveLaunchers: false });
    expect(freshOpenSession).toHaveBeenCalledOnce();
    const replacementTransport = state.createTransport.mock.calls.at(-1)![0];
    expect(replacementTransport.environment?.PAPERCLIP_GITHUB_BROKER_TOKEN).toBe("reattach-github-capability");
  });

  it.each(["codex", "acpx-codex", "grok"] as const)("writes managed %s events through the current warm exporter without per-turn reads", async provider => {
    const root = await realpath(await mkdtemp(join(tmpdir(), "native-managed-refresh-")));
    const previousRoot = process.env.PAPERCLIP_RUNNER_STATE_DIR;
    process.env.PAPERCLIP_RUNNER_STATE_DIR = join(root, "runner");
    const firstHome = join(root, "first"), nextHome = join(root, "next");
    await mkdir(firstHome); await mkdir(nextHome);
    for (const home of [firstHome, nextHome]) await writeFile(join(home, "auth.json"), "{}", { mode: 0o600 });
    const current = scopedNativeExecution(`managed-refresh-${provider}`);
    current.session.lifecyclePolicy = { mode: "warm", idleTimeoutMs: 60_000 };
    if (provider !== "codex") {
      current.provider = { kind: "acpx", agent: provider === "grok" ? "grok" : "codex", model: null, permissionMode: "deny-all" } as never;
      current.session.driverKind = "acpx_runtime";
    }
    const firstStore = { read: vi.fn(async () => "first-refresh"), remove: vi.fn(async () => {}) };
    const nextStore = { read: vi.fn(async () => "next-refresh"), remove: vi.fn(async () => {}) };
    const stores = vi.spyOn(nativeCredentialStores, "createNativeCredentialStore").mockReturnValueOnce(firstStore).mockReturnValueOnce(nextStore);
    const persist = vi.spyOn(managedCredentialWriteback, "syncManagedAiCredentials").mockImplementation(async (_db, _company, _binding, _provider, read) => {
      await read(); return "rotated";
    });
    const append = vi.spyOn(nativeCredentialEvents, "appendNativeCredentialUpdate").mockImplementation(async (_db, input) => { await input.liveWriteback?.synchronize(); });
    const binding = { grantId: "10000000-0000-4000-8000-000000000001", secretId: "10000000-0000-4000-8000-000000000002", sessionEpoch: 1, versionSelector: "latest" as const };
    const session = { close: vi.fn(async () => {}), snapshot: async () => ({ backendKind: "mock" as const,
      sessionId: current.session.normalizedSessionId!, identity: { ...current.binding, sessionId: current.session.normalizedSessionId! } }) } as unknown as NativeSession;
    try {
      const backend = await createRunnerdBackend({ db: leaseDb(current), execution: current, runnerInstanceId: "managed-runner",
        managedAiCredentialHome: firstHome, managedAiCredentialWriteback: binding });
      state.createBackend.mock.calls.at(-1)![1].codexTransportFactory!();
      const retainedHook = state.createTransport.mock.calls.at(-1)![0].onCredentialsUpdated!;
      backend.bindManagedSession(session);
      await completeManagedNativeCredentialTurn(session);
      expect(persist).not.toHaveBeenCalled(); expect(firstStore.read).not.toHaveBeenCalled();
      await rm(firstHome, { recursive: true, force: true });
      const notification: PrpEvent = {
        schema: "paperclip.prp.event.v3", schemaVersion: 3, eventType: "auth.credentials.updated", sourceKind: "runner",
        sourceInstanceId: "managed-runner", sourceEventId: "refresh", sourceSeq: 1, runId: current.binding.runId,
        normalizedSessionId: current.session.normalizedSessionId!, priority: 0, emittedAt: "2020-01-01T00:00:00Z",
        payload: { schema: "paperclip.auth.credentials.updated.v1", bindingId: "harness-auth", revision: 1,
          detection: "credential_store", provider: provider === "grok" ? "grok" : "codex" },
      };
      await retainedHook(notification);
      expect(firstStore.read).toHaveBeenCalledOnce();
      // The mocked transport does not publish a durable Runner identity.
      await rm(state.createTransport.mock.calls.at(-1)![0].stateDirectory!, { recursive: true, force: true });
      const next = { ...current, binding: { ...current.binding, runId: `${current.binding.runId}-next` } };
      const nextBinding = { ...binding };
      const successor = await createRunnerdBackend({ db: leaseDb(next), execution: next, runnerInstanceId: "managed-runner",
        managedAiCredentialHome: nextHome, managedAiCredentialWriteback: nextBinding });
      successor.bindManagedSession(session);
      await completeManagedNativeCredentialTurn(session);
      await rm(nextHome, { recursive: true, force: true });
      await retainedHook(notification);
      expect(persist).toHaveBeenLastCalledWith(expect.anything(), current.binding.companyId, nextBinding,
        provider === "grok" ? "grok" : "codex", nextStore.read);
      expect(persist.mock.calls.at(-1)![2]).toBe(nextBinding);
      await session.close({ reason: "idle retirement" });
      expect(nextStore.read).toHaveBeenCalledTimes(2);
      expect(firstStore.remove).not.toHaveBeenCalled(); expect(nextStore.remove).toHaveBeenCalledOnce();
      expect(stores.mock.calls[0]![0].localHome).toContain(provider === "grok" ? "grok-home" : "codex-home");
    } finally {
      stores.mockRestore(); persist.mockRestore(); append.mockRestore();
      if (previousRoot === undefined) delete process.env.PAPERCLIP_RUNNER_STATE_DIR;
      else process.env.PAPERCLIP_RUNNER_STATE_DIR = previousRoot;
      await rm(root, { recursive: true, force: true });
    }
  });

  it.each([["codex", undefined], ["opencode", undefined], ["acpx", undefined], ["codex", "task"], ["codex", "previous-task"]] as const)(
    "uses a task-only %s driver with a prior description for %s without exposing Core paths or transferring the agent home", async (kind, describedTask) => {
    const taskExecution = { ...execution, provider: kind === "codex" ? execution.provider
      : kind === "opencode" ? { kind, model: "openai/test", permissionMode: "deny" }
      : { kind, agent: "claude", model: "claude-sonnet-4-6", permissionMode: "deny-all", claudeEffort: "high" } } as NativeExecutionInput;
    const assignedMcpTools = { definitions: () => [], has: () => false, execute: vi.fn() };
    state.createAssignedMcpTools.mockResolvedValueOnce(assignedMcpTools);
    const launcher = vi.fn();
    const registration = vi.fn();
    const driver = { prepareLaunch: vi.fn(), runnerProcessLauncher: launcher, controlPlaneRegistration: registration };
    state.toolAuthorityDefinitions.mockImplementation(async binding => [
      ...binding.readRemoteTaskFile ? [{ name: "register_deliverable" }] : [],
      ...binding.installRemoteArtifact ? [{ name: "download_artifact" }] : [],
    ] as never);
    const readWorkspaceFile = vi.fn(async () => Buffer.from("proof"));
    const writeWorkspaceFile = vi.fn(async () => "created" as const);
    const release = vi.fn(async () => {}), resume = vi.fn(async () => "resumed" as const);
    const owner = vi.spyOn(pluginTaskRuntime, "createPluginRunnerTaskOwner").mockReturnValue({ launcher, registration, driver, readWorkspaceFile, writeWorkspaceFile, release, resume, isRetired: () => false, retireSupersededTask: async () => false, retiredBeforeClaim: () => false, relaunchMayHaveStarted: () => false, configuredEnvironmentDelivered: () => false, credentialsUpdated: vi.fn(), rebind:vi.fn() });
    const description = { kind: "description" as const, launchPreparationVersion: 1 as const, projectAuthCheckVersion: 1 as const,
      releaseResumeVersion: 1 as const, resumeLaunchInputsVersion: 1 as const,
      ...(kind === "codex" ? { workspaceFileReadVersion: 1 as const, workspaceFileWriteVersion: 1 as const } : {}),
      taskId: "task", runner: { version: "fixture", digest: `sha256:${"a".repeat(64)}` } };
    const task = vi.fn(async (operation: unknown) => {
      environmentTaskOperationSchema.parse(operation);
      return description;
    });
    const target = { kind: "remote", transport: "sandbox", providerKey: "plugin", leaseId: "plugin-task-lease",
      remoteCwd: "/unused", runnerTask: task, runnerTaskProjectIds: ["10000000-0000-4000-8000-000000000001"],
      sandboxLeaseAcquisition: { outcome: "created", providerLeaseId: "task" } } as const;
    const updates: Array<{ table: unknown; values: Record<string, unknown> }> = [];
    state.createBackend.mockClear(); state.createTransport.mockClear();
    try {
      await expect(createRunnerdBackend({ db: leaseDb(execution), execution: taskExecution, runnerInstanceId: "runner", runnerExecutionTarget: target }))
        .rejects.toThrow("runner_ingress_unavailable");
      await createRunnerdBackend({ db: leaseDb(execution, {}, {}, updates), execution: taskExecution, runnerInstanceId: "runner", runnerExecutionTarget: target,
        runnerIngressAuthorized: true,
        ...(describedTask ? { pluginTaskDescription: { ...description, taskId: describedTask } } : {}),
        runnerEnvironment: { HOME: "/controller/private", PATH: "/controller/bin", OPENAI_API_KEY: "fixture-secret",
          PAPERCLIP_NATIVE_MCP_NAME: "assigned", PAPERCLIP_NATIVE_MCP_URL: "http://localhost/mcp/gateways/assigned-test",
          PAPERCLIP_NATIVE_MCP_TOKEN: "fixture-mcp-secret" } });
      expect(state.toolAuthorityDefinitions).toHaveBeenCalledWith(expect.objectContaining({ assignedMcpTools }));
      expect(state.createAssignedMcpTools).toHaveBeenCalledWith(expect.objectContaining({ gatewayPublicId: "assigned-test", bearerToken: "fixture-mcp-secret" }));
      expect(owner).toHaveBeenCalledWith(expect.objectContaining({ task, projectIds: target.runnerTaskProjectIds,
        credentialIdentity: undefined, releaseResumeVersion: 1, resumeLaunchInputsVersion: 1 }));
      expect(state.createBackend.mock.calls.at(-1)![1]).toMatchObject({ workingDirectoryAuthority: "runner_prepared_launch", environment: {} });
      state.createBackend.mock.calls.at(-1)![1].codexTransportFactory!();
      const options = state.createTransport.mock.calls.at(-1)![0];
      const expectedTools = kind === "codex" ? [{ name: "register_deliverable" }, { name: "download_artifact" }] : [];
      expect(state.createBackend.mock.calls.at(-1)![1]).toMatchObject({ dynamicTools: expectedTools });
      expect(options).toMatchObject({ resumeDynamicTools: expectedTools });
      const notification = { eventType: "auth.credentials.updated" } as never;
      await options.onCredentialsUpdated!(notification);
      expect(owner.mock.results.at(-1)!.value.credentialsUpdated).toHaveBeenCalledWith(notification);
      expect(options).toMatchObject({ ...driver, controlPlaneRegistration: expect.any(Function), runnerArtifact: { version: "fixture" },
        prpIdentity: { environmentLeaseId: "plugin-task-lease" } });
      // The registration is now a guard-installing wrapper, not the original
      // function by identity. It still forwards to the plugin's registration.
      await (options as RunnerTransportOptions & { controlPlaneRegistration: (authority: unknown) => Promise<unknown> })
        .controlPlaneRegistration({ queueCommand: vi.fn() });
      expect(registration).toHaveBeenCalledOnce();
      if (kind === "acpx") expect(options).toMatchObject({ acpxAgent: "claude", claudeEffort: "high", providerStartedTurns: true });
      else expect(options).not.toHaveProperty("providerStartedTurns");
      for (const key of ["environment", "codexCommand", "codexArgs", "runnerRuntimePaths", "readRunnerState", "archiveExternalRunnerState"]) {
        expect(options).not.toHaveProperty(key);
      }
      expect(task.mock.calls).toEqual(describedTask === "task" ? [] : [[{ kind: "describe" }]]);
      expect(release).not.toHaveBeenCalled();
      expect(resume).not.toHaveBeenCalled();
      const binding = state.toolAuthorityDefinitions.mock.calls.at(-1)![0] as unknown as {
        readRemoteApiFile?: (path: string, maxBytes: number) => Promise<Buffer>;
        readRemoteTaskFile?: (file: {contentRef: string;byteSize: number;sha256: string}) => Promise<Buffer>;
        installRemoteArtifact?: (input: { destination: string; byteSize: number; sha256: string; bytes: Buffer; authorize: () => Promise<void> }) => Promise<void>;
      };
      if (kind === "codex") {
        await expect(binding.readRemoteApiFile!("proof.txt",1024)).resolves.toEqual(Buffer.from("proof"));
        await expect(binding.readRemoteTaskFile!({contentRef:"proof.txt",byteSize:5,sha256:"a".repeat(64)})).resolves.toEqual(Buffer.from("proof"));
        expect(readWorkspaceFile).toHaveBeenCalledWith("proof.txt",5);
        const bytes = Buffer.from("proof"), sha256 = createHash("sha256").update(bytes).digest("hex");
        const authorize = vi.fn(async () => {});
        await binding.installRemoteArtifact!({ destination: "cases.json", byteSize: 5, sha256, bytes, authorize });
        expect(writeWorkspaceFile).toHaveBeenCalledWith({ path: "cases.json", bytes, byteSize: 5, sha256, mode: "create" });
        expect(authorize).toHaveBeenCalledTimes(2);
      } else {
        expect(binding.readRemoteApiFile).toBeUndefined();
        expect(binding.readRemoteTaskFile).toBeUndefined();
        expect(binding.installRemoteArtifact).toBeUndefined();
        expect(writeWorkspaceFile).not.toHaveBeenCalled();
      }
      expect(owner.mock.calls.at(-1)![0]).not.toHaveProperty("assets");
      const identity: Record<string, unknown> = options.prpIdentity!;
      await owner.mock.calls.at(-1)![0].onSessionRetained!({ schema: "paperclip.runner.durable.state.v1", lifecycle: "suspended", ...identity });
      const metadata = updates.find(update => update.values.metadata)?.values.metadata as SQL;
      expect(JSON.parse(new PgDialect().sqlToQuery(metadata).params[0] as string)).toMatchObject({
        runnerTaskIdentity: { turnId: identity.turnId, itemId: identity.itemId },
      });
    } finally { owner.mockRestore(); }
  });

  it.each((["archived", "absent", "sync-out-timeout", "boat-sync-exit-1", "permanent-read",
    "sync-out-timeout-once", "boat-sync-exit-1-once", "transport-once", "transient-then-permanent",
    "boat-sync-exit-2", "boat-sync-timed-out"] as const).flatMap(mode =>
      (["allow_replacement_after_resume_failure", "allow_replacement_after_governed_wait"] as const)
        .map(policy => [mode, policy] as const)))("prepares a resumed sandbox after a resumed rotation archived its Runner state (%s, %s)", async (mode, providerRecoveryPolicy) => {
    const archived = mode !== "absent";
    let readFailure: Error | null = mode.startsWith("sync-out-timeout") || mode === "transient-then-permanent"
      ? new Error("runner_remote_provider_state_unavailable: sync_out_timeout")
      : mode.startsWith("boat-sync-exit-1") ? new Error("Boat sync command failed (exit 1, timedOut false)")
      : mode === "transport-once" ? new Error("socket hang up")
      : mode === "boat-sync-exit-2" ? new Error("Boat sync command failed (exit 2, timedOut false)")
      : mode === "boat-sync-timed-out" ? new Error("Boat sync command failed (exit 1, timedOut true)")
      : mode === "permanent-read" ? new SyntaxError("Unexpected token") : null;
    const transientRead = mode.startsWith("sync-out-timeout") || mode.startsWith("boat-sync-exit-1")
      || mode === "transport-once" || mode === "transient-then-permanent";
    const oneShot = mode.endsWith("-once");
    let providerReads = 0;
    let recoveryReads = 0;
    const remoteCwd = join(isolatedStateDirectory, "remote-resumed-rotation");
    const current: NativeExecutionInputV1 = { ...execution,
      binding: { ...execution.binding, companyId: randomUUID(), agentId: randomUUID(), issueId: randomUUID(), runId: randomUUID() },
      session: { ...execution.session, normalizedSessionId: randomUUID(), lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
    };
    const runnerInstanceId = "resumed-rotation-runner";
    const priorIdentity = { runnerInstanceId, environmentLeaseId: "lease-resumed", runId: randomUUID(),
      normalizedSessionId: current.session.normalizedSessionId!, turnId: "turn-prior", itemId: "item-prior" };
    const remoteExecute = vi.fn(async (command: { command: string; args?: string[] }) => {
      if (command.args?.[0] === "--build-metadata") return { exitCode: 0, timedOut: false, stderr: "", stdout: JSON.stringify({
        schema: "paperclip-runner/runnerd-build-metadata/v1", binaryName: "paperclip-runnerd",
        packageName: "@paperclipai/paperclip-runner", binaryContractVersion: 2,
        durableSessionCapabilities: ["unlimited_runtime", "connection_lease_renewal"], prpTransportModes: ["listen_ws"],
      }) };
      if (command.args?.[0] === "--version") return { exitCode: 0, timedOut: false, stdout: "codex-cli 0.177.4", stderr: "" };
      // The archive script and the harness inspection run for real against
      // the local directory that stands in for the sandbox filesystem.
      if (command.args?.[1]?.includes("base64")) {
        try { return { exitCode: 0, timedOut: false, stdout: execFileSync("sh", command.args, { encoding: "utf8" }), stderr: "" }; }
        catch { return { exitCode: 1, timedOut: false, stdout: "", stderr: "" }; }
      }
      return { exitCode: 0, timedOut: false, stdout: "", stderr: "" };
    });
    const syncIn = vi.fn(async () => undefined);
    const controllerArtifact = join(isolatedStateDirectory, "rotation-fixture-runnerd");
    await writeFile(controllerArtifact, "fixture bootstrap artifact");
    // The transport turns preparation errors into a recovery refusal. Exercise
    // that existing boundary, including the server wrapper's decision to throw.
    const recover = vi.fn(async () => {
      try { await options.prepareExternalRunnerState(); return { recovered: false, reason: "prepared" }; }
      catch (error) { return { recovered: false, reason: String(error) }; }
    });
    state.createBackend.mockReturnValueOnce({ kind: "test", recoverSession: recover } as never);
    const backend = await createRunnerdBackend({ db: leaseDb(current), execution: current, runnerInstanceId, runnerIngressAuthorized: true,
      runnerRemoteBinaryPath: controllerArtifact, runnerRemoteCodexPath: controllerArtifact,
      runnerExecutionTarget: { kind: "remote", transport: "sandbox", remoteCwd, environmentId: "environment",
        leaseId: priorIdentity.environmentLeaseId, providerKey: "daytona", reusableLeaseConfigured: true,
        effectiveCapabilities: { runnerWebSocketIngress: true },
        sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId: "retained-sandbox" },
        runner: { execute: remoteExecute, syncIn, syncOut: async (...args: Parameters<typeof copySyncedFiles>) => {
          providerReads += 1;
          recoveryReads += 1;
          if (readFailure) {
            const error = mode === "transient-then-permanent" && recoveryReads > 1 ? new SyntaxError("Unexpected token") : readFailure;
            if (oneShot) readFailure = null;
            throw error;
          }
          return copySyncedFiles(...args);
        } },
        getRunnerIngressEndpoint: async () => ({ kind: "authenticated_websocket", websocketUrl: "wss://sandbox.invalid/runner",
          secretHeaders: [{ name: "Authorization", value: "fixture-ingress" }], generation: "1", refresh: vi.fn(), close: vi.fn(async () => undefined) }),
      } as never,
    });
    state.createBackend.mock.calls.at(-1)![1].codexTransportFactory!();
    const options = state.createTransport.mock.calls.at(-1)![0] as RunnerTransportOptions & {
      prepareExternalRunnerState: () => Promise<void>;
      archiveExternalRunnerState: (input: { archiveKey: string; priorIdentity: typeof priorIdentity }) => Promise<Record<string, unknown>>;
      controlPlaneRegistration: NonNullable<import("../../vendor/paperclip-runner/index.js").RunnerExecutionDriver["controlPlaneRegistration"]>;
    };
    // The resumed sandbox keeps the prior run's suspended Runner and provider state.
    const remoteSession = join(remoteCwd, ".paperclip-runtime/paperclip-runner/sessions",
      createHash("sha256").update(current.session.normalizedSessionId!).digest("hex"));
    const runnerState = durableRunnerState(priorIdentity, "suspended");
    await mkdir(join(remoteSession, "runner"), { recursive: true });
    await mkdir(join(remoteSession, "filesystem/codex-home"), { recursive: true });
    await writeFile(join(remoteSession, "runner/runner-state.json"), JSON.stringify(runnerState));
    await writeFile(join(remoteSession, "runner/codex-provider-state.json"), JSON.stringify({
      schema: "paperclip.runner.codex-provider-state.v1", lifecycle: "prepared", threadId: "retained-provider-thread",
      providerSessionId: null, activeProviderTurnId: null, config: { provider: "codex", driver: "codex_app_server" },
    }));
    // A retained failover backup makes a missing live state a hard failure.
    const backupRoot = join(options.stateDirectory!, "failover-backups/current");
    for (const directory of resolveNativeHarnessPersistenceProfile(current).directories)
      await mkdir(join(backupRoot, directory.name), { recursive: true });
    await writeFile(join(backupRoot, "runner/runner-state.json"), JSON.stringify(runnerState));
    await writeFile(join(backupRoot, "manifest.json"), JSON.stringify(buildNativeHarnessBackupManifest({
      backupRoot, execution: current, runnerInstanceId, sourceProviderLeaseId: "retained-sandbox",
      providerSessionIdentity: { providerSessionId: "retained-provider-thread", providerBackendSessionId: null, providerSessionIdentity: null },
    })));
    const archiveKey = "b".repeat(24);
    const archivedPath = join(remoteSession, "authority-epochs", `epoch-${archiveKey}`, "runner-state.json");
    if (readFailure) {
      const providerPath = join(remoteSession, "runner/codex-provider-state.json");
      const before = await readFile(providerPath, "utf8");
      const readsBefore = providerReads;
      const { logger } = await import("../../middleware/logger.js");
      const warn = vi.spyOn(logger, "warn").mockImplementation(() => undefined);
      onTestFinished(() => warn.mockRestore());
      const firstReadFailure = readFailure;
      const recovery = backend.recoverSession!({ providerRecoveryPolicy } as never, { signal: new AbortController().signal });
      if (oneShot) await expect(recovery).resolves.toEqual({ recovered: false, reason: "prepared" });
      else if (!transientRead) await expect(recovery).resolves.toMatchObject({ recovered: false,
        reason: "Error: runner_harness_state_mismatch: provider_state_unreadable" });
      else await expect(recovery).rejects.toThrow("native_session_recovery_failed: Error: runner_harness_state_mismatch: provider_state_unreadable");
      expect(providerReads - readsBefore).toBe(transientRead ? 2 : 1);
      const readWarnings = warn.mock.calls.filter(([, message]) => message === "remote provider state read failed");
      expect(readWarnings).toHaveLength(oneShot || !transientRead ? 1 : 2);
      expect(readWarnings[0]).toEqual([
        { err: firstReadFailure, runId: current.binding.runId, ...(transientRead ? { rereading: true } : {}) },
        "remote provider state read failed",
      ]);
      if (transientRead && !oneShot) expect(readWarnings[1]).toEqual([
        { err: mode === "transient-then-permanent" ? expect.any(SyntaxError) : firstReadFailure, runId: current.binding.runId },
        "remote provider state read failed",
      ]);
      expect(syncIn).not.toHaveBeenCalled();
      expect(await readFile(providerPath, "utf8")).toBe(before);
      expect(JSON.parse(await readFile(join(remoteSession, "runner/runner-state.json"), "utf8"))).toEqual(runnerState);
      expect(await readdir(dirname(remoteSession))).toEqual([basename(remoteSession)]);
      readFailure = null; // Product retry can inspect the unchanged conversation.
      await expect(options.prepareExternalRunnerState()).resolves.toBeUndefined();
      expect(await readFile(providerPath, "utf8")).toBe(before);
      return;
    }
    if (archived) {
      // A resumed rotation archives the state without preparing the host first.
      await expect(options.archiveExternalRunnerState({ archiveKey, priorIdentity })).resolves.toEqual(runnerState);
      await expect(options.prepareExternalRunnerState()).resolves.toBeUndefined();
      // Host preparation used the archived snapshot and staged nothing back.
      await expect(lstat(join(remoteSession, "runner/runner-state.json"))).rejects.toMatchObject({ code: "ENOENT" });
      expect(JSON.parse(await readFile(archivedPath, "utf8"))).toEqual(runnerState);
      expect(syncIn).not.toHaveBeenCalled();
      // The replacement Runner stops before it writes runner-state.json. Close
      // checkpointing must inspect live state, never the retired archive.
      const controller = new DurablePrpControlPlane({ stateDirectory: join(options.stateDirectory!, "control-plane"),
        identity: options.prpIdentity! as ConstructorParameters<typeof DurablePrpControlPlane>[0]["identity"],
        expectedRunnerVersion: "rotation-fixture", expectedRunnerDigest: `sha256:${"a".repeat(64)}` });
      let registration: Awaited<ReturnType<typeof options.controlPlaneRegistration>> | undefined;
      onTestFinished(async () => { await registration?.release(); await controller.stop(); });
      registration = await options.controlPlaneRegistration(controller);
      await expect(registration.checkpoint!("settled")).rejects.toThrow(
        "runner_remote_checkpoint_incomplete: exact suspended harness state unavailable (unavailable)");
    } else {
      // Without a completed rotation, missing live state still fails closed.
      await rm(join(remoteSession, "runner/runner-state.json"));
      await expect(options.prepareExternalRunnerState()).rejects.toThrow("runner_harness_state_mismatch: resumed_unavailable");
    }
  });

  // F140 run c240995d (hq 12-06 00:39Z): the resumed box's harness inspection
  // (a read-only `test -f ... && base64 <` command, timeoutMs 10_000) timed out
  // in the Boat add-on, whose own command history then did not hold it. The
  // add-on throws "result_unconfirmed, evidence=not_recorded (possibly ran)"
  // and only its message crosses the plug-in RPC (JsonRpcCallError). The
  // driver turned it into recovered:false, and allow_replacement_after_resume_failure
  // archived the saved session and replaced the conversation.
  it.each(([
    ["not_recorded", true],
    ["not_recorded", false],
    ["unknown", false],
    ["ran", false],
  ] as const))("keeps the saved conversation when the resumed box's harness inspection is unconfirmed (evidence=%s, answers on re-run %s)", async (evidence, answersOnReRun) => {
    const remoteCwd = join(isolatedStateDirectory, `remote-unconfirmed-${evidence}-${answersOnReRun}`);
    const current: NativeExecutionInputV1 = { ...execution,
      binding: { ...execution.binding, companyId: randomUUID(), agentId: randomUUID(), issueId: randomUUID(), runId: randomUUID() },
      session: { ...execution.session, normalizedSessionId: randomUUID(), lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
    };
    const runnerInstanceId = "unconfirmed-inspection-runner";
    const priorIdentity = { runnerInstanceId, environmentLeaseId: "lease-unconfirmed", runId: randomUUID(),
      normalizedSessionId: current.session.normalizedSessionId!, turnId: "turn-prior", itemId: "item-prior" };
    const unconfirmed = () => new JsonRpcCallError({ code: -32002,
      message: `Boat command result_unconfirmed, evidence=${evidence} (possibly ran).` });
    let inspections = 0;
    const remoteExecute = vi.fn(async (command: { command: string; args?: string[] }) => {
      if (command.args?.[0] === "--build-metadata") return { exitCode: 0, timedOut: false, stderr: "", stdout: JSON.stringify({
        schema: "paperclip-runner/runnerd-build-metadata/v1", binaryName: "paperclip-runnerd",
        packageName: "@paperclipai/paperclip-runner", binaryContractVersion: 2,
        durableSessionCapabilities: ["unlimited_runtime", "connection_lease_renewal"], prpTransportModes: ["listen_ws"],
      }) };
      if (command.args?.[0] === "--version") return { exitCode: 0, timedOut: false, stdout: "codex-cli 0.170.0", stderr: "" };
      if (command.args?.[1]?.includes("base64")) {
        inspections += 1;
        if (inspections === 1 || !answersOnReRun) throw unconfirmed();
        try { return { exitCode: 0, timedOut: false, stdout: execFileSync("sh", command.args, { encoding: "utf8" }), stderr: "" }; }
        catch { return { exitCode: 1, timedOut: false, stdout: "", stderr: "" }; }
      }
      return { exitCode: 0, timedOut: false, stdout: "", stderr: "" };
    });
    const syncIn = vi.fn(async () => undefined);
    const controllerArtifact = join(isolatedStateDirectory, `unconfirmed-fixture-runnerd-${evidence}-${answersOnReRun}`);
    await writeFile(controllerArtifact, "fixture bootstrap artifact");
    // The driver turns a preparation error into recovered:false with
    // String(error) as its reason (codex-app-server-driver-impl.ts recoverSession).
    const recover = vi.fn(async () => {
      try { await options.prepareExternalRunnerState(); return { recovered: false, reason: "prepared" }; }
      catch (error) { return { recovered: false, reason: String(error) }; }
    });
    state.createBackend.mockReturnValueOnce({ kind: "test", recoverSession: recover } as never);
    const backend = await createRunnerdBackend({ db: leaseDb(current), execution: current, runnerInstanceId, runnerIngressAuthorized: true,
      runnerRemoteBinaryPath: controllerArtifact, runnerRemoteCodexPath: controllerArtifact,
      runnerExecutionTarget: { kind: "remote", transport: "sandbox", remoteCwd, environmentId: "environment",
        leaseId: priorIdentity.environmentLeaseId, providerKey: "boat", reusableLeaseConfigured: true,
        effectiveCapabilities: { runnerWebSocketIngress: true },
        sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId: "retained-sandbox" },
        runner: { execute: remoteExecute, syncIn, syncOut: async (...args: Parameters<typeof copySyncedFiles>) => copySyncedFiles(...args) },
        getRunnerIngressEndpoint: async () => ({ kind: "authenticated_websocket", websocketUrl: "wss://sandbox.invalid/runner",
          secretHeaders: [{ name: "Authorization", value: "fixture-ingress" }], generation: "1", refresh: vi.fn(), close: vi.fn(async () => undefined) }),
      } as never,
    });
    state.createBackend.mock.calls.at(-1)![1].codexTransportFactory!();
    const options = state.createTransport.mock.calls.at(-1)![0] as RunnerTransportOptions & {
      prepareExternalRunnerState: () => Promise<void>;
    };
    // The resumed sandbox keeps the prior run's suspended Runner and provider state.
    const remoteSession = join(remoteCwd, ".paperclip-runtime/paperclip-runner/sessions",
      createHash("sha256").update(current.session.normalizedSessionId!).digest("hex"));
    const runnerState = durableRunnerState(priorIdentity, "suspended");
    await mkdir(join(remoteSession, "runner"), { recursive: true });
    await mkdir(join(remoteSession, "filesystem/codex-home"), { recursive: true });
    await writeFile(join(remoteSession, "runner/runner-state.json"), JSON.stringify(runnerState));
    const providerPath = join(remoteSession, "runner/codex-provider-state.json");
    await writeFile(providerPath, JSON.stringify({
      schema: "paperclip.runner.codex-provider-state.v1", lifecycle: "prepared", threadId: "retained-provider-thread",
      providerSessionId: null, activeProviderTurnId: null, config: { provider: "codex", driver: "codex_app_server" },
    }));
    const before = await readFile(providerPath, "utf8");
    const { logger } = await import("../../middleware/logger.js");
    const warn = vi.spyOn(logger, "warn").mockImplementation(() => undefined);
    onTestFinished(() => warn.mockRestore());
    const recovery = backend.recoverSession!({ providerRecoveryPolicy: "allow_replacement_after_resume_failure" } as never,
      { signal: new AbortController().signal });
    if (answersOnReRun) {
      // Boat's history showed the read-only inspection never ran: one re-run, inside the run's own recovery bound.
      await expect(recovery).resolves.toEqual({ recovered: false, reason: "prepared" });
    } else {
      // Still unconfirmed (or ran/unknown, never re-run): the run fails and the
      // saved conversation is kept for the product retry; it is never replaced.
      await expect(recovery).rejects.toThrow(
        `native_session_recovery_failed: JsonRpcCallError: Boat command result_unconfirmed, evidence=${evidence} (possibly ran).`);
    }
    expect(inspections).toBe(evidence === "not_recorded" ? 2 : 1);
    expect(warn.mock.calls.filter(([, message]) => message === "remote harness state inspection unconfirmed")[0]).toEqual([
      { err: expect.any(JsonRpcCallError), runId: current.binding.runId, rereading: evidence === "not_recorded" },
      "remote harness state inspection unconfirmed",
    ]);
    expect(syncIn).not.toHaveBeenCalled();
    expect(await readFile(providerPath, "utf8")).toBe(before);
    expect(JSON.parse(await readFile(join(remoteSession, "runner/runner-state.json"), "utf8"))).toEqual(runnerState);
  });

  it.each([
    ["JsonRpcCallError: Boat command result_unconfirmed, evidence=not_recorded (possibly ran).", true],
    ["JsonRpcCallError: Boat command result_unconfirmed, evidence=unknown (possibly ran). Boat box archived.", true],
    ["Error: Boat command result_unconfirmed, evidence=ran (possibly ran).", true],
    ["Error: provider resumed a different session: Boat command result_unconfirmed, evidence=ran (possibly ran).", false],
    ["provider resumed a different session", false],
  ] as const)("keeps the saved conversation when any Boat command of the recovery is unconfirmed (%s)", async (reason, kept) => {
    const remoteCwd = join(isolatedStateDirectory, `remote-unconfirmed-recovery-${randomUUID()}`);
    const current: NativeExecutionInputV1 = { ...execution,
      binding: { ...execution.binding, companyId: randomUUID(), agentId: randomUUID(), issueId: randomUUID(), runId: randomUUID() },
      session: { ...execution.session, normalizedSessionId: randomUUID(), lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
    };
    const controllerArtifact = join(isolatedStateDirectory, `unconfirmed-recovery-runnerd-${randomUUID()}`);
    await writeFile(controllerArtifact, "fixture bootstrap artifact");
    // The Runner's stage or launch command failed inside the driver's recovery.
    state.createBackend.mockReturnValueOnce({ kind: "test", recoverSession: vi.fn(async () => ({ recovered: false, reason })) } as never);
    const backend = await createRunnerdBackend({ db: leaseDb(current), execution: current, runnerInstanceId: "unconfirmed-recovery-runner",
      runnerIngressAuthorized: true, runnerRemoteBinaryPath: controllerArtifact, runnerRemoteCodexPath: controllerArtifact,
      runnerExecutionTarget: { kind: "remote", transport: "sandbox", remoteCwd, environmentId: "environment",
        leaseId: "lease-unconfirmed-recovery", providerKey: "boat", reusableLeaseConfigured: true,
        effectiveCapabilities: { runnerWebSocketIngress: true },
        sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId: "retained-sandbox" },
        runner: { execute: vi.fn(async () => ({ exitCode: 0, timedOut: false, stdout: "", stderr: "" })), syncIn: vi.fn(), syncOut: vi.fn() },
        getRunnerIngressEndpoint: async () => ({ kind: "authenticated_websocket", websocketUrl: "wss://sandbox.invalid/runner",
          secretHeaders: [{ name: "Authorization", value: "fixture-ingress" }], generation: "1", refresh: vi.fn(), close: vi.fn(async () => undefined) }),
      } as never,
    });
    const recovery = backend.recoverSession!({ providerRecoveryPolicy: "allow_replacement_after_resume_failure" } as never,
      { signal: new AbortController().signal });
    if (kept) await expect(recovery).rejects.toThrow(`native_session_recovery_failed: ${reason}`);
    else await expect(recovery).resolves.toMatchObject({ recovered: false, reason });
  });

  // Keep reason: real-driver guard for stamp merges and the concurrent-successor fence; no copied stamp SQL.
  it.each([false, true])("real Postgres backup stamp preserves metadata and fences a successor (race=%s)", async race => {
    const pg = await startRecoveryPostgres("native-stamp-guard-");
    const { createDb, companies, agents, executionWorkspaces } = await import("@paperclipai/db");
    const realDb = createDb(pg.connectionString);
    const cleanup = await import("../environment-cleanup-notifications.js");
    const tips = await import("./native-backup-tip-lease.js");
    const writeCleanup = cleanup.writeEnvironmentCleanup, selectTip = tips.nativeBackupTipLease;
    const logs: string[] = [];
    try {
      const [company] = await realDb.insert(companies).values({ name: "Native stamp guard" }).returning();
      const [agent] = await realDb.insert(agents).values({ companyId: company.id, name: "Stamp owner" }).returning();
      const normalizedSessionId = randomUUID();
      const [run] = await realDb.insert(heartbeatRuns).values({ companyId: company.id, agentId: agent.id,
        status: "succeeded", nativeSessionId: normalizedSessionId }).returning();
      const [workspace] = await realDb.insert(executionWorkspaces).values({ companyId: company.id,
        mode: "shared", strategyType: "project", name: "Stamp workspace" }).returning();
      const providerLeaseId = randomUUID(), successor = { runId: randomUUID() };
      const lease = { companyId: company.id, heartbeatRunId: run.id, executionWorkspaceId: workspace.id, providerLeaseId };
      const [launch] = await realDb.insert(environmentLeases).values({ ...lease,
        metadata: { retainedLaunch: { yes: true }, reusableLeaseSuccessor: successor } }).returning();
      const [tip] = await realDb.insert(environmentLeases).values({ ...lease, metadata: { retainedTip: { yes: true } } }).returning();
      const current: NativeExecutionInputV1 = { ...execution, binding: { ...execution.binding,
        companyId: company.id, agentId: agent.id, runId: run.id, issueId: randomUUID(), executionWorkspaceId: workspace.id },
        session: { ...execution.session, normalizedSessionId, lifecyclePolicy: { mode: "warm", idleTimeoutMs: 60_000 } } };
      // Only unrelated controller bookkeeping is simulated: all lease reads, writes, and cleanup transactions use Postgres.
      const db = leaseDb(current), select = db.select.bind(db);
      db.select = ((fields?: Parameters<Db["select"]>[0]) => ({ from: (table: unknown) =>
        (table === environmentLeases || table === heartbeatRunEvents ? (fields ? realDb.select(fields) : realDb.select())
          : (fields ? select(fields) : select())).from(table as never) })) as unknown as Db["select"];
      vi.spyOn(cleanup, "writeEnvironmentCleanup").mockImplementation((_db, write, scope) => writeCleanup(realDb, write, scope));
      vi.spyOn(harnessStorage, "durableNativeHarnessStorage").mockReturnValue(null);
      vi.spyOn(runnerCheckpoint, "nativeRunnerCheckpointRegistration").mockReturnValue(async () => undefined);
      vi.spyOn(tips, "nativeBackupTipLease").mockImplementation(async (database, input) => {
        const selected = await selectTip(database, input);
        if (race && selected) await realDb.update(environmentLeases)
          .set({ metadata: { ...selected.metadata, reusableLeaseSuccessor: successor } }).where(eq(environmentLeases.id, selected.id));
        return selected;
      });
      const remoteCwd = join(isolatedStateDirectory, "stamp-remote"), runnerInstanceId = "stamp-guard-runner";
      const remoteExecute = vi.fn(async (command: { command: string; args?: string[] }) => {
        if (command.args?.[0] === "--build-metadata") return { exitCode: 0, timedOut: false, stderr: "", stdout: JSON.stringify({
          schema: "paperclip-runner/runnerd-build-metadata/v1", binaryName: "paperclip-runnerd", packageName: "@paperclipai/paperclip-runner",
          binaryContractVersion: 2, durableSessionCapabilities: ["unlimited_runtime", "connection_lease_renewal"], prpTransportModes: ["listen_ws"] }) };
        if (command.args?.[0] === "--version") return { exitCode: 0, timedOut: false, stderr: "", stdout: "codex-cli 0.170.0" };
        if (command.command === "sh" && /base64|tar |\.paperclip-checkpoint-/.test(command.args?.[1] ?? "")) {
          try { return { exitCode: 0, timedOut: false, stderr: "", stdout: execFileSync("sh", command.args!, { encoding: "utf8" }) }; }
          catch { return { exitCode: 1, timedOut: false, stderr: "", stdout: "" }; }
        }
        return { exitCode: 0, timedOut: false, stderr: "", stdout: "" };
      });
      const artifact = join(isolatedStateDirectory, "stamp-runnerd"); await writeFile(artifact, "fixture bootstrap artifact");
      await createRunnerdBackend({ db, execution: current, runnerInstanceId, runnerIngressAuthorized: true,
        runnerRemoteBinaryPath: artifact, runnerRemoteCodexPath: artifact, onLog: async (_stream, message) => { logs.push(message); },
        runnerExecutionTarget: { kind: "remote", transport: "sandbox", remoteCwd, environmentId: "environment", leaseId: launch.id,
          providerKey: "daytona", reusableLeaseConfigured: true, sandboxLeaseAcquisition: { outcome: "created", providerLeaseId },
          effectiveCapabilities: { runnerWebSocketIngress: true }, runner: { execute: remoteExecute, syncIn: vi.fn(),
            syncOut: async (operations: Parameters<typeof copySyncedFiles>[0]) => {
              for (const operation of operations) for (const file of operation.files) await cp(file.sourcePath, file.targetPath, { recursive: true });
            } },
          getRunnerIngressEndpoint: async () => ({ kind: "authenticated_websocket", websocketUrl: "wss://sandbox.invalid/runner",
            secretHeaders: [], generation: "1", refresh: vi.fn(), close: vi.fn(async () => undefined) }) } as never });
      state.createBackend.mock.calls.at(-1)![1].codexTransportFactory!();
      const options = state.createTransport.mock.calls.at(-1)![0] as RunnerTransportOptions & {
        controlPlaneRegistration: NonNullable<import("../../vendor/paperclip-runner/index.js").RunnerExecutionDriver["controlPlaneRegistration"]> };
      const remoteSession = join(remoteCwd, ".paperclip-runtime/paperclip-runner/sessions", createHash("sha256").update(normalizedSessionId).digest("hex"));
      for (const directory of resolveNativeHarnessPersistenceProfile(current).directories)
        await mkdir(join(remoteSession, directory.location === "runner" ? "runner" : "filesystem", directory.location === "runner" ? "" : directory.name), { recursive: true });
      await writeFile(join(remoteSession, "runner/runner-state.json"), JSON.stringify(durableRunnerState({ runId: run.id,
        normalizedSessionId, runnerInstanceId, environmentLeaseId: launch.id, turnId: "turn", itemId: "item" }, "suspended")));
      await writeFile(join(remoteSession, "runner/codex-provider-state.json"), JSON.stringify({ schema: "paperclip.runner.codex-provider-state.v1",
        lifecycle: "prepared", threadId: "stamp-thread", providerSessionId: null, activeProviderTurnId: null,
        config: { provider: "codex", driver: "codex_app_server" } }));
      const controller = new DurablePrpControlPlane({ stateDirectory: join(options.stateDirectory!, "control-plane"),
        identity: options.prpIdentity! as ConstructorParameters<typeof DurablePrpControlPlane>[0]["identity"],
        expectedRunnerVersion: "stamp-fixture", expectedRunnerDigest: `sha256:${"a".repeat(64)}` });
      const registration = await options.controlPlaneRegistration(controller);
      try { await registration.checkpoint!("settled"); }
      finally { await registration.release(); await controller.stop(); }
      const [savedLaunch] = await realDb.select().from(environmentLeases).where(eq(environmentLeases.id, launch.id));
      const [savedTip] = await realDb.select().from(environmentLeases).where(eq(environmentLeases.id, tip.id));
      expect(savedLaunch.metadata).toMatchObject({ retainedLaunch: { yes: true }, reusableLeaseSuccessor: successor,
        nativeHarnessBackup: { schema: "paperclip.native-harness-backup-stamp.v2", normalizedSessionId } });
      expect(savedTip.metadata).toMatchObject({ retainedTip: { yes: true } });
      if (race) {
        expect(savedTip.metadata).toHaveProperty("reusableLeaseSuccessor", successor);
        expect(savedTip.metadata).not.toHaveProperty("nativeHarnessBackup");
        expect(logs.join("")).toContain("not stamped");
      } else {
        expect(savedTip.metadata).toHaveProperty("nativeHarnessBackup", savedLaunch.metadata!.nativeHarnessBackup);
        expect(logs.join("")).toContain("backup stamp copied");
      }
      // Successful row assertions above and no caught tip error prove the production raw '?' predicate executed.
      expect(logs.join("")).not.toContain("backup stamp was not copied");
    } finally {
      vi.restoreAllMocks(); await realDb.$client.end({ timeout: 2 }); await pg.cleanup();
    }
  }, 120_000);

  it.each([true, false])("restores a migrated warm backup into a created lease only for its exact session (matching: %s)", async matching => {
    const remoteCwd = join(isolatedStateDirectory, "remote");
    const current: NativeExecutionInputV1 = { ...execution,
      binding: { ...execution.binding, companyId: randomUUID(), agentId: randomUUID(), issueId: randomUUID(),
        runId: randomUUID(), executionWorkspaceId: randomUUID() },
      workspace: { ...execution.workspace, cwd: "/paperclip/legacy/task-workspace" },
      session: { ...execution.session, normalizedSessionId: randomUUID(), lifecyclePolicy: { mode: "warm", idleTimeoutMs: 300_000 } },
    };
    const operationId = randomUUID(), runnerInstanceId = "migrated-warm-runner";
    const receipt = { operationId,
      workspaceMetadata: { nativeWorkspaceMigration: { schema: "paperclip.native-workspace-migration.v1", operationId } },
      metadata: { schema: "paperclip.remote-workspace-migration.v1", snapshotId: randomUUID(), nativeSessionContinuity: {
        schema: "paperclip.native-workspace-migration.v1", remoteCwd, sessions: [{ sourceRunId: randomUUID(),
          agentId: current.binding.agentId, issueId: current.binding.issueId,
          sessionId: matching ? current.session.normalizedSessionId : randomUUID(), logicalCwd: current.workspace.cwd,
        }],
      } },
    };
    const updates: Array<{ table: unknown; values: Record<string, unknown> }> = [];
    const db = leaseDb(current, {}, {}, updates), ordinarySelect = db.select.bind(db);
    db.select = ((fields?: Record<string, unknown>) => ({ from: (table: unknown) => {
      if (table !== executionWorkspaces && table !== environmentLeases) return ordinarySelect(fields as never).from(table as never);
      const rows = table === executionWorkspaces ? [receipt] : [{ metadata: {}, providerLeaseId: "sandbox-created",
        companyId: current.binding.companyId, heartbeatRunId: current.binding.runId }];
      const query = { then: Promise.resolve(rows).then.bind(Promise.resolve(rows)),
        leftJoin: () => query, where: () => query, limit: () => query };
      return query;
    } })) as unknown as Db["select"];
    const remoteExecute = vi.fn(async (command: { command: string; args?: string[] }) => {
      if (command.args?.[0] === "--build-metadata") return { exitCode: 0, timedOut: false, stderr: "", stdout: JSON.stringify({
        schema: "paperclip-runner/runnerd-build-metadata/v1", binaryName: "paperclip-runnerd",
        packageName: "@paperclipai/paperclip-runner", binaryContractVersion: 2,
        durableSessionCapabilities: ["unlimited_runtime", "connection_lease_renewal"], prpTransportModes: ["listen_ws"],
      }) };
      if (command.args?.[0] === "--version") return { exitCode: 0, timedOut: false, stdout: "codex-cli 0.177.4", stderr: "" };
      if (command.args?.[1]?.includes("base64")) {
        try { return { exitCode: 0, timedOut: false, stdout: execFileSync("sh", command.args, { encoding: "utf8" }), stderr: "" }; }
        catch { return { exitCode: 1, timedOut: false, stdout: "", stderr: "" }; }
      }
      return { exitCode: 0, timedOut: false, stdout: "", stderr: "" };
    });
    // The sandbox boundary copies actual backup bytes; migration admission and
    // the executor's manifest, restored identity, and lease stamp checks stay real.
    const syncIn = vi.fn(async (operations: Array<{ files: Array<{ sourcePath: string; targetPath: string }> }>) => {
      for (const operation of operations) for (const file of operation.files) {
        expect(file.targetPath.startsWith(`${remoteCwd}/`)).toBe(true);
        await mkdir(dirname(file.targetPath), { recursive: true });
        await cp(file.sourcePath, file.targetPath, { recursive: true });
      }
    });
    await createRunnerdBackend({ db, execution: current, runnerInstanceId, runnerIngressAuthorized: true,
      runnerExecutionTarget: { kind: "remote", transport: "sandbox", remoteCwd, environmentId: "environment",
        leaseId: "lease-created", providerKey: "daytona", reusableLeaseConfigured: true,
        effectiveCapabilities: { runnerWebSocketIngress: true },
        sandboxLeaseAcquisition: { outcome: "created", providerLeaseId: "sandbox-created" },
        runner: { execute: remoteExecute, syncIn, syncOut: copySyncedFiles },
      } as never,
    });
    state.createBackend.mock.calls.at(-1)![1].codexTransportFactory!();
    const options = state.createTransport.mock.calls.at(-1)![0] as RunnerTransportOptions & { prepareExternalRunnerState: () => Promise<void> };
    const backupRoot = join(options.stateDirectory!, "failover-backups/current");
    for (const directory of resolveNativeHarnessPersistenceProfile(current).directories)
      await mkdir(join(backupRoot, directory.name), { recursive: true });
    const runnerState = durableRunnerState({ runId: current.binding.runId, normalizedSessionId: current.session.normalizedSessionId,
      runnerInstanceId, environmentLeaseId: "lease-created" }, "suspended");
    await writeFile(join(backupRoot, "runner/runner-state.json"), JSON.stringify(runnerState));
    await writeFile(join(backupRoot, "runner/codex-provider-state.json"), JSON.stringify({
      schema: "paperclip.runner.codex-provider-state.v1", lifecycle: "prepared", threadId: "retained-provider-thread",
      providerSessionId: null, activeProviderTurnId: null, config: { provider: "codex", driver: "codex_app_server" },
    }));
    await writeFile(join(backupRoot, "codex-home/sentinel.txt"), "retained provider home");
    await writeFile(join(backupRoot, "manifest.json"), JSON.stringify(buildNativeHarnessBackupManifest({
      backupRoot, execution: current, runnerInstanceId, sourceProviderLeaseId: "prior-sandbox",
      providerSessionIdentity: { providerSessionId: "retained-provider-thread", providerBackendSessionId: null, providerSessionIdentity: null },
    })));
    if (matching) {
      await expect(options.prepareExternalRunnerState()).resolves.toBeUndefined();
      const remoteSession = join(remoteCwd, ".paperclip-runtime/paperclip-runner/sessions",
        createHash("sha256").update(current.session.normalizedSessionId!).digest("hex"));
      expect(JSON.parse(await readFile(join(remoteSession, "runner/runner-state.json"), "utf8"))).toEqual(runnerState);
      expect(await readFile(join(remoteSession, "filesystem/codex-home/sentinel.txt"), "utf8")).toBe("retained provider home");
      const leaseWrites = updates.filter(update => update.table === environmentLeases);
      expect(leaseWrites).toHaveLength(1);
      // The stamp merges into the row's current metadata and writes nothing else.
      expect(stampMerge(leaseWrites[0]!.values.metadata)).toEqual({ merges: true, set: { nativeHarnessBackup: expect.objectContaining({
        normalizedSessionId: current.session.normalizedSessionId, runnerInstanceId,
        sourceProviderLeaseId: "prior-sandbox", authorizedProviderLeaseId: "sandbox-created",
      }) } });
    } else {
      await expect(options.prepareExternalRunnerState()).rejects.toThrow("backup_without_reusable_lease");
      expect(syncIn).not.toHaveBeenCalled();
      expect(updates.filter(update => update.table === environmentLeases)).toEqual([]);
    }
  });

  it.each([
    ["the source sandbox was destroyed by Paperclip", "destroyed", "matching", false, true],
    ["the source sandbox was only stopped", "stopped", "matching", false, false],
    ["the source stamp names another backup", "destroyed", "foreign", false, false],
    ["provider work followed the backup", "destroyed", "matching", true, false],
    // Regression, old-saved/new-resumed: an older release stopped the warm sandbox
    // under a workspace-restore hold and changed its lease to retain_on_failure,
    // which reuse never selects. The next run got a created lease and its
    // automatic retry failed backup_without_reusable_lease overnight.
    ["a settled restore hold retained the stopped source", "stopped", "matching", false, true, "settled_hold"],
    ["a settled restore hold names another backup", "stopped", "foreign", false, false, "settled_hold"],
    ["a restore hold has no stop-and-retain receipt", "stopped", "matching", false, false, "unconfirmed_hold"],
    // Regression: the previous run succeeded and left its warm
    // sandbox `retained` for reuse, but its workspace export was still saving when
    // the monitor wake acquired a lease, so reuse skipped it and created a new one.
    // The export finished before the harness prepared; the idle source held exactly
    // the backup, yet the run failed backup_without_reusable_lease and blocked.
    ["an idle warm source finished its run and its export", "none", "matching", false, true, "idle_warm"],
    ["an idle warm source still has a workspace export pending", "none", "matching", false, false, "idle_warm_export_pending"],
    ["the warm source's run is still running", "none", "matching", false, false, "idle_warm_run_active"],
    ["an idle warm source had provider work after the backup", "none", "matching", true, false, "idle_warm"],
    ["an idle warm source stamp names another backup", "none", "foreign", false, false, "idle_warm"],
    ["another run claimed the idle warm source first", "none", "matching", false, false, "idle_warm_claim_lost"],
    // Regression: warm-window expiry moved the reusable lease to pending_cleanup
    // with sandboxStopAndRetain (e.g. sitting in retry backoff), so the next run
    // got a created lease and failed backup_without_reusable_lease.
    ["a warm-window-expired source is in pending_cleanup with sandboxStopAndRetain", "none", "matching", false, true, "warm_window_expired"],
    // Old-saved/new-resumed: the next run resumes the created lease that the failed
    // run left without any harness state. It takes the backup under the same proof.
    ["a resumed lease never held the session and the warm source is idle", "none", "matching", false, true, "resumed_idle_warm"],
    ["a resumed lease lost the state the backup came from", "none", "matching", false, false, "resumed_own_source"],
  ] as const)("restores a warm backup into a created lease only when %s", async (_label, terminationState, stampKind, laterProviderWork, restores, hold?: "settled_hold" | "unconfirmed_hold" | "idle_warm" | "idle_warm_export_pending" | "idle_warm_run_active" | "idle_warm_claim_lost" | "warm_window_expired" | "resumed_idle_warm" | "resumed_own_source") => {
    const restoreHold = hold === "settled_hold" || hold === "unconfirmed_hold";
    const warmWindowExpired = hold === "warm_window_expired";
    const idleWarm = !!hold && !restoreHold;
    const resumed = hold === "resumed_idle_warm" || hold === "resumed_own_source";
    const targetProviderLeaseId = hold === "resumed_own_source" ? "prior-sandbox" : "sandbox-created";
    // Regression: a legacy follow-up retired the warm sandbox as an obsolete lease, so the
    // next reply got a created lease. The backup was the newest checkpoint, yet
    // every reply failed backup_without_reusable_lease and asked for another reply.
    const remoteCwd = join(isolatedStateDirectory, "remote");
    const current: NativeExecutionInputV1 = { ...execution,
      binding: { ...execution.binding, companyId: randomUUID(), agentId: randomUUID(), issueId: randomUUID(),
        runId: randomUUID(), executionWorkspaceId: randomUUID() },
      session: { ...execution.session, normalizedSessionId: randomUUID(), lifecyclePolicy: { mode: "warm", idleTimeoutMs: 300_000 } },
    };
    const runnerInstanceId = "retired-warm-runner", completedAt = "2026-11-05T05:02:50.000Z";
    const backupDirectory = { root: "" };
    const confirmedAt = new Date().toISOString();
    const sourceLease = (manifestSha256: string) => ({
      id: "source-lease", companyId: current.binding.companyId, heartbeatRunId: "source-run", provider: "daytona",
      providerLeaseId: "prior-sandbox", status: warmWindowExpired ? "pending_cleanup" : idleWarm ? "retained" : restoreHold ? "released" : "expired", cleanupStatus: warmWindowExpired ? "failed" : "success",
      leasePolicy: restoreHold ? "retain_on_failure" : "reuse_by_environment",
      acquiredAt: new Date(Date.now() - 60_000), releasedAt: idleWarm && !warmWindowExpired ? null : new Date(Date.now() + 1_000), expiresAt: null,
      metadata: {
        nativeHarnessBackup: { schema: "paperclip.native-harness-backup-stamp.v2", normalizedSessionId: current.session.normalizedSessionId,
          runnerInstanceId, sessionScopeSha256: "a".repeat(64), sourceProviderLeaseId: "prior-sandbox",
          authorizedProviderLeaseId: "prior-sandbox", manifestSha256, completedAt },
        // The idle warm source has no termination receipt: its sandbox is still running.
        ...(terminationState === "none" ? { pluginId: "daytona-plugin", sandboxState: "started",
          reusableSandboxLease: { version: 1, executionWorkspaceId: current.binding.executionWorkspaceId } } : {
          remoteExecutionTermination: { schema: "paperclip.remote-termination.v1", companyId: current.binding.companyId,
            runId: "source-run", leaseId: "source-lease", provider: "daytona", providerLeaseId: "prior-sandbox",
            state: terminationState, confirmedAt } }),
        ...(warmWindowExpired ? {
          sandboxStopAndRetain: {
            schema: "paperclip.sandbox-stop-and-retain.v1", requestId: "warm-stop-req",
            companyId: current.binding.companyId, runId: "source-run", leaseId: "source-lease",
            provider: "daytona", providerLeaseId: "prior-sandbox", pluginId: "daytona-plugin",
            warmWindowExpired: true,
          },
          pendingCleanupInFlight: false,
        } : {}),
        // The exact row the hold left: marker, stop-and-retain receipt, no reuse.
        ...(restoreHold ? { pluginId: "daytona-plugin",
          workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1", runId: "source-run" } } : {}),
        ...(hold === "settled_hold" ? { sandboxStopAndRetainReceipt: { schema: "paperclip.sandbox-stop-and-retain-receipt.v1",
          requestId: "stop-request", companyId: current.binding.companyId, runId: "source-run", leaseId: "source-lease",
          provider: "daytona", providerLeaseId: "prior-sandbox", pluginId: "daytona-plugin", method: "environmentStopLease",
          confirmedAt } } : {}),
      },
    });
    const updates: Array<{ table: unknown; values: Record<string, unknown> }> = [];
    const db = leaseDb(current, {}, {}, updates), ordinarySelect = db.select.bind(db);
    db.select = ((fields?: Record<string, unknown>) => ({ from: (table: unknown) => {
      const sourceRunQuery = Boolean(table === heartbeatRuns && fields && "sourceRunStatus" in fields);
      if (table !== executionWorkspaces && table !== environmentLeases && table !== heartbeatRunEvents && !sourceRunQuery)
        return ordinarySelect(fields as never).from(table as never);
      const manifest = backupDirectory.root ? readFileSync(join(backupDirectory.root, "manifest.json")) : "";
      const sha = `sha256:${createHash("sha256").update(stampKind === "matching" ? manifest : "other").digest("hex")}`;
      // No unsaved remote writer is bound to the held allocation, unless the
      // previous run's workspace export is still observed on the warm sandbox.
      const rows = sourceRunQuery ? [{ sourceRunStatus: hold === "idle_warm_run_active" ? "running" : "succeeded" }]
        : fields?.run ? (hold === "idle_warm_export_pending" ? [{ lease: sourceLease(sha),
          run: { id: "source-run", runtimeMode: "native", observedRemoteWorkspace: true, reference: null }, workspace: null }] : [])
        : table === executionWorkspaces ? []
        : table === heartbeatRunEvents ? (laterProviderWork ? [{ runId: "later-run" }] : [])
          : [{ metadata: {}, providerLeaseId: targetProviderLeaseId, companyId: current.binding.companyId,
            heartbeatRunId: current.binding.runId }, sourceLease(sha)];
      const query = { then: Promise.resolve(rows).then.bind(Promise.resolve(rows)),
        leftJoin: () => query, innerJoin: () => query, where: () => query, limit: () => query };
      return query;
    } })) as unknown as Db["select"];
    if (hold === "idle_warm_claim_lost") {
      // A run resumed the warm source between the proof and the claim; the
      // compare-and-swap matches no row and the backup stays unrestored.
      db.update = ((table: unknown) => ({ set: () => ({ where: () => ({ returning: async () => {
        expect(table).toBe(environmentLeases);
        return [];
      } }) }) })) as unknown as Db["update"];
    }
    const remoteExecute = vi.fn(async (command: { command: string; args?: string[] }) => {
      if (command.args?.[0] === "--build-metadata") return { exitCode: 0, timedOut: false, stderr: "", stdout: JSON.stringify({
        schema: "paperclip-runner/runnerd-build-metadata/v1", binaryName: "paperclip-runnerd",
        packageName: "@paperclipai/paperclip-runner", binaryContractVersion: 2,
        durableSessionCapabilities: ["unlimited_runtime", "connection_lease_renewal"], prpTransportModes: ["listen_ws"],
      }) };
      if (command.args?.[0] === "--version") return { exitCode: 0, timedOut: false, stdout: "codex-cli 0.177.4", stderr: "" };
      if (command.args?.[1]?.includes("base64")) {
        try { return { exitCode: 0, timedOut: false, stdout: execFileSync("sh", command.args, { encoding: "utf8" }), stderr: "" }; }
        catch { return { exitCode: 1, timedOut: false, stdout: "", stderr: "" }; }
      }
      return { exitCode: 0, timedOut: false, stdout: "", stderr: "" };
    });
    const syncIn = vi.fn(async (operations: Array<{ files: Array<{ sourcePath: string; targetPath: string }> }>) => {
      for (const operation of operations) for (const file of operation.files) {
        await mkdir(dirname(file.targetPath), { recursive: true });
        await cp(file.sourcePath, file.targetPath, { recursive: true });
      }
    });
    await createRunnerdBackend({ db, execution: current, runnerInstanceId, runnerIngressAuthorized: true,
      runnerExecutionTarget: { kind: "remote", transport: "sandbox", remoteCwd, environmentId: "environment",
        leaseId: "lease-created", providerKey: "daytona", reusableLeaseConfigured: true,
        effectiveCapabilities: { runnerWebSocketIngress: true },
        sandboxLeaseAcquisition: { outcome: resumed ? "resumed" : "created", providerLeaseId: targetProviderLeaseId },
        runner: { execute: remoteExecute, syncIn, syncOut: copySyncedFiles },
      } as never,
    });
    state.createBackend.mock.calls.at(-1)![1].codexTransportFactory!();
    const options = state.createTransport.mock.calls.at(-1)![0] as RunnerTransportOptions & { prepareExternalRunnerState: () => Promise<void> };
    const backupRoot = join(options.stateDirectory!, "failover-backups/current");
    backupDirectory.root = backupRoot;
    for (const directory of resolveNativeHarnessPersistenceProfile(current).directories)
      await mkdir(join(backupRoot, directory.name), { recursive: true });
    const runnerState = durableRunnerState({ runId: current.binding.runId, normalizedSessionId: current.session.normalizedSessionId,
      runnerInstanceId, environmentLeaseId: "lease-created" }, "suspended");
    await writeFile(join(backupRoot, "runner/runner-state.json"), JSON.stringify(runnerState));
    await writeFile(join(backupRoot, "runner/codex-provider-state.json"), JSON.stringify({
      schema: "paperclip.runner.codex-provider-state.v1", lifecycle: "prepared", threadId: "retained-provider-thread",
      providerSessionId: null, activeProviderTurnId: null, config: { provider: "codex", driver: "codex_app_server" },
    }));
    await writeFile(join(backupRoot, "codex-home/sentinel.txt"), "retained provider home");
    await writeFile(join(backupRoot, "manifest.json"), JSON.stringify(buildNativeHarnessBackupManifest({
      backupRoot, execution: current, runnerInstanceId, sourceProviderLeaseId: "prior-sandbox",
      providerSessionIdentity: { providerSessionId: "retained-provider-thread", providerBackendSessionId: null, providerSessionIdentity: null },
    })));
    if (restores) {
      await expect(options.prepareExternalRunnerState()).resolves.toBeUndefined();
      const remoteSession = join(remoteCwd, ".paperclip-runtime/paperclip-runner/sessions",
        createHash("sha256").update(current.session.normalizedSessionId!).digest("hex"));
      expect(JSON.parse(await readFile(join(remoteSession, "runner/runner-state.json"), "utf8"))).toEqual(runnerState);
      expect(await readFile(join(remoteSession, "filesystem/codex-home/sentinel.txt"), "utf8")).toBe("retained provider home");
      const leaseWrites = updates.filter(update => update.table === environmentLeases);
      expect(leaseWrites).toHaveLength(idleWarm ? 2 : 1);
      // The idle source is claimed first: its reuse scope moves into a superseded
      // receipt, so it is never resumed with the older state again.
      if (idleWarm) expect(leaseWrites[0]!.values.metadata).toEqual(expect.not.objectContaining({ reusableSandboxLease: expect.anything() }));
      // The stamp merges into the row's current metadata and writes nothing else.
      expect(stampMerge(leaseWrites.at(-1)!.values.metadata)).toEqual({ merges: true, set: { nativeHarnessBackup: expect.objectContaining({
        normalizedSessionId: current.session.normalizedSessionId, sourceProviderLeaseId: "prior-sandbox",
        authorizedProviderLeaseId: "sandbox-created" }) } });
      if (idleWarm) expect(updates.filter(update => update.table === environmentLeases)[0]!.values.metadata).toEqual(
        expect.objectContaining({ reusableSandboxLeaseSuperseded: expect.objectContaining({
          supersededByRunId: current.binding.runId, supersededByProviderLeaseId: "sandbox-created",
          reusableSandboxLease: { version: 1, executionWorkspaceId: current.binding.executionWorkspaceId } }) }));
    } else {
      await expect(options.prepareExternalRunnerState()).rejects.toThrow(resumed ? "resumed_unavailable" : "backup_without_reusable_lease");
      expect(syncIn).not.toHaveBeenCalled();
      expect(updates.filter(update => update.table === environmentLeases)).toEqual([]);
    }
  });

  it.each([
    ...["resumed", "replacement"].flatMap((outcome) =>
    ["fresh", "external_checkpoint", "external_pending_turn", "external_wrong_identity", "external_unregistered", "existing_state", "symlink_parent", "wrong_identity", "wrong_runner", "wrong_lease", "missing_control_plane", "connected", "committed_event", "committed_command", "pending_turn", "remote_probe_failed", "backup_present"]
      .map((scenario) => ({ outcome, scenario, homeMode: "isolated" }))),
    ...["resumed", "replacement"].map(outcome => ({ outcome, scenario: "fresh", homeMode: "preconfigured" })),
    { outcome: "resumed", scenario: "suspended_ambiguous_turn_start", homeMode: "isolated" },
    ...["interrupted_bootstrap", "interrupted_bootstrap_other_run", "interrupted_bootstrap_unproven", "interrupted_bootstrap_symlink_parent",
      "interrupted_bootstrap_unopened", "interrupted_bootstrap_unopened_unproven", "interrupted_bootstrap_unopened_other_run",
      "interrupted_bootstrap_unopened_active_turn", "interrupted_bootstrap_unprepared", "interrupted_bootstrap_unprepared_unproven",
      "interrupted_bootstrap_unprepared_other_run", "interrupted_bootstrap_unprepared_suspended", "interrupted_bootstrap_unprepared_backup",
      "interrupted_bootstrap_unprepared_unrecorded", "interrupted_bootstrap_unprepared_connected", "interrupted_bootstrap_connected_checkpoint_proven"]
      .map(scenario => ({ outcome: "resumed", scenario, homeMode: "isolated" })),
    ...["interrupted_bootstrap_unlaunched", "interrupted_bootstrap_unlaunched_marker", "interrupted_bootstrap_unlaunched_backup",
      "interrupted_bootstrap_unlaunched_archived", "interrupted_bootstrap_unlaunched_nested_state"]
      .map(scenario => ({ outcome: "resumed", scenario, homeMode: "isolated" })),
    { outcome: "created", scenario: "interrupted_bootstrap", homeMode: "isolated" },
    { outcome: "created", scenario: "interrupted_bootstrap_unprepared", homeMode: "isolated" },
    { outcome: "created", scenario: "interrupted_bootstrap_unprepared_unrecorded", homeMode: "isolated" },
    { outcome: "created", scenario: "interrupted_bootstrap_unlaunched", homeMode: "isolated" },
    { outcome: "created", scenario: "interrupted_bootstrap_symlink_parent", homeMode: "isolated" },
    { outcome: "created", scenario: "interrupted_bootstrap_unopened", homeMode: "isolated" },
    { outcome: "created", scenario: "interrupted_bootstrap_unopened_active_turn", homeMode: "isolated" },
    { outcome: "created", scenario: "interrupted_bootstrap_unopened_unproven", homeMode: "isolated" },
    { outcome: "created", scenario: "interrupted_bootstrap_unopened_stop_unproven", homeMode: "isolated" },
  ])(
    "bootstraps only an untouched provider session in a $outcome workspace lease: $scenario ($homeMode)", async ({ outcome, scenario, homeMode }) => {
    const remoteCwd = join(isolatedStateDirectory, "remote");
    const runtimeRoot = join(remoteCwd, ".paperclip-runtime", "paperclip-runner");
    await mkdir(runtimeRoot, { recursive: true });
    const sessionRoot = join(runtimeRoot, "sessions", createHash("sha256").update(execution.session.normalizedSessionId!).digest("hex"));
    if (scenario === "existing_state") await mkdir(sessionRoot, { recursive: true });
    const symlinkTarget = scenario === "interrupted_bootstrap_symlink_parent" ? join(isolatedStateDirectory, "elsewhere") : isolatedStateDirectory;
    if (scenario === "symlink_parent" || scenario === "interrupted_bootstrap_symlink_parent") {
      await mkdir(symlinkTarget, { recursive: true });
      await symlink(symlinkTarget, join(runtimeRoot, "sessions"));
    }
    if (scenario.startsWith("interrupted_bootstrap")) await mkdir(sessionRoot, { recursive: true });
    if (scenario.startsWith("interrupted_bootstrap_unlaunched")) {
      // The detached controller staged launch files but never launched a Runner.
      await mkdir(join(sessionRoot, "codex-home"), { recursive: true });
      await writeFile(join(sessionRoot, "codex-home", "config.toml"), "fixture-staged-config");
      if (scenario.endsWith("_marker")) {
        await mkdir(join(sessionRoot, "runner"), { recursive: true });
        await writeFile(join(sessionRoot, "runner", "runner-process.identity"), "launchednonce\n4242\n");
      }
      if (scenario.endsWith("_archived")) {
        // An authority rotation archived the live Runner state of a real session.
        await mkdir(join(sessionRoot, "authority-epochs", "epoch-previous"), { recursive: true });
        await writeFile(join(sessionRoot, "authority-epochs", "epoch-previous", "runner-state.json"), "{}");
      }
      if (scenario.endsWith("_nested_state")) {
        await mkdir(join(sessionRoot, "filesystem", "elsewhere"), { recursive: true });
        await writeFile(join(sessionRoot, "filesystem", "elsewhere", "runner-state.json"), "{}");
      }
    }
    const syncIn = vi.fn(async (_operations: Array<{ files: Array<{ sourcePath: string }> }>) => undefined);
    const syncOut = vi.fn(async (operations: Array<{ files: Array<{ targetPath: string }> }>) => {
      const ambiguousStart = scenario === "suspended_ambiguous_turn_start";
      if (!scenario.startsWith("interrupted_bootstrap_unopened") && !ambiguousStart) throw new Error("fixture_provider_state_missing");
      // The ambiguous-start row gets the provider state the command stand-in below gives it, through the copy our reader uses.
      for (const operation of operations) for (const file of operation.files) await writeFile(file.targetPath, JSON.stringify({
        schema: "paperclip.runner.codex-provider-state.v1", lifecycle: ambiguousStart ? "session_open" : "prepared",
        threadId: ambiguousStart ? "retained-provider-thread" : null, providerSessionId: null,
        activeProviderTurnId: scenario.endsWith("_active_turn") ? "turn-in-progress" : null, ambiguousTurnStartPending: ambiguousStart,
        config: { provider: "codex", driver: "codex_app_server" } }));
    });
    const remoteExecute = vi.fn(async (command: { command: string; args?: string[] }) => {
      if (command.args?.[2] === "paperclip-runner-claim-unstarted-session") {
        let exitCode = 1;
        if (scenario !== "remote_probe_failed") {
          try { execFileSync("sh", command.args, { stdio: "pipe" }); exitCode = 0; } catch {}
        }
        return { exitCode, timedOut: false, stdout: "", stderr: "" };
      }
      if (command.args?.[0] === "--build-metadata") return {
        exitCode: 0, timedOut: false, stdout: JSON.stringify({
          schema: "paperclip-runner/runnerd-build-metadata/v1", binaryName: "paperclip-runnerd",
          packageName: "@paperclipai/paperclip-runner", binaryContractVersion: 2,
          durableSessionCapabilities: ["unlimited_runtime", "connection_lease_renewal"],
          prpTransportModes: ["listen_ws"],
        }), stderr: "",
      };
      if (command.args?.[0] === "--version") return {
        exitCode: 0, timedOut: false, stdout: "codex-cli 0.177.4", stderr: "",
      };
      if (command.args?.includes("paperclip-remote-home")) return {
        exitCode: 0, timedOut: false, stdout: "/home/executor\n", stderr: "",
      };
      if (command.args?.[2] === "paperclip-runner-launch") {
        throw new Error("fixture_stop_after_launch_staging");
      }
      if (command.args?.[2] === "paperclip-runner-bootstrap-restart") {
        try { execFileSync("sh", command.args, { stdio: "pipe" }); return { exitCode: 0, timedOut: false, stdout: "", stderr: "" }; }
        catch { return { exitCode: 1, timedOut: false, stdout: "", stderr: "" }; }
      }
      if (command.args?.[2] === "paperclip-runner-unlaunched-bootstrap") {
        try { execFileSync("sh", command.args, { stdio: "pipe" }); return { exitCode: 0, timedOut: false, stdout: "", stderr: "" }; }
        catch { return { exitCode: 1, timedOut: false, stdout: "", stderr: "" }; }
      }
      if (command.args?.[1]?.includes("base64") && scenario.startsWith("interrupted_bootstrap_unlaunched")) return {
        exitCode: 1, timedOut: false, stdout: "", stderr: "" };
      if (command.args?.[1]?.includes("base64") && scenario.startsWith("interrupted_bootstrap_unprepared")
        && command.args[1].includes("codex-provider-state.json")) return { exitCode: 1, timedOut: false, stdout: "", stderr: "" };
      if (command.args?.[2] === "paperclip-runner-recovery-identity" && ["interrupted_bootstrap_unprepared_unrecorded",
        "interrupted_bootstrap_connected_checkpoint_proven"].includes(scenario)) return {
        exitCode: 0, timedOut: false, stderr: "",
        stdout: "exitednonce\n4242\n2026-11-12T00:32:10.725Z\nrunner-new-in-retained-workspace\nlinux:abcd-1234:100\n" };
      if (command.args?.[2] === "paperclip-runner-recovery-check" && ["interrupted_bootstrap_unprepared_unrecorded",
        "interrupted_bootstrap_connected_checkpoint_proven"].includes(scenario)) return {
        exitCode: 45, timedOut: false, stdout: "", stderr: "" };
      if (command.args?.[1]?.includes("base64") && scenario.startsWith("interrupted_bootstrap_unopened")
        && command.args[1].includes("codex-provider-state.json") && !command.args[1].includes("runner-state.json")) return {
        exitCode: 0, timedOut: false, stderr: "", stdout: Buffer.from(JSON.stringify({
          schema: "paperclip.runner.codex-provider-state.v1", lifecycle: "prepared", threadId: null, providerSessionId: null,
          activeProviderTurnId: scenario.endsWith("_active_turn") ? "turn-in-progress" : null, ambiguousTurnStartPending: false,
          config: { provider: "codex", driver: "codex_app_server" } })).toString("base64"),
      };
      if (command.args?.[1]?.includes("base64") && scenario === "suspended_ambiguous_turn_start") {
        // A per-turn Runner suspended after its first turn.start timed out.
        const providerOnly = !command.args[1].includes("runner-state.json");
        return { exitCode: 0, timedOut: false, stderr: "", stdout: Buffer.from(JSON.stringify(providerOnly ? {
          schema: "paperclip.runner.codex-provider-state.v1", lifecycle: "session_open", threadId: "retained-provider-thread",
          providerSessionId: null, activeProviderTurnId: null, ambiguousTurnStartPending: true,
          config: { provider: "codex", driver: "codex_app_server" },
        } : {
          runnerInstanceId: "runner-new-in-retained-workspace", normalizedSessionId: execution.session.normalizedSessionId,
          runId: execution.binding.runId, lifecycle: "suspended", outbox: [], pendingTerminalDelivery: null,
        })).toString("base64") };
      }
      if (command.args?.[1]?.includes("base64") && scenario.startsWith("interrupted_bootstrap")) return {
        exitCode: 0, timedOut: false, stderr: "", stdout: Buffer.from(JSON.stringify({
          runnerInstanceId: "runner-new-in-retained-workspace", normalizedSessionId: execution.session.normalizedSessionId,
          runId: scenario.endsWith("_other_run") ? "previous-warm-run" : execution.binding.runId,
          lifecycle: scenario.startsWith("interrupted_bootstrap_unopened") || scenario.endsWith("_suspended") ? "suspended"
            : scenario.startsWith("interrupted_bootstrap_unprepared") ? "connecting" : "ready",
          outbox: [], pendingTerminalDelivery: null,
          ...(scenario.startsWith("interrupted_bootstrap_unprepared") || scenario === "interrupted_bootstrap_connected_checkpoint_proven"
            ? { lastControllerCommandSeq: scenario === "interrupted_bootstrap_connected_checkpoint_proven" ? 2 : 0, reconnectCount: 0,
            processedCommands: {}, lastConnectionProtocolVersion: scenario.endsWith("_connected")
              || scenario === "interrupted_bootstrap_connected_checkpoint_proven" ? 2 : null,
            environmentLeaseId: "lease-resumed", turnId: `turn-${execution.binding.runId}`, itemId: `item-${execution.binding.runId}` } : {}) })).toString("base64"),
      };
      if (command.args?.[1]?.includes("base64")) return {
        exitCode: 1, timedOut: false, stdout: "", stderr: "",
      };
      return { exitCode: 0, timedOut: false, stdout: "", stderr: "" };
    });
    const controllerProof = vi.spyOn(runnerCheckpoint, "nativeRunnerCheckpointRemoteBootstrapEvidence")
      .mockResolvedValue(scenario === "interrupted_bootstrap_connected_checkpoint_proven"
        ? { proof: "session_opened_without_turn", runnerInstanceId: "runner-new-in-retained-workspace" } : null);
    onTestFinished(() => controllerProof.mockRestore());
    const runtimeContext = nativeRuntimeContextFixture();
    const executionWithContext = homeMode === "preconfigured"
      ? { ...execution, schema: "paperclip.native-execution-input.v7" as const,
        homeMode: "preconfigured" as const, executionMode: "default" as const, planningContext: null,
        provider: { kind: "codex" as const, model: null, approvalPolicy: "never" as const }, runtimeContext }
      : { ...execution, runtimeContext };
    const onTraceEvent = vi.fn(async (_event: AdapterRuntimeEvent) => undefined);
    const controllerArtifact = join(isolatedStateDirectory, "bootstrap-runnerd");
    if (scenario.startsWith("external_")) await writeFile(controllerArtifact, "fixture bootstrap artifact");
    const backend = await createRunnerdBackend({
      db: leaseDb(executionWithContext), execution: executionWithContext, runnerInstanceId: "runner-new-in-retained-workspace",
      ...(scenario.startsWith("external_") ? { runnerRemoteBinaryPath: controllerArtifact, runnerRemoteCodexPath: controllerArtifact } : {}),
      ...(scenario.startsWith("interrupted_bootstrap") ? { restartRecovery: { kind: "bootstrap_incomplete" as const,
        runId: execution.binding.runId, leaseOwner: "controller", controllerGeneration: 3, providerAttempt: 1,
        restartKind: "hard" as const, recoveryRequestId: null } } : {}),
      trace: createNativeRunTrace({ runId: execution.binding.runId, onEvent: onTraceEvent }),
      runnerIngressAuthorized: true,
      runnerExecutionTarget: {
        kind: "remote", transport: "sandbox", remoteCwd, environmentId: "environment",
        leaseId: "lease-resumed", providerKey: "daytona",
        effectiveCapabilities: { runnerWebSocketIngress: true },
        getRunnerIngressEndpoint: async () => ({ kind: "authenticated_websocket", websocketUrl: "wss://sandbox.invalid/runner",
          secretHeaders: [{ name: "Authorization", value: "fixture-ingress-secret" }], generation: "1",
          refresh: vi.fn(), close: vi.fn(async () => undefined) }),
        sandboxLeaseAcquisition: { outcome, providerLeaseId: "sandbox-acquired", reason: outcome === "replacement" ? "not_found" : undefined },
        runner: { execute: remoteExecute, syncIn, syncOut },
      } as never,
    });
    expect(backend).toBeDefined();
    state.createBackend.mock.calls.at(-1)![1].codexTransportFactory!();
    const options = state.createTransport.mock.calls.at(-1)![0] as RunnerTransportOptions & {
      prepareExternalRunnerState: () => Promise<void>;
      runnerProcessLauncher: ReturnType<typeof createRemoteRunnerProcessLauncher>;
      controlPlaneRegistration: NonNullable<import("../../vendor/paperclip-runner/index.js").RunnerExecutionDriver["controlPlaneRegistration"]>;
    };
    let controller: DurablePrpControlPlane | undefined;
    let registration: Awaited<ReturnType<typeof options.controlPlaneRegistration>> | undefined;
    onTestFinished(async () => {
      await registration?.release();
      await controller?.stop();
    });
    if (scenario.startsWith("external_")) {
      controller = new DurablePrpControlPlane({ stateDirectory: join(options.stateDirectory!, "control-plane"),
        identity: { ...options.prpIdentity!, ...(scenario === "external_wrong_identity" ? { runId: "other-run" } : {}) } as ConstructorParameters<typeof DurablePrpControlPlane>[0]["identity"],
        expectedRunnerVersion: "bootstrap-fixture", expectedRunnerDigest: `sha256:${"a".repeat(64)}` });
      controller.queueCommand("run.prepare", {});
      controller.queueCommand("session.open", { reuse: "same_session" });
      if (scenario !== "external_unregistered") registration = await options.controlPlaneRegistration(controller);
      syncIn.mockClear();
      remoteExecute.mockClear();
      const persisted = new Map<string, string>();
      controller.setCheckpointPersistence(async checkpoint => {
        persisted.clear();
        for (const [part, value] of checkpoint.records) persisted.set(part, value);
      });
      await controller.flushCheckpoint();
      expect(persisted.has("header")).toBe(true);
      expect(JSON.parse(await readFile(join(options.stateDirectory!, "control-plane", "control-plane-state.json"), "utf8")).schema)
        .toBe("paperclip.runner.external-control-plane-state.v1");
      if (scenario === "external_pending_turn") {
        controller.queueCommand("turn.start", {});
        await controller.flushCheckpoint();
      }
    } else {
      await mkdir(join(options.stateDirectory!, "control-plane"), { recursive: true });
      await writeFile(join(options.stateDirectory!, "control-plane", "control-plane-state.json"), JSON.stringify({
      schema: "paperclip.runner.durable.control-plane-state.v1",
      identity: { ...options.prpIdentity,
        ...(scenario === "wrong_identity" ? { runId: "other-run" } : {}),
        ...(scenario === "wrong_runner" ? { runnerInstanceId: "other-runner" } : {}),
        ...(scenario === "wrong_lease" ? { environmentLeaseId: "other-lease" } : {}) },
      connectionCount: scenario === "connected" ? 1 : 0,
      committedEvents: scenario === "committed_event" ? [{ type: "session.opened" }] : [],
      commands: [{ type: "run.prepare", status: scenario === "committed_command" ? "committed" : "pending" },
        { type: scenario === "pending_turn" ? "turn.start" : "session.open", status: "pending" }],
      }));
    }
    if (scenario.startsWith("interrupted_bootstrap_unlaunched")) {
      // A closing server detached this bootstrap after staging launch files and
      // before launching its Runner; nothing else proves the Runner's absence.
      if (scenario.endsWith("_backup")) {
        await mkdir(join(options.stateDirectory!, "failover-backups", "current"), { recursive: true });
        await writeFile(join(options.stateDirectory!, "failover-backups", "current", "manifest.json"), "{}");
      }
      const restartAsides = async () => (await readdir(dirname(sessionRoot)))
        .filter(name => name.startsWith(`${basename(sessionRoot)}.bootstrap-restart-`));
      if (scenario === "interrupted_bootstrap_unlaunched") {
        await expect(options.prepareExternalRunnerState()).resolves.toBeUndefined();
        expect(await restartAsides()).toHaveLength(1);
        expect(await readdir(sessionRoot)).toEqual([]);
        expect(remoteExecute.mock.calls.filter(([command]) => command.args?.[2] === "paperclip-runner-claim-unstarted-session")).toHaveLength(1);
      } else {
        // A launch marker, any saved Runner state or a failover backup keeps the run fail-closed.
        await expect(options.prepareExternalRunnerState()).rejects.toThrow("runner_harness_state_mismatch: resumed_unavailable");
        expect(await restartAsides()).toEqual([]);
        expect(remoteExecute.mock.calls.some(([command]) => command.args?.[2] === "paperclip-runner-bootstrap-restart")).toBe(false);
      }
      takeRemoteBootstrapRestartProof(execution.binding.runId);
      return;
    }
    if (scenario === "missing_control_plane") {
      await rm(join(options.stateDirectory!, "control-plane", "control-plane-state.json"));
    }
    if (scenario === "backup_present" || scenario === "interrupted_bootstrap_unprepared_backup") {
      await mkdir(join(options.stateDirectory!, "failover-backups", "current"), { recursive: true });
      await writeFile(join(options.stateDirectory!, "failover-backups", "current", "manifest.json"), "{}");
    }
    if (["interrupted_bootstrap", "interrupted_bootstrap_other_run", "interrupted_bootstrap_symlink_parent",
      "interrupted_bootstrap_unopened", "interrupted_bootstrap_unopened_other_run", "interrupted_bootstrap_unopened_active_turn",
      "interrupted_bootstrap_unprepared", "interrupted_bootstrap_unprepared_other_run", "interrupted_bootstrap_unprepared_suspended",
      "interrupted_bootstrap_unprepared_backup"].includes(scenario)) {
      noteRemoteBootstrapRestartProven(execution.binding.runId, "stopped");
    }
    if (scenario === "interrupted_bootstrap_unopened_stop_unproven") {
      expect(recordRemoteBootstrapRestartProof(execution.binding.runId, "stop_unproven")).toBe(false);
    }
    const refusedRestart = {
      interrupted_bootstrap_unopened_unproven: "same_run,provider=unopened,proof=not_recorded",
      interrupted_bootstrap_unopened_stop_unproven: "same_run,provider=unopened,proof=stop_unproven",
      interrupted_bootstrap_unopened_other_run: "other_run,provider=unopened,proof=held",
      interrupted_bootstrap_unopened_active_turn: "same_run,provider=opened,proof=held",
    }[scenario];
    if (scenario === "suspended_ambiguous_turn_start") {
      // Before the fix every same-run resume failed here with
      // `provider_identity_incomplete (identity_binding)`. The restored Runner
      // owns settling the ambiguous start.
      await expect(options.prepareExternalRunnerState()).resolves.toBeUndefined();
      expect(onTraceEvent).toHaveBeenCalledWith(expect.objectContaining({
        payload: expect.objectContaining({ span: "provider.session.resume", identityPresent: true }),
      }));
      expect(remoteExecute.mock.calls.some(([command]) => command.args?.[2] === "paperclip-runner-claim-unstarted-session")).toBe(false);
    } else if (scenario === "interrupted_bootstrap" || scenario === "interrupted_bootstrap_unopened" || scenario === "interrupted_bootstrap_unprepared"
      || scenario === "interrupted_bootstrap_unprepared_unrecorded" || scenario === "interrupted_bootstrap_connected_checkpoint_proven") {
      await expect(options.prepareExternalRunnerState()).resolves.toBeUndefined();
      const siblings = await readdir(dirname(sessionRoot));
      expect(siblings.filter(name => name.startsWith(`${basename(sessionRoot)}.bootstrap-restart-`))).toHaveLength(1);
      expect((await lstat(sessionRoot)).isDirectory()).toBe(true);
      expect(remoteExecute.mock.calls.filter(([command]) => command.args?.[2] === "paperclip-runner-claim-unstarted-session")).toHaveLength(1);
    } else if (scenario === "fresh" || scenario === "external_checkpoint") {
      await expect(options.prepareExternalRunnerState()).resolves.toBeUndefined();
      expect(onTraceEvent).toHaveBeenCalledWith(expect.objectContaining({
        payload: expect.objectContaining({
          span: "sandbox.lease.acquisition",
          stateSource: outcome === "replacement" ? "new_sandbox" : "sandbox_filesystem",
        }),
      }));
      expect(remoteExecute.mock.calls.some(([command]) => command.args?.[1]?.includes("install -d"))).toBe(false);
      expect(syncIn).not.toHaveBeenCalled();
      const claimCommand = remoteExecute.mock.calls.find(([command]) => command.args?.[2] === "paperclip-runner-claim-unstarted-session")![0];
      expect((await lstat(sessionRoot)).mode & 0o777).toBe(0o700);
      // The exact same claim cannot silently reopen an existing partial root.
      expect(() => execFileSync("sh", claimCommand.args!, { stdio: "pipe" })).toThrow();
      // Authority rotation prepares history before Codex's resume path writes
      // the current invocation's launch files. The actual launch must stage
      // those files without trying to claim/restore the session a second time.
      const home = join(options.stateDirectory!, "codex-home");
      if (homeMode === "isolated") {
        await prepareIsolatedCodexHome({ codexHome: home, context: runtimeContext, deferSkills: options.deferRemoteSkills });
        await writeFile(join(home, "auth.json"), "fixture-current-credential");
        await writeFile(join(home, "config.toml"), "fixture-current-config");
      }
      await writeFile(join(options.stateDirectory!, "runtime-context.json"), JSON.stringify(runtimeContext));
      syncIn.mockClear();
      await expect(options.prepareExternalRunnerState()).resolves.toBeUndefined();
      expect(syncIn).not.toHaveBeenCalled();
      const receipt = launchReceipt(remoteExecute);
      const launched = options.runnerProcessLauncher({
        command: "/controller/paperclip-runnerd", args: [], cwd: "/controller", environment: {},
      });
      await expect(launched.completion).rejects.toThrow("fixture_stop_after_launch_staging");
      expect(receipt).toHaveBeenCalledTimes(1);
      if (homeMode === "isolated") {
        expect(syncIn).toHaveBeenCalledWith([expect.objectContaining({
          files: [expect.objectContaining({ sourcePath: join(home, "skills"), kind: "directory", mode: 0o700 })],
        })]);
        for (const name of ["auth.json", "config.toml"]) {
          expect(syncIn).toHaveBeenCalledWith([expect.objectContaining({
            files: [expect.objectContaining({ sourcePath: join(home, name), kind: "file", mode: 0o600 })],
          })]);
        }
      } else {
        const files = syncIn.mock.calls.flatMap(([operations]) => operations.flatMap(operation => operation.files));
        for (const name of ["skills", "auth.json", "config.toml"]) {
          expect(files.some(file => file.sourcePath === join(home, name))).toBe(false);
        }
      }
      expect(syncIn.mock.calls.flatMap(([operations]) => operations.flatMap(operation => operation.files))
        .filter(file => file.sourcePath === runtimeContext.instructions.bundle.rootPath)).toHaveLength(1);
      expect(syncIn).toHaveBeenCalledWith([expect.objectContaining({
        files: [expect.objectContaining({ sourcePath: join(options.stateDirectory!, "runtime-context.json"), kind: "file" })],
      })]);
      expect(remoteExecute.mock.calls.filter(([command]) => command.args?.[2] === "paperclip-runner-claim-unstarted-session")).toHaveLength(1);
    } else {
      await expect(options.prepareExternalRunnerState()).rejects.toThrow(
        outcome === "replacement" ? "runner_harness_backup_unavailable"
          : scenario.startsWith("interrupted_bootstrap_unprepared") ? "runner_harness_state_mismatch: resumed_unavailable"
          : refusedRestart
            ? `runner_harness_state_mismatch: provider_identity_incomplete (identity_binding; bootstrap_restart=${refusedRestart})`
            : "runner_harness_state_mismatch",
      );
      expect(remoteExecute.mock.calls.some(([command]) => command.args?.[1]?.includes("install -d"))).toBe(false);
      expect(syncIn).not.toHaveBeenCalled();
      if (scenario === "interrupted_bootstrap_symlink_parent") {
        expect((await readdir(symlinkTarget)).some(name => name.includes(".bootstrap-restart-"))).toBe(false);
        expect((await lstat(sessionRoot)).isDirectory()).toBe(true);
      } else {
        expect(remoteExecute.mock.calls.some(([command]) => command.args?.[2] === "paperclip-runner-bootstrap-restart")).toBe(false);
      }
      takeRemoteBootstrapRestartProof(execution.binding.runId);
    }
  });

  it.each([
    { backup: "stale", nextSourceSeq: 120, controlSchema: "paperclip.runner.durable.control-plane-state.v1", registered: false },
    { backup: "stale", nextSourceSeq: 120, controlSchema: "paperclip.runner.durable.control-plane-state.v2", registered: false },
    { backup: "current", nextSourceSeq: 1518, controlSchema: "paperclip.runner.durable.control-plane-state.v2", registered: false },
    { backup: "stale", nextSourceSeq: 120, controlSchema: "paperclip.runner.durable.control-plane-state.v2", registered: true },
    { backup: "current", nextSourceSeq: 1518, controlSchema: "paperclip.runner.durable.control-plane-state.v2", registered: true },
  ])("checks the controller cursor before restoring a $backup failover backup ($controlSchema, registered=$registered)", async ({ backup, nextSourceSeq, controlSchema, registered }) => {
    const remoteCwd = join(isolatedStateDirectory, "remote");
    await mkdir(join(remoteCwd, ".paperclip-runtime", "paperclip-runner"), { recursive: true });
    const syncIn = vi.fn(async () => undefined);
    const remoteExecute = vi.fn(async (command: { command: string; args?: string[] }) => {
      if (command.args?.[0] === "--build-metadata") return {
        exitCode: 0, timedOut: false, stdout: JSON.stringify({
          schema: "paperclip-runner/runnerd-build-metadata/v1", binaryName: "paperclip-runnerd",
          packageName: "@paperclipai/paperclip-runner", binaryContractVersion: 2,
          durableSessionCapabilities: ["unlimited_runtime", "connection_lease_renewal"],
          prpTransportModes: ["listen_ws"],
        }), stderr: "",
      };
      if (command.args?.[0] === "--version") return {
        exitCode: 0, timedOut: false, stdout: "codex-cli 0.177.4", stderr: "",
      };
      if (command.args?.[1]?.includes("base64")) return {
        exitCode: 1, timedOut: false, stdout: "", stderr: "",
      };
      return { exitCode: 0, timedOut: false, stdout: "", stderr: "" };
    });
    const checkpointSink = vi.fn(async () => undefined);
    const checkpointRegistration = registered ? vi.spyOn(runnerCheckpoint, "nativeRunnerCheckpointRegistration")
      .mockReturnValue(async authority => {
        authority.setCheckpointPersistence(checkpointSink);
        await authority.flushCheckpoint();
      }) : undefined;
    let controller: DurablePrpControlPlane | undefined;
    let registration: Awaited<ReturnType<NonNullable<import("../../vendor/paperclip-runner/index.js").RunnerExecutionDriver["controlPlaneRegistration"]>>> | undefined;
    onTestFinished(async () => { await registration?.release(); await controller?.stop(); checkpointRegistration?.mockRestore(); });
    const controllerArtifact = join(isolatedStateDirectory, "failover-cursor-controller");
    if (registered) await writeFile(controllerArtifact, "fixture bootstrap artifact");
    const runnerInstanceId = "runner-failover-cursor";
    const cleanupUpdates: Array<{ table: unknown; values: Record<string, unknown> }> = [];
    const db = leaseDb(execution, {}, {}, cleanupUpdates, {}, "running", [], [{
      id: "lease-replacement", providerLeaseId: "sandbox-replacement", metadata: {},
      companyId: execution.binding.companyId, heartbeatRunId: execution.binding.runId,
    }]);
    await createRunnerdBackend({
      db, execution, runnerInstanceId,
      ...(registered ? { controllerPersistence: { bootId: "failover-cursor-boot" },
        runnerRemoteBinaryPath: controllerArtifact, runnerRemoteCodexPath: controllerArtifact } : {}),
      runnerIngressAuthorized: true,
      runnerExecutionTarget: {
        kind: "remote", transport: "sandbox", remoteCwd, environmentId: "environment",
        leaseId: "lease-replacement", providerKey: "daytona",
        effectiveCapabilities: { runnerWebSocketIngress: true },
        getRunnerIngressEndpoint: async () => ({ kind: "authenticated_websocket", websocketUrl: "wss://sandbox.invalid/runner",
          secretHeaders: [{ name: "Authorization", value: "fixture-ingress" }], generation: "1", refresh: vi.fn(), close: vi.fn(async () => undefined) }),
        sandboxLeaseAcquisition: { outcome: "replacement", providerLeaseId: "sandbox-replacement", reason: "not_found" },
        runner: { execute: remoteExecute, syncIn },
      } as never,
    });
    state.createBackend.mock.calls.at(-1)![1].codexTransportFactory!();
    const options = state.createTransport.mock.calls.at(-1)![0] as RunnerTransportOptions & {
      prepareExternalRunnerState: () => Promise<void>;
      controlPlaneRegistration: NonNullable<import("../../vendor/paperclip-runner/index.js").RunnerExecutionDriver["controlPlaneRegistration"]>;
    };
    const root = options.stateDirectory!;
    await mkdir(join(root, "control-plane"), { recursive: true });
    if (!registered) await writeFile(join(root, "control-plane", "control-plane-state.json"), JSON.stringify({
      schema: controlSchema,
      identity: options.prpIdentity, ackedSourceSeq: 1517, connectionCount: 1, committedEvents: [], commands: [],
    }));
    const current = join(root, "failover-backups", "current");
    await mkdir(join(current, "runner"), { recursive: true });
    await mkdir(join(current, "codex-home", "sessions"), { recursive: true });
    await writeFile(join(current, "runner", "runner-state.json"), JSON.stringify({
      schema: "paperclip.runner.durable.state.v1", ...options.prpIdentity, runnerInstanceId,
      lifecycle: "suspended", nextSourceSeq, ackedSourceSeq: nextSourceSeq - 1, outbox: [],
    }));
    await writeFile(join(current, "codex-home", "sessions", "thread.jsonl"), "thread-state");
    await writeFile(join(current, "manifest.json"), JSON.stringify(buildNativeHarnessBackupManifest({
      backupRoot: current, execution, runnerInstanceId,
      providerSessionIdentity: { providerSessionId: "thread-1", providerBackendSessionId: "session-1", providerSessionIdentity: null },
      sourceProviderLeaseId: "sandbox-previous",
    })));

    if (registered) {
      controller = new DurablePrpControlPlane({ stateDirectory: join(root, "control-plane"),
        identity: options.prpIdentity! as ConstructorParameters<typeof DurablePrpControlPlane>[0]["identity"],
        expectedRunnerVersion: "failover-cursor-fixture", expectedRunnerDigest: `sha256:${"a".repeat(64)}` });
      controller.store.state.ackedSourceSeq = 1517;
      await controller.flushCheckpoint();
      registration = await options.controlPlaneRegistration(controller);
      expect(checkpointRegistration).toHaveBeenCalled();
      expect(checkpointSink).toHaveBeenCalled();
      const marker = JSON.parse(await readFile(join(root, "control-plane", "control-plane-state.json"), "utf8"));
      expect(marker.schema).toBe("paperclip.runner.external-control-plane-state.v1");
      expect(marker.ackedSourceSeq).toBeUndefined();
      syncIn.mockClear();
    }
    const prepared = options.prepareExternalRunnerState();
    if (backup === "stale") {
      await expect(prepared).rejects.toThrow(
        "native_event_replay_conflict: failover backup is behind the controller cursor (backup produced 119, controller acknowledged 1517)",
      );
      expect(syncIn).not.toHaveBeenCalled();
      const error = await prepared.catch((caught: unknown) => caught);
      expect(nativeSessionFailureSourceCode(new Error(`native_session_recovery_failed: ${String(error)}`)))
        .toBe("native_event_replay_conflict");
      expect(nativeSessionFailureDisposition(1, new Date(), "native_event_replay_conflict").phase).toBe("terminal_failure");
    } else {
      await expect(prepared).rejects.toThrow("runner_harness_state_mismatch: restored_provider_identity_changed");
      expect(syncIn).toHaveBeenCalled();
      // Failed inspection must not erase the durable provenance of files that
      // were already copied. The next invocation must still use the END fence.
      expect(stampMerge(cleanupUpdates.find(update => update.table === environmentLeases)?.values.metadata))
        .toEqual({ merges: true, set: { nativeHarnessBackup: expect.anything() } });
    }
  });

  it.each([
    ...["current", "preinstalled-exact", "preinstalled-mismatch", "preinstalled-error", "preinstalled-timeout", "preinstalled-explicit", "preinstalled-explicit-mismatch", "preinstalled-explicit-discover-fails", "stale", "missing", "retained", "retained-mismatch", "retained-error", "retained-timeout", "retained-explicit"]
      .map((image) => ({ image, version: "0.177.4" })),
    ...["0.149.0", "0.149.1", "0.153.4", "0.156.0", "0.160.1"]
      .map((version) => ({ image: "current", version })),
    ...["0.148.9", "0.178.0", "1.0.0", "0.160.0-alpha.1", "unknown"]
      .map((version) => ({ image: "current", version })),
  ])("uses shared Codex and the server-owned replacement artifact (image=$image, Codex=$version)", async ({ image, version }) => {
    const retained = image.startsWith("retained");
    const exactRetained = image === "retained" || image === "retained-explicit";
    const needsReplacement = image !== "current" && image !== "preinstalled-exact" && image !== "preinstalled-explicit" && !exactRetained;
    // The mocked remote executes metadata probes; artifact staging only needs bytes.
    // Keep this regression independent of a locally compiled Rust runner binary.
    const controllerArtifact = join(isolatedStateDirectory, "paperclip-runnerd");
    await writeFile(controllerArtifact, "fixture runner artifact");
    state.resolveRemoteRunnerBinary.mockResolvedValue(controllerArtifact);
    const onLog = vi.fn(async () => undefined);
    const syncIn = vi.fn(async () => undefined);
    const remoteExecute = vi.fn(
      async (command: { command: string; args?: string[] }) => {
        let stdout = "";
        const script = command.args?.[1] ?? "";
        if (script.includes('sha256sum "$1"')) {
          if (image.endsWith("-error")) throw new Error("checksum unavailable");
          return {
            exitCode: 0, signal: null, timedOut: image.endsWith("-timeout"), stderr: "",
            stdout: `${createHash("sha256").update(image.endsWith("-mismatch") ? "stale artifact" : "fixture runner artifact").digest("hex")}  ${command.args?.[3]}\n`,
          };
        } else if (command.args?.[0] === "--build-metadata") {
          stdout = JSON.stringify({
            schema: "paperclip-runner/runnerd-build-metadata/v1",
            binaryName: "paperclip-runnerd",
            packageName: "@paperclipai/paperclip-runner",
            binaryContractVersion: 2,
            durableSessionCapabilities: (image === "stale" || retained) && command.command === "/usr/local/bin/paperclip-runnerd"
              ? undefined
              : ["unlimited_runtime", "connection_lease_renewal"],
            prpTransportModes: ["listen_ws"],
          });
        } else if (command.args?.[0] === "--version") {
          if (
            command.command.endsWith(
              "/.paperclip-runtime/paperclip-runner/bin/codex",
            )
          ) {
            throw new Error("reached-preinstalled-codex-verification");
          }
          stdout = `codex-cli ${version}`;
        } else if (script === "uname -s; uname -m") {
          stdout = `${process.platform === "darwin" ? "Darwin" : "Linux"}\n${process.arch === "arm64" ? "arm64" : "x86_64"}\n`;
        } else if (script.includes("command -v paperclip-runnerd")) {
          if (image === "preinstalled-explicit-discover-fails") throw new Error("sandbox provider unavailable");
          stdout = image === "missing" ? "" : "/usr/local/bin/paperclip-runnerd\n";
        } else if (script.includes("command -v codex")) {
          stdout = script.includes("/opt/paperclip-runner/bin/codex")
            ? "/opt/paperclip-runner/bin/codex\n"
            : "/usr/local/bin/codex\n";
        } else if (
          !script.includes("ln -sfn") &&
          !script.includes("paperclip_codex_launcher_tmp")
        ) {
          throw new Error(`unexpected command: ${command.command}`);
        }
        return {
          exitCode: 0,
          signal: null,
          timedOut: false,
          stderr: "",
          stdout,
        };
      },
    );
    await createRunnerdBackend({
      db: leaseDb(execution),
      execution,
      runnerInstanceId: "runner-image-runtime",
      onLog,
      ...(image.includes("explicit") ? { runnerRemoteBinaryPath: controllerArtifact } : {}),
      runnerIngressAuthorized: true,
      runnerExecutionTarget: {
        kind: "remote",
        transport: "sandbox",
        remoteCwd: "/workspace",
        environmentId: "environment",
        leaseId: "lease",
        ...(retained ? { sandboxLeaseAcquisition: { outcome: "resumed" }, reusableLeaseConfigured: true } : {}),
        providerKey: "daytona",
        effectiveCapabilities: { runnerWebSocketIngress: true },
        runner: { execute: remoteExecute, syncIn },
      } as never,
    });
    state.createTransport.mockClear();
    state.createBackend.mock.calls.at(-1)![1].codexTransportFactory!();
    const transport = state.createTransport.mock
      .calls[0]![0] as RunnerTransportOptions & {
      controlPlaneRegistration: (authority: unknown) => Promise<unknown>;
    };
    await expect(transport.controlPlaneRegistration({ queueCommand: vi.fn() })).rejects.toThrow(
      "reached-preinstalled-codex-verification",
    );
    if (version !== "0.177.4") {
      expect(onLog).toHaveBeenCalledWith("stderr", expect.stringContaining(`using installed Codex ${version === "unknown" || version.includes("alpha") ? "unrecognized version" : version}`));
    }
    if (needsReplacement) {
      expect(transport.runnerBinary).toBe(controllerArtifact);
      expect(syncIn).toHaveBeenCalledTimes(1);
      expect(syncIn).toHaveBeenCalledWith([expect.objectContaining({
        files: [expect.objectContaining({
          sourcePath: controllerArtifact,
          targetPath: "/workspace/.paperclip-runtime/paperclip-runner/bin/paperclip-runnerd",
        })],
      })]);
    } else {
      expect(syncIn).not.toHaveBeenCalled();
    }
    if (exactRetained) {
      expect(remoteExecute.mock.calls.some(([call]) => call.args?.[1]?.includes("command -v paperclip-runnerd"))).toBe(false);
      expect(remoteExecute).toHaveBeenCalledWith(expect.objectContaining({
        command: "/workspace/.paperclip-runtime/paperclip-runner/bin/paperclip-runnerd",
        args: ["--build-metadata"],
      }));
    }
    expect(remoteExecute).toHaveBeenCalledWith(
      expect.objectContaining({
        command: "/opt/paperclip-runner/bin/codex",
        args: ["--version"],
      }),
    );
    expect(
      remoteExecute.mock.calls.some(([call]) => call.command === "npm"),
    ).toBe(false);
  });

  it.each([
    ...[
      { version: "0.156.0", model: "gpt-6.1-sol", floor: "0.159.0" },
      { version: "0.158.0", model: "gpt-6.1-sol", floor: "0.159.0" },
      { version: "0.156.0", model: "gpt-6-sol", floor: "0.157.0" },
      { version: "0.156.0", model: "gpt-6-luna", floor: "0.157.0" },
      { version: "0.159.0", model: "gpt-6.1-sol", floor: null },
      { version: "0.160.0", model: "gpt-6.1-sol", floor: null },
      { version: "0.157.0", model: "gpt-6-sol", floor: null },
      { version: "0.156.0", model: "gpt-5.6-sol", floor: null },
      { version: "0.156.0", model: null, floor: null },
    ].map((scenario) => ({ ...scenario, recover: false })),
    { version: "0.156.0", model: "gpt-6.1-sol", floor: null, recover: true },
    { version: "0.158.0", model: "gpt-6.1-sol", floor: null, recover: true },
  ])("lets sandbox Codex $version reach actual model verification ($model, recover=$recover)", async ({ version, model, recover }) => {
    const preparedModel = recover ? resolvePaperclipRunnerNativeProviderInput({
      backend: "codex_app_server", adapterConfig: { provider: "codex", model }, codexCliVersion: version,
    }).model : model;
    const gatedExecution = {
      ...execution,
      provider: { kind: "codex", model: preparedModel, approvalPolicy: "never" },
      binding: { ...execution.binding, runId: `run-codex-floor-${version}-${model ?? "default"}` },
    } as NativeExecutionInputV1;
    const onLog = vi.fn(async () => undefined);
    const syncIn = vi.fn(async () => undefined);
    const remoteExecute = vi.fn(
      async (command: { command: string; args?: string[] }) => {
        let stdout = "";
        const script = command.args?.[1] ?? "";
        if (command.args?.[0] === "--build-metadata") {
          stdout = JSON.stringify({
            schema: "paperclip-runner/runnerd-build-metadata/v1",
            binaryName: "paperclip-runnerd",
            packageName: "@paperclipai/paperclip-runner",
            binaryContractVersion: 2,
            durableSessionCapabilities: ["unlimited_runtime", "connection_lease_renewal"],
            prpTransportModes: ["listen_ws"],
          });
        } else if (command.args?.[0] === "--version") {
          if (command.command.endsWith("/.paperclip-runtime/paperclip-runner/bin/codex")) {
            throw new Error("reached-preinstalled-codex-verification");
          }
          stdout = `codex-cli ${version}`;
        } else if (script === "uname -s; uname -m") {
          stdout = `${process.platform === "darwin" ? "Darwin" : "Linux"}\n${process.arch === "arm64" ? "arm64" : "x86_64"}\n`;
        } else if (script.includes("command -v paperclip-runnerd")) {
          stdout = "/usr/local/bin/paperclip-runnerd\n";
        } else if (script.includes("command -v codex")) {
          stdout = "/opt/paperclip-runner/bin/codex\n";
        } else if (!script.includes("ln -sfn") && !script.includes("paperclip_codex_launcher_tmp")) {
          throw new Error(`unexpected command: ${command.command}`);
        }
        return { exitCode: 0, signal: null, timedOut: false, stderr: "", stdout };
      },
    );
    await createRunnerdBackend({
      db: leaseDb(gatedExecution),
      execution: gatedExecution,
      runnerInstanceId: "runner-image-runtime",
      onLog,
      runnerIngressAuthorized: true,
      runnerExecutionTarget: {
        kind: "remote",
        transport: "sandbox",
        remoteCwd: "/workspace",
        environmentId: "environment",
        leaseId: "lease",
        providerKey: "daytona",
        effectiveCapabilities: { runnerWebSocketIngress: true },
        runner: { execute: remoteExecute, syncIn },
      } as never,
    });
    state.createTransport.mockClear();
    state.createBackend.mock.calls.at(-1)![1].codexTransportFactory!();
    const transport = state.createTransport.mock
      .calls[0]![0] as RunnerTransportOptions & {
      controlPlaneRegistration: (authority: unknown) => Promise<unknown>;
    };
    if (recover) {
      expect(state.createBackend.mock.calls.at(-1)![0].provider.model).toBe(
        version === "0.158.0" ? "gpt-6-sol" : "gpt-5.6-sol",
      );
    }
    await expect(transport.controlPlaneRegistration({ queueCommand: vi.fn() })).rejects.toThrow(
      "reached-preinstalled-codex-verification",
    );
    expect(remoteExecute.mock.calls.some(([call]) => call.command === "npm")).toBe(false);

  });

  // Fork copy of upstream's case: same assertions, with the fork's sync-out provider-state read in the fixture.
  // The archive of the run before is read only when no start came after that run: then this run's own first try put its state aside. After any
  // other start with a Runner the archive is older than the conversation, and opening it would leave that start's turn out.
  it.each([false, true])("reads the archived state of the run before only when no other start with a Runner came since: %s", async later => {
    const priorId = `prior-archived-${randomUUID()}`;
    const current = scopedNativeExecution(`archived-since-${later}`);
    const priorIdentity = {
      runId: priorId,
      normalizedSessionId: current.session.normalizedSessionId!,
      runnerInstanceId: "archived-codex",
      environmentLeaseId: "archived-lease",
      turnId: `turn-${priorId}`,
      itemId: `item-${priorId}`,
    };
    const root = await initializeScopedRunnerRoot(current, priorIdentity.runnerInstanceId);
    await mkdir(join(root, "control-plane"), { recursive: true });
    await writeFile(join(root, "control-plane", "control-plane-state.json"), JSON.stringify(durableControlPlaneState(priorIdentity)));
    const suspendedRunnerState = {
      ...durableRunnerState(priorIdentity, "suspended"),
      outbox: [],
      pendingTerminalDelivery: null,
      pendingProviderCleanup: null,
    };
    const priorDigest = createHash("sha256").update(JSON.stringify(priorIdentity)).digest("hex").slice(0, 24);
    const archivedEpochSuffix = `authority-epochs/epoch-${priorDigest}/runner-state.json`;
    const baseDb = leaseDb(current);
    const db = new Proxy(baseDb as unknown as Record<string | symbol, unknown>, {
      get(target, prop) {
        if (prop === "select") {
          return () => ({
            from: (table: unknown) => {
              const where = () => {
                const rows = table === heartbeatRuns
                  ? later ? [{ id: "later-run", issueId: current.binding.issueId, normalizedSessionId: current.session.normalizedSessionId,
                      runnerInstanceId: "later-codex", mayHaveLaunched: true }] : []
                  : table === nativeRunFinalizations
                  ? [{
                      companyId: current.binding.companyId, issueId: current.binding.issueId, runId: priorId,
                      phase: "committed", resultId: "res-1", leaseOwner: null, leaseExpiresAt: null, recoveryState: null,
                    }]
                  : table === environmentLeases
                    ? [{
                        status: "active", metadata: { remoteCwd: "/workspace" },
                        providerLeaseId: "sandbox", releasedAt: null, cleanupStatus: null,
                      }]
                    : [];
                return Object.assign(Promise.resolve(rows), { limit: async () => rows });
              };
              return { where, innerJoin: () => ({ where }) };
            },
          });
        }
        return target[prop];
      },
    }) as never;
    const execute = vi.fn(async (req: { args?: string[] }) => {
      const script = (req.args ?? []).join(" ");
      if (script.includes(archivedEpochSuffix)) {
        return { exitCode: 0, timedOut: false, stderr: "", stdout: Buffer.from(JSON.stringify(suspendedRunnerState)).toString("base64") };
      }
      if (script.includes("runner-state.json")) {
        return { exitCode: 1, timedOut: false, stderr: "", stdout: "" };
      }
      return { exitCode: 0, timedOut: false, stderr: "", stdout: "" };
    });
    const restored = restoreRemoteSuspendedRunnerCheckpoint({
      db,
      execution: { ...current, session: { ...current.session, lifecyclePolicy: { mode: "per_turn" as const, idleTimeoutMs: null } } },
      runnerExecutionTarget: {
        kind: "remote" as const,
        transport: "sandbox" as const,
        remoteCwd: "/workspace",
        environmentId: "environment",
        leaseId: priorIdentity.environmentLeaseId,
        providerKey: "daytona",
        sandboxLeaseAcquisition: { outcome: "resumed" as const, providerLeaseId: "sandbox" },
        runner: { execute } as never,
      } as never,
    }, root);
    if (later) await expect(restored).rejects.toThrow("runner_remote_state_unavailable");
    else await expect(restored).resolves.toBeUndefined();
    expect(execute.mock.calls.some(([req]) => (req.args ?? []).join(" ").includes(archivedEpochSuffix))).toBe(!later);
    if (later) return;
    const saved = JSON.parse(await readFile(join(root, "plugin-runner-state.json"), "utf8"));
    expect(saved).toMatchObject({ runId: priorId, lifecycle: "suspended" });
  });

  it.each(["pendingProviderCleanup", "pendingTerminalDelivery", "ready_interrupted_cleanup_stop"] as const)(
    "admits staged remote reattachment when a suspended source left an undelivered %s suspend fence with unexecuted probes",
    async mode => {
      const current = scopedNativeExecution(`staged-suspend-fence-${mode}`);
      const runnerVersion = "admitted-version";
      const runnerDigest = `sha256:${"a".repeat(64)}`;
      const sourceIdentity = {
        runId: `source-run-fence-${mode}`,
        normalizedSessionId: current.session.normalizedSessionId!,
        runnerInstanceId: "staged-fence-runner-id",
        environmentLeaseId: "staged-lease",
        turnId: `turn_source_${randomUUID()}`,
        itemId: `item_source_${randomUUID()}`,
      };
      const targetIdentity = {
        ...sourceIdentity,
        runId: current.binding.runId,
        turnId: `turn_target_${randomUUID()}`,
        itemId: `item_target_${randomUUID()}`,
      };
      const root = await initializeScopedRunnerRoot(current, sourceIdentity.runnerInstanceId);
      await mkdir(join(root, "codex-home", "skills"), { recursive: true });
      const controller = new DurablePrpControlPlane({
        stateDirectory: join(root, "control-plane"),
        identity: sourceIdentity,
        expectedRunnerVersion: runnerVersion,
        expectedRunnerDigest: runnerDigest,
      });
      controller.stageRunAttachment(targetIdentity, {
        provider: { kind: "codex", instructions: "prepared attachment grant" },
      });
      await controller.stop();

      const controlPath = join(root, "control-plane", "control-plane-state.json");
      const savedControl = JSON.parse(await readFile(controlPath, "utf8")) as Record<string, unknown> & {
        stagedRunAttachment: { templateDigest: string };
        commands?: Array<Record<string, unknown>>;
      };
      const suspendCommandId = "cmd_suspend_reconcile_1";
      savedControl.commands = [
        {
          schema: "paperclip.prp.command.v3",
          commandId: suspendCommandId,
          controllerSeq: 1,
          type: "runner.suspend",
          payload: {},
          status: "completed",
          issuedAt: "2026-12-11T16:20:00.000Z",
          result: { commandId: suspendCommandId, controllerSeq: 1, commandType: "runner.suspend", status: "completed", result: {} },
        },
        ...(mode === "ready_interrupted_cleanup_stop"
          ? [{
              schema: "paperclip.prp.command.v3",
              commandId: "cmd_cleanup_stop_1",
              controllerSeq: 2,
              type: "turn.stop",
              payload: {},
              status: "pending",
              issuedAt: "2026-12-11T16:26:00.000Z",
              result: null,
            }]
          : []),
        {
          schema: "paperclip.prp.command.v3",
          commandId: "command_resume_probe_attempt1",
          controllerSeq: mode === "ready_interrupted_cleanup_stop" ? 3 : 2,
          type: "session.open",
          payload: {},
          status: "pending",
          issuedAt: "2026-12-11T16:26:00.000Z",
          result: null,
        },
      ];
      await writeFile(controlPath, JSON.stringify(savedControl));

      const restore = vi.spyOn(runnerCheckpoint, "restoreNativeRunnerCheckpoint").mockResolvedValue(null);
      const header = vi.spyOn(runnerCheckpoint, "loadNativeRunnerCheckpointHeader").mockResolvedValue("staged header");
      const verify = vi.spyOn(stagedAttachmentRecovery, "resolveNativeStagedAttachmentRecovery").mockResolvedValue({
        currentExecution: structuredClone(current),
        sourceIdentity,
        targetIdentity,
        protocolIdentity: sourceIdentity,
        phase: "staged",
        templateDigest: savedControl.stagedRunAttachment.templateDigest,
        runnerVersion,
        runnerDigest,
      } as never);
      onTestFinished(() => {
        restore.mockRestore();
        header.mockRestore();
        verify.mockRestore();
      });

      const fence = {
        commandId: suspendCommandId,
        controllerSeq: 1,
        commandType: "runner.suspend",
        lifecycle: "suspended",
      };
      const sourceRunnerState = {
        ...durableRunnerState(sourceIdentity, mode === "ready_interrupted_cleanup_stop" ? "ready" : "suspended"),
        lastControllerCommandSeq: mode === "ready_interrupted_cleanup_stop" ? 2 : 1,
        outbox: [],
        processedCommands: {
          [suspendCommandId]: {
            commandId: suspendCommandId,
            controllerSeq: 1,
            commandType: "runner.suspend",
            status: "completed",
          },
          ...(mode === "ready_interrupted_cleanup_stop"
            ? {
                cmd_cleanup_stop_1: {
                  commandId: "cmd_cleanup_stop_1",
                  controllerSeq: 2,
                  commandType: "turn.stop",
                  status: "pending",
                },
              }
            : {}),
        },
        pendingTerminalDelivery: mode === "pendingTerminalDelivery" ? fence : null,
        pendingProviderCleanup: mode !== "pendingTerminalDelivery" ? fence : null,
      };
      const providerState = {
        schema: "paperclip.runner.codex-provider-state.v1",
        lifecycle: "session_open",
        threadId: "thread-launcher-id",
        providerSessionId: null,
        activeProviderTurnId: null,
        config: { provider: "codex", driver: "codex_app_server" },
      };
      let launchedNonce = "";
      let launchedRunnerId = "";
      const execute = vi.fn(async (request: { args: string[] }) => {
        const script = request.args[1] ?? "";
        if (request.args[2] === "paperclip-runner-launch") {
          launchedNonce = request.args[4] ?? "";
          launchedRunnerId = request.args[5] ?? "";
          return { exitCode: 0, timedOut: false, stderr: "", stdout: "" };
        }
        if (request.args[2] === "paperclip-runner-process-identity") {
          return {
            exitCode: 0,
            timedOut: false,
            stderr: "",
            stdout: `${launchedNonce}\n930\n2026-09-19T10:00:00.000Z\n${launchedRunnerId}\nlinux:abcd-1234:100\n`,
          };
        }
        if (request.args[2] === "paperclip-runner-recovery-check" || request.args[2] === "paperclip-runner-monitor") {
          return { exitCode: 45, timedOut: false, stderr: "", stdout: "" };
        }
        return {
          exitCode: 0,
          timedOut: false,
          stderr: "",
          stdout: request.args[0] === "--build-metadata"
            ? JSON.stringify({
                schema: "paperclip-runner/runnerd-build-metadata/v1",
                binaryName: "paperclip-runnerd",
                packageName: "@paperclipai/paperclip-runner",
                binaryContractVersion: 2,
                durableSessionCapabilities: ["unlimited_runtime", "connection_lease_renewal"],
                prpTransportModes: ["listen_ws"],
              })
            : request.args[0] === "--version"
              ? "codex-cli 0.177.4"
            : script.includes("base64") && script.includes("runner-state.json")
              ? Buffer.from(JSON.stringify(sourceRunnerState)).toString("base64")
            : script.includes("base64")
              ? Buffer.from(JSON.stringify(providerState)).toString("base64")
              : script.includes("cat --")
                ? `nonce\n929\n2026-09-19T10:00:00.000Z\n${sourceIdentity.runnerInstanceId}\nlinux:abcd-1234:100\n`
                : "",
        };
      });

      state.createBackend.mockClear();
      state.createTransport.mockClear();
      state.createBackend.mockReturnValueOnce({
        kind: "test",
        openSession: vi.fn(),
        descriptor: () => ({ name: "staged-fence-launcher" }),
      } as never);

      await createRunnerdBackend({
        db: leaseDb(current),
        execution: current,
        runnerInstanceId: sourceIdentity.runnerInstanceId,
        runnerIngressAuthorized: true,
        controllerPersistence: { bootId: "successor", runnerArtifact: { version: runnerVersion, digest: runnerDigest } },
        runnerExecutionTarget: {
          kind: "remote",
          transport: "sandbox",
          remoteCwd: "/workspace",
          environmentId: "environment",
          leaseId: sourceIdentity.environmentLeaseId,
          providerKey: "daytona",
          runner: { execute, syncIn: vi.fn(async () => undefined),
            // Fork seam: the provider state is read through sync-out as a file (readRemoteRunnerProviderState).
            syncOut: vi.fn(async (operations: Array<{ files: Array<{ targetPath: string }> }>) => {
              for (const operation of operations) for (const file of operation.files) {
                await mkdir(dirname(file.targetPath), { recursive: true });
                await writeFile(file.targetPath, JSON.stringify(providerState));
              }
            }) },
          effectiveCapabilities: { runnerWebSocketIngress: true },
          sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId: "sandbox" },
        } as never,
        restartRecovery: {
          kind: "reattach_remote_runner",
          runId: current.binding.runId,
          leaseOwner: "controller",
          controllerGeneration: 3,
          providerAttempt: 3,
          restartKind: "hard",
          recoveryRequestId: null,
          remote: { providerLeaseId: "sandbox", remoteCwd: "/workspace" },
        },
      });

      state.createBackend.mock.calls.at(-1)![1].codexTransportFactory!();
      const transportOptions = state.createTransport.mock.calls.at(-1)![0] as RunnerTransportOptions & {
        prepareExternalRunnerState?: () => Promise<void>;
        runnerProcessLauncher?: (spec: unknown) => { completion: Promise<unknown> };
      };
      await transportOptions.prepareExternalRunnerState?.();
      const receipt = launchReceipt(execute);
      const handle = transportOptions.runnerProcessLauncher!({
        command: "paperclip-runnerd",
        args: ["--runner-id", targetIdentity.runnerInstanceId],
        cwd: "/workspace",
        environment: {},
      });
      await handle.completion;
      expect(receipt).toHaveBeenCalledTimes(1);
      expect(launchedRunnerId).toBe(targetIdentity.runnerInstanceId);
    },
  );

  // Fork copy of upstream's fixture and the one case upstream's version of which differs by fork seam.
  describe("remoteWarmRecovery with settled exited sandbox runner", () => {
    const createWarmExitedFixture = (
      initialRunnerState: Record<string, unknown>,
      options: { afterCreateState?: Record<string, unknown>; revalidateImpl?: () => Promise<void> } = {},
    ) => {
      const previous = scopedNativeExecution("warm-settled-exit");
      const current = {
        ...previous,
        binding: { ...previous.binding, runId: "run-warm-settled-exit-next" },
      };
      const identity = {
        runnerInstanceId: "runner-warm-settled",
        environmentLeaseId: "lease-warm-settled",
        runId: previous.binding.runId,
        normalizedSessionId: previous.session.normalizedSessionId!,
        turnId: "turn-warm-prior",
        itemId: "item-warm-prior",
      };
      let exitedChecked = false;
      let runnerState = { ...identity, ...initialRunnerState };
      const execute = vi.fn(async (request: { args: string[] }) => {
        const script = request.args[1] ?? "";
        if (request.args[0] === "--build-metadata") {
          return {
            exitCode: 0,
            timedOut: false,
            stderr: "",
            stdout: JSON.stringify({
              schema: "paperclip-runner/runnerd-build-metadata/v1",
              binaryName: "paperclip-runnerd",
              packageName: "@paperclipai/paperclip-runner",
              binaryContractVersion: 2,
              durableSessionCapabilities: ["unlimited_runtime", "connection_lease_renewal"],
              prpTransportModes: ["listen_ws"],
            }),
          };
        }
        if (request.args[0] === "--version") {
          return { exitCode: 0, timedOut: false, stderr: "", stdout: "codex-cli 0.177.4" };
        }
        if (request.args[2] === "paperclip-runner-recovery-identity" || script.includes("cat --")) {
          return {
            exitCode: 0,
            timedOut: false,
            stderr: "",
            stdout: `nonce\n1806\n2026-11-13T08:30:36.187Z\n${identity.runnerInstanceId}\nlinux:abcd-1234:100\n`,
          };
        }
        if (request.args[2] === "paperclip-runner-recovery-check") {
          exitedChecked = true;
          return { exitCode: 45, timedOut: false, stderr: "", stdout: "" };
        }
        if (script.includes("base64")) {
          const activeState = exitedChecked && options.afterCreateState
            ? { ...identity, ...options.afterCreateState }
            : runnerState;
          return {
            exitCode: 0,
            timedOut: false,
            stderr: "",
            stdout: Buffer.from(JSON.stringify(activeState)).toString("base64"),
          };
        }
        return { exitCode: 0, timedOut: false, stderr: "", stdout: "" };
      });
      const revalidate = vi.fn(options.revalidateImpl ?? (async () => undefined));
      const syncIn = vi.fn(async () => undefined);
      const logs: string[] = [];
      const invokeCreateBackend = () => createRunnerdBackend({
        db: leaseDb(current),
        execution: current,
        runnerInstanceId: identity.runnerInstanceId,
        runnerIngressAuthorized: true,
        onLog: async (_stream, chunk) => { logs.push(chunk); },
        remoteWarmRecovery: {
          identity,
          reuseProcess: true,
          previousExecution: previous,
          checkpoint: {} as never,
          remote: { providerLeaseId: "retained-sandbox", remoteCwd: "/workspace" },
          revalidate,
        },
        runnerExecutionTarget: {
          kind: "remote",
          transport: "sandbox",
          remoteCwd: "/workspace",
          environmentId: "environment",
          leaseId: identity.environmentLeaseId,
          providerKey: "daytona",
          effectiveCapabilities: { runnerWebSocketIngress: true },
          sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId: "retained-sandbox" },
          runner: { execute, syncIn },
        } as never,
      });
      return {
        identity,
        execute,
        revalidate,
        logs,
        setRunnerStateForPrepare: (next: Record<string, unknown>) => {
          runnerState = { ...identity, ...next };
        },
        invokeCreateBackend,
      };
    };

    // Fork copy of upstream's "relaunches warm runner when exited sandbox runner state is suspended and settled" case.
    // Fork a627e247: a settled SUSPENDED box with this identity leaves live adoption for the same-session cold restore, so
    // the exited-runner relaunch is not taken (upstream relaunches it).
    it("cold-restores, and does not relaunch, a warm runner whose exited sandbox runner state is suspended and settled", async () => {
      state.createBackend.mockClear();
      state.createTransport.mockClear();
      const fixture = createWarmExitedFixture({ lifecycle: "suspended", outbox: [], pendingTerminalDelivery: null, pendingProviderCleanup: null, warmTransition: null });
      await expect(fixture.invokeCreateBackend()).rejects.toMatchObject({ name: "RemoteWarmRunnerSuspendedError" });
      expect(fixture.logs.some(line => line.includes("Starting a new warm runner"))).toBe(false);
    });
  });

});
