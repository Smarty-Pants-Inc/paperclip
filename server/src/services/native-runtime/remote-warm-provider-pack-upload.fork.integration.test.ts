import { setHostProcessRestriction } from "@paperclipai/adapter-utils/host-process-policy";
import type { NativeSession } from "../../vendor/paperclip-runner/index.js";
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
import { pluginTaskResumeRefused, type PluginTaskResumeRefusal } from "../plugin-task-resume.js";
import {
  NATIVE_STAGED_ATTACHMENT_CHECKS,
  NATIVE_STAGED_ATTACHMENT_REFUSALS,
  nativeStagedAttachmentRefusal,
  type NativeStagedAttachmentRefusal,
} from "./native-staged-attachment-diagnostics.js";
import * as pluginTaskRuntime from "./plugin-runner-task.js";
import * as completionFeedback from "./native-completion-feedback.js";
import { environmentTaskOperationSchema } from "@paperclipai/plugin-sdk";
import { trace } from "@opentelemetry/api";
import { InMemorySpanExporter, SimpleSpanProcessor, TracerProvider } from "@opentelemetry/sdk-trace";
import { configuredEnvironment, configuredEnvironmentProjection } from "../../vendor/paperclip-runner/index.js";
import { afterEach, beforeEach, describe, expect, it, onTestFinished, vi } from "vitest";
import { beginRunStartupStages, finishRunStartupStages, getRunStartupStage } from "../run-startup-stage.js";
import { TOOL_CALL_LOOP_REFUSAL_LIMIT, ToolCallLoopError, toolCallLoopContinuationKey } from "./repeated-tool-failure-guard.js";
import { enableReattachPhase, isReattachPhaseActive, joinReattachPhase, onReattachPhaseEnd, resetReattachPhaseForTests, type ReattachPhaseSummary } from "../heartbeat/run-admission.js";
import { createSystemRecovery, failSystemRecovery, reserveSystemRecoveryAttempt, SystemRecoveryFailure } from "../system-recovery-state.js";
import { registerRunStartHandover } from "../run-start-handover.js";
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { once } from "node:events";
import { PgDialect } from "drizzle-orm/pg-core";
import type { SQL } from "drizzle-orm";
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
import {
  activityLog,
  budgetReservations,
  heartbeatRuns,
  environmentLeases,
  executionWorkspaces,
  heartbeatRunEvents,
  issueThreadInteractions,
  issues,
  nativeRunFinalizations,
  nativeRunResults,
  type Db,
} from "@paperclipai/db";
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
import { LocalRuntimeApiListenerClosedError } from "../../runtime-api.js";
import {
  NativeFinalizationMissingError,
  NativeSessionCleanupQuarantinedError,
  NativeSessionCloseUnrecoverableError,
  NativeProviderSideEffectPendingError,
  NativeProviderStateIncompatibleError,
  NativeProviderTerminalFailure,
  NativeGovernedWaitSettlementPendingError,
  NativeSessionProtocolIntegrityError,
} from "../../vendor/paperclip-runner/index.js";
import { continuesAutomatically, isRestartClassFailureCode } from "../continuation-cause.js";
import * as issueServiceModule from "../issues.js";
import * as runEventWriter from "../heartbeat-run-events.js";
import { NativePermissionDeclinedError } from "./native-permission-decline.js";
import { NativeExecutionContext } from "./native-execution-context.js";
import { resolvePaperclipRunnerNativeProviderInput } from "./provider-profile.js";
import {
  createNativeHarnessBackupStamp,
  verifyNativeHarnessBackupStamp,
} from "./native-harness-backup-stamp.js";
import * as liveApps from "./live-assigned-mcp-tools.js";
import { LIVE_APP_CONTRACT } from "./app-tool-contract.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import { prepareIsolatedCodexHome } from "../../vendor/paperclip-runner/testing.js";
import {
  LEGACY_V21_LOCAL_CODEX_TOOL_CONTRACT_FINGERPRINT,
  LEGACY_V21_REMOTE_CODEX_TOOL_CONTRACT_FINGERPRINT,
  nativeToolContractFingerprintForTarget,
} from "./native-session-resume.js";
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
  return { ...actual, readFileSync: vi.fn(actual.readFileSync) };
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

const usageDelivery = vi.hoisted(() => ({
  continuationCapture: vi.fn(async (_event: unknown) => undefined),
  createContinuation: vi.fn(async (_db: unknown, _input: unknown) => ({ capture: usageDelivery.continuationCapture })),
}));
vi.mock("./native-usage-delivery.js", () => ({
  createNativeUsageDelivery: vi.fn(async () => ({ capture: async () => undefined })),
  createNativeUsageContinuationDelivery: usageDelivery.createContinuation,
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
  return {
    ...original,
    QUALIFIED_ACPX_PROFILES: profiles,
    bundledRemoteProviderPackManifestPath: vi.fn((moduleUrl?: string, target?: "linux-x64" | "linux-arm64") => state.bundledPackManifestPath ?? original.bundledRemoteProviderPackManifestPath(moduleUrl, target)),
    bundledRemoteRunnerBinary: () => state.bundledRunnerBinary ?? original.bundledRemoteRunnerBinary(),
    createNativeSessionBackend: state.createBackend,
    createRunnerdCodexTransport: state.createTransport,
    executeNativeSession: state.execute,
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
    async prepareDirectTools() {}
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

    async recover(_call: unknown) {
      return null;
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
  verifyStoppedNativeSessionForReplacement,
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
  retryTransientRemoteCheckpointRead,
  verifyNativeHarnessBackup,
  verifyNativeHarnessBackupStreamed,
  shouldRestoreNativeHarnessBackupIntoSandbox,
  remoteProviderStateNeverOpened,
  providerSessionReplaceableAfterStateLoss,
  NATIVE_HARNESS_STATE_MISMATCH,
  restoreRemoteSuspendedRunnerCheckpoint,
} from "./native-session-executor.js";
import { onNativeRunnerEvidence } from "./native-runner-evidence-signal.js";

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

describe("remote warm continuation without a staged provider pack uploads the admitted server pack", () => {
  function buildPackManifest(revision: string, digestChar = revision[0]!) {
    const digest = "sha256:" + digestChar.repeat(64);
    const artifacts = Object.fromEntries(Object.entries({
      grokLauncher: "dist/providers/grok/launcher.cjs", nodeCommand: "node_modules/node/bin/node",
      productionLock: "pnpm-lock.yaml", opencodeCommand: "node_modules/.bin/opencode",
      opencodeExecutable: "node_modules/opencode-ai/bin/opencode.exe",
      opencodeProxy: "dist/cli/opencode-app-server-proxy.cjs", acpxSidecar: "dist/cli/acpx-runtime-sidecar.cjs",
    }).map(([key, path]) => [key, { path, sha256: digest }])) as Record<"grokLauncher" | "nodeCommand" | "productionLock" | "opencodeCommand" | "opencodeExecutable" | "opencodeProxy" | "acpxSidecar", { path: string; sha256: string }>;
    const payload = {
      compatibility: { opencode: 1, acpx: 1 }, contractDigest: digest,
      target: { platform: "linux", architecture: "x64" }, runnerSourceRevision: revision[0]!.repeat(40),
      pins: { nodeMinimum: "24.11.0", codex: QUALIFIED_ACPX_PROFILES.codex.agentRuntimeVersion,
        opencode: "1.18.34", acpx: "0.22.0", grok: QUALIFIED_ACPX_PROFILES.grok.agentRuntimeVersion,
        claudeAcp: QUALIFIED_ACPX_PROFILES.claude.agentServerVersion, codexAcp: QUALIFIED_ACPX_PROFILES.codex.agentServerVersion },
      acpxProfileDigests: Object.fromEntries(["grok", "claude", "codex"].map(agent =>
        [agent, QUALIFIED_ACPX_PROFILES[agent as "grok" | "claude" | "codex"].commandDigest])),
      distDigest: digest, artifacts,
      bridgeDigest: "sha256:" + createHash("sha256").update(artifacts.opencodeProxy!.sha256 + "\n" + digest + "\n" + digest).digest("hex"),
    };
    return {
      schema: "paperclip-runner/remote-provider-pack/v1",
      payload,
      digest: "sha256:" + createHash("sha256").update(canonicalProviderPackJson(payload)).digest("hex"),
    };
  }

  /** Builds a real pack tree whose provider-pack.json matches every byte on disk. */
  async function materializeProviderPack(rootDir: string, revision: string) {
    const sha = (value: string | Buffer) => `sha256:${createHash("sha256").update(value).digest("hex")}`;
    const contents: Record<string, string> = {
      "dist/providers/grok/launcher.cjs": "grok launcher\n",
      "dist/cli/opencode-app-server-proxy.cjs": "opencode proxy\n",
      "dist/cli/acpx-runtime-sidecar.cjs": "acpx sidecar\n",
      "pnpm-lock.yaml": "lockfileVersion: '9.0'\n",
      "node_modules/node/bin/node": `#!/bin/sh\nexec '${process.execPath}' "$@"\n`,
      "node_modules/.bin/opencode": "#!/bin/sh\necho 1.18.34\n",
      "node_modules/opencode-ai/bin/opencode.exe": "opencode executable\n",
      "node_modules/opencode-ai/package.json": JSON.stringify({ version: "1.18.34" }),
      "node_modules/acpx/package.json": JSON.stringify({ version: "0.22.0" }),
      "node_modules/@agentclientprotocol/claude-agent-acp/package.json": JSON.stringify({ version: "0.73.0" }),
      "node_modules/@agentclientprotocol/codex-acp/package.json": JSON.stringify({ version: "1.6.2" }),
    };
    for (const [relativePath, content] of Object.entries(contents)) {
      const absolutePath = join(rootDir, relativePath);
      await mkdir(dirname(absolutePath), { recursive: true });
      await writeFile(absolutePath, content);
    }
    await chmod(join(rootDir, "node_modules/node/bin/node"), 0o755);
    await chmod(join(rootDir, "node_modules/.bin/opencode"), 0o755);
    const artifactPaths = {
      grokLauncher: "dist/providers/grok/launcher.cjs", nodeCommand: "node_modules/node/bin/node",
      productionLock: "pnpm-lock.yaml", opencodeCommand: "node_modules/.bin/opencode",
      opencodeExecutable: "node_modules/opencode-ai/bin/opencode.exe",
      opencodeProxy: "dist/cli/opencode-app-server-proxy.cjs", acpxSidecar: "dist/cli/acpx-runtime-sidecar.cjs",
    } as const;
    const artifacts = Object.fromEntries(Object.entries(artifactPaths).map(([name, path]) => [name, { path, sha256: sha(contents[path]!) }])) as Record<keyof typeof artifactPaths, { path: string; sha256: string }>;
    const distDigest = sha256DirectoryTree(join(rootDir, "dist"));
    const payload = {
      compatibility: { opencode: 1, acpx: 1 },
      contractDigest: sha(`contract:${revision}`),
      target: { platform: "linux", architecture: "x64" },
      runnerSourceRevision: revision.repeat(40).slice(0, 40),
      pins: {
        nodeMinimum: "24.11.0", codex: QUALIFIED_ACPX_PROFILES.codex.agentRuntimeVersion,
        opencode: "1.18.34", acpx: "0.22.0", grok: QUALIFIED_ACPX_PROFILES.grok.agentRuntimeVersion,
        claudeAcp: QUALIFIED_ACPX_PROFILES.claude.agentServerVersion,
        codexAcp: QUALIFIED_ACPX_PROFILES.codex.agentServerVersion,
      },
      acpxProfileDigests: Object.fromEntries(["grok", "claude", "codex"].map(agent =>
        [agent, QUALIFIED_ACPX_PROFILES[agent as "grok" | "claude" | "codex"].commandDigest])),
      distDigest,
      artifacts,
      bridgeDigest: `sha256:${createHash("sha256").update(artifacts.opencodeProxy.sha256).update("\n")
        .update(artifacts.acpxSidecar.sha256).update("\n").update(distDigest).digest("hex")}`,
    };
    const manifest = {
      schema: "paperclip-runner/remote-provider-pack/v1",
      payload,
      digest: `sha256:${createHash("sha256").update(canonicalProviderPackJson(payload)).digest("hex")}`,
    };
    await writeFile(join(rootDir, "provider-pack.json"), JSON.stringify(manifest, null, 2));
    return { root: rootDir, manifest } as const;
  }

  function leaseDb(boundExecution: NativeExecutionInputV1): Db {
    const rowsFor = (table: unknown) => {
      if (table === heartbeatRuns) {
        return [{
          id: boundExecution.binding.runId, agentId: boundExecution.binding.agentId,
          companyId: boundExecution.binding.companyId, nativeIssueId: boundExecution.binding.issueId,
          nativeSessionId: boundExecution.session.normalizedSessionId ?? `session-${boundExecution.binding.runId}`,
          runnerInstanceId: "runner", completionContractId: boundExecution.completionContract.id,
          completionContractSha256: boundExecution.completionContract.sha256, resultJson: {},
          runnerProfileJson: {}, runtimeMode: "native", status: "running",
        }];
      }
      if (table === issues) {
        return [{
          id: boundExecution.binding.issueId, companyId: boundExecution.binding.companyId,
          assigneeAgentId: boundExecution.binding.agentId, status: "in_progress",
          executionRunId: boundExecution.binding.runId, checkoutRunId: null,
        }];
      }
      if (table === nativeRunFinalizations) {
        return [{ runId: boundExecution.binding.runId, companyId: boundExecution.binding.companyId,
          issueId: boundExecution.binding.issueId, phase: "observed", attempt: 0, leaseOwner: null,
          leaseExpiresAt: null, resultId: null }];
      }
      if (table === budgetReservations) return [{ id: "held-reservation" }];
      return [];
    };
    const select = () => ({
      from: (table: unknown) => {
        const rows = rowsFor(table);
        const query = {
          then: Promise.resolve(rows).then.bind(Promise.resolve(rows)),
          leftJoin: () => query, where: () => query, orderBy: () => query, for: () => query, limit: () => query,
          innerJoin: () => query,
        };
        return query;
      },
    });
    const update = () => ({
      set: () => ({ where: () => {
        const result = Promise.resolve([]) as Promise<unknown[]> & { returning: () => Promise<Array<{ runId: string }>> };
        result.returning = () => Promise.resolve([{ runId: boundExecution.binding.runId, nextEventSeq: 2 }]);
        return result;
      } }),
    });
    const insert = (table: unknown) => ({
      values: (values: Record<string, unknown>) => {
        const query = {
          returning: async () => [values],
          onConflictDoUpdate: () => query,
          onConflictDoNothing: () => query,
          then: Promise.resolve([values]).then.bind(Promise.resolve([values])),
        };
        return query;
      },
    });
    const tx = { insert, select, update, execute: async () => [] };
    return {
      insert, select, update,
      transaction: async (operation: (transaction: Db) => Promise<unknown>) => operation(tx as unknown as Db),
    } as unknown as Db;
  }

  const baseExecution = {
    schema: "paperclip.native-execution-input.v1",
    provider: { kind: "opencode", model: null },
    binding: { companyId: "company", runId: "run-base", issueId: "issue", agentId: "agent", executionWorkspaceId: "workspace" },
    task: { identifier: "PAP-NATIVE", title: "Warm continuation pack", description: null, prompt: "Continue.", workMode: "standard" },
    workspace: { cwd: "/tmp/warm-pack-test", repoUrl: null, repoRef: null, branchName: null },
    session: { normalizedSessionId: "session-base", driverKind: "opencode_server", protocolVersion: 1,
      lifecyclePolicy: { mode: "warm", idleTimeoutMs: 300_000 } },
    completionContract: { id: "contract", sha256: "sha", schemaVersion: "paperclip.completion-contract.v1",
      contract: { revision: "1", objective: "Continue.", criteria: [{ id: "objective", requirement: "Continue." }] } },
    interactionResponses: [], credentialBindings: [],
  } as unknown as NativeExecutionInputV1;

  type WarmFixture = Awaited<ReturnType<typeof setupWarmFixture>>;
  async function setupWarmFixture(options: {
    sourceRevision: string;
    imageRevision: string;
    stagedRevision?: string | null;
    corruptUpload?: boolean;
  }) {
    const root = await mkdtemp(join(tmpdir(), "paperclip-warm-pack-upload-"));
    onTestFinished(async () => {
      state.bundledPackManifestPath = null;
      state.bundledRunnerBinary = null;
      await rm(root, { recursive: true, force: true });
    });
    const sourcePack = await materializeProviderPack(join(root, "source-pack"), options.sourceRevision);
    const imagePack = await materializeProviderPack(join(root, "image-pack"), options.imageRevision);
    const remoteRoot = join(root, "remote-workspace");
    const workspacePackRoot = join(remoteRoot, ".paperclip-runtime", "paperclip-runner", "provider-pack");
    await mkdir(remoteRoot, { recursive: true });
    if (options.stagedRevision) {
      const stagedPack = await materializeProviderPack(join(root, "staged-pack"), options.stagedRevision);
      await mkdir(dirname(workspacePackRoot), { recursive: true });
      await cp(stagedPack.root, workspacePackRoot, { recursive: true });
    }
    state.bundledPackManifestPath = join(sourcePack.root, "provider-pack.json");
    state.bundledRunnerBinary = join(root, "linux-paperclip-runnerd");
    const daemon = Buffer.alloc(64);
    daemon.set([0x7f, 0x45, 0x4c, 0x46, 2, 1]);
    daemon.writeUInt16LE(62, 18);
    await writeFile(state.bundledRunnerBinary, daemon);
    state.resolveRemoteRunnerBinary.mockResolvedValue(state.bundledRunnerBinary);
    state.resolveRunnerBinary.mockReturnValue(state.bundledRunnerBinary);

    const warmExecution = {
      ...baseExecution,
      schema: "paperclip.native-execution-input.v5" as const,
      executionMode: "default" as const,
      planningContext: null,
      runtimeContext: nativeRuntimeContextFixture(),
      provider: { kind: "acpx" as const, agent: "claude" as const, model: "claude-sonnet-4-6", permissionMode: "approve-all" as const, profile: (() => { const { permissionPolicy: _permissionPolicy, ...profile } = QUALIFIED_ACPX_PROFILES.claude; return profile; })() },
      binding: { ...baseExecution.binding, runId: `run-warm-${randomUUID()}` },
      workspace: { ...baseExecution.workspace, cwd: root },
      session: { ...baseExecution.session, normalizedSessionId: `warm-${randomUUID()}`, driverKind: "acpx_runtime" as const },
    } as unknown as NativeExecutionInputV1;
    const priorRunId = `prior-warm-${randomUUID()}`;
    const priorExecution = { ...warmExecution, binding: { ...warmExecution.binding, runId: priorRunId } };
    parseNativeExecutionInput(priorExecution);
    const identity = {
      runId: priorRunId, normalizedSessionId: warmExecution.session.normalizedSessionId!,
      runnerInstanceId: `runner-${randomUUID()}`, environmentLeaseId: "lease",
      turnId: `turn_${randomUUID()}`, itemId: `item_${randomUUID()}`,
    };
    const priorIdentity = { ...identity, runId: priorRunId };
    const syncIn = vi.fn(async (operations: Array<{ files: Array<{ sourcePath?: string; targetPath: string; kind: string }> }>) => {
      for (const operation of operations) {
        for (const file of operation.files) {
          if (file.kind !== "directory" || file.targetPath !== workspacePackRoot || !file.sourcePath) continue;
          await rm(file.targetPath, { recursive: true, force: true });
          await mkdir(dirname(file.targetPath), { recursive: true });
          await cp(file.sourcePath, file.targetPath, { recursive: true });
          if (options.corruptUpload) await writeFile(join(file.targetPath, "provider-pack.json"), "{not-json");
        }
      }
    });
    const syncOut = vi.fn(async () => undefined);
    const execute = vi.fn(async (request: { command: string; args?: string[]; cwd?: string }) => {
      const args = request.args ?? [];
      if (args[2] === "paperclip-runner-recovery-check") {
        return { exitCode: 0, timedOut: false, signal: null, stdout: "", stderr: "" };
      }
      if (args[0] === "--build-metadata") {
        return {
          exitCode: 0, timedOut: false, signal: null, stderr: "",
          stdout: JSON.stringify({
            schema: "paperclip-runner/runnerd-build-metadata/v1", binaryName: "paperclip-runnerd",
            packageName: "@paperclipai/paperclip-runner", binaryContractVersion: 2,
            durableSessionCapabilities: ["unlimited_runtime", "connection_lease_renewal"],
            prpTransportModes: ["listen_ws"],
            providerPacks: [
              { root: workspacePackRoot, manifest: null, immutable: false },
              { root: "/opt/paperclip-runner/provider-pack", manifest: imagePack.manifest, immutable: true },
            ],
          }),
        };
      }
      if (request.command.startsWith(workspacePackRoot + "/")) {
        const result = spawnSync(request.command, args, {
          cwd: request.cwd && existsSync(request.cwd) ? request.cwd : remoteRoot,
          encoding: "utf8",
        });
        if (result.error) {
          return { exitCode: 127, timedOut: false, signal: null, stdout: "", stderr: `env: '${request.command}': No such file or directory\n` };
        }
        return { exitCode: result.status ?? 1, timedOut: false, signal: null, stdout: result.stdout ?? "", stderr: result.stderr ?? "" };
      }
      if (args[1]?.startsWith("const os=require")) {
        return { exitCode: 0, timedOut: false, signal: null, stderr: "", stdout: JSON.stringify({ home: "/home/runtime-account", uid: 1000 }) };
      }
      if (args[1]?.includes("cat --")) {
        return {
          exitCode: 0, timedOut: false, signal: null, stderr: "",
          stdout: `nonce\n123\n2026-09-19T10:00:00.000Z\n${priorIdentity.runnerInstanceId}\nlinux:abcd-1234:100\n`,
        };
      }
      if (args[1]?.includes("base64")) {
        return {
          exitCode: 0, timedOut: false, signal: null, stderr: "",
          stdout: Buffer.from(JSON.stringify({
            ...priorIdentity, lifecycle: "ready", activeTurnId: null, outbox: [],
            pendingTerminalDelivery: null, pendingProviderCleanup: null, warmTransition: null,
          })).toString("base64"),
        };
      }
      if (request.command === "sh" && typeof args[1] === "string" && (args[1].includes("rm -rf --") || (args[1].includes("test ! -L") && args[1].includes("test -d")) || args[1].includes("for candidate in"))) {
        const result = spawnSync("sh", args, { cwd: remoteRoot, encoding: "utf8" });
        return { exitCode: result.status ?? 1, timedOut: false, signal: null, stdout: result.stdout ?? "", stderr: result.stderr ?? "" };
      }
      return { exitCode: 0, timedOut: false, signal: null, stderr: "", stdout: "" };
    });
    const scopedSetup = await createRunnerdBackend({
      db: leaseDb(warmExecution), execution: warmExecution, runnerInstanceId: identity.runnerInstanceId,
    });
    void scopedSetup;
    state.createBackend.mock.calls.at(-1)![1].codexTransportFactory!();
    const scopedRoot = state.createTransport.mock.calls.at(-1)![0].stateDirectory!;
    await mkdir(join(scopedRoot, "control-plane"), { recursive: true });
    await writeFile(join(scopedRoot, "control-plane", "control-plane-state.json"), JSON.stringify({
      schema: "paperclip.runner.durable.control-plane-state.v1", identity: priorIdentity,
      commands: [{ status: "completed" }],
      committedEvents: [{ eventType: "run.terminal", envelope: priorIdentity }],
    }));
    await mkdir(join(scopedRoot, "runner"), { recursive: true });
    await writeFile(join(scopedRoot, "runner", "runner-state.json"), JSON.stringify({
      schema: "paperclip.runner.durable.state.v1", ...priorIdentity, lifecycle: "suspended",
    }));
    const environmentId = `env-${randomUUID()}`;
    const leaseId = `lease-${randomUUID()}`;
    const providerLeaseId = `sandbox-${randomUUID()}`;
    const warmBaseDb = leaseDb(warmExecution);
    const warmDb = new Proxy(warmBaseDb, {
      get(target, key, receiver) {
        if (key !== "select") return Reflect.get(target, key, receiver);
        return (fields?: Record<string, unknown>) => {
          if (fields?.status === heartbeatRuns.status && fields?.runnerProfileJson === heartbeatRuns.runnerProfileJson) {
            const result = Promise.resolve([{ status: "succeeded", runnerProfileJson: { nativeExecutionInput: priorExecution } }]);
            const query = { then: result.then.bind(result), where: () => query, limit: () => query };
            return { from: () => query };
          }
          return target.select(fields as never);
        };
      },
    });
    const recoveryInput: Parameters<typeof createRunnerdBackend>[0] = {
      db: warmDb,
      execution: warmExecution,
      runnerInstanceId: identity.runnerInstanceId,
      runnerIngressAuthorized: true,
      runnerRemoteProviderPackPath: sourcePack.root,
      controllerPersistence: undefined,
      runnerExecutionTarget: {
        kind: "remote", transport: "sandbox", remoteCwd: remoteRoot,
        environmentId, leaseId, providerKey: "daytona",
        effectiveCapabilities: { runnerWebSocketIngress: true },
        runner: { execute, syncIn, syncOut },
        sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId },
      } as never,
      restartRecovery: undefined,
      remoteWarmRecovery: {
        identity: priorIdentity, reuseProcess: true, previousExecution: priorExecution,
        checkpoint: {} as never,
        remote: { providerLeaseId, remoteCwd: remoteRoot },
        revalidate: async () => undefined,
      },
    };
    state.createBackend.mockClear();
    state.createTransport.mockClear();
    const result = async () => {
      try {
        await createRunnerdBackend(recoveryInput);
        const factory = state.createBackend.mock.calls.at(-1)?.[1].codexTransportFactory;
        if (!factory) throw new Error("test fixture: no transport factory was created");
        factory();
        const options = state.createTransport.mock.calls.at(-1)?.[0] as RunnerTransportOptions & { providerPackAuthorityDigest?: string; providerPackRoot?: string };
        return { error: null as unknown, options };
      } catch (error) {
        return { error, options: null as (RunnerTransportOptions & { providerPackAuthorityDigest?: string; providerPackRoot?: string }) | null };
      }
    };
    return {
      root, remoteRoot, workspacePackRoot, sourcePack, imagePack, warmExecution, priorExecution, identity,
      execute, syncIn, syncOut, recoveryInput, result,
    };
  }

  it("uploads and verifies the admitted server pack on a warm continuation whose image pack differs and whose staged copy is gone", async () => {
    const fixture = await setupWarmFixture({ sourceRevision: "a", imageRevision: "b" });
    const outcome = await fixture.result();
    if (outcome.error) {
      // On the base tree the warm branch throws the installed pack's rejection
      // before trying the server-held pack, and nothing is uploaded.
      expect(fixture.syncIn.mock.calls.some(([operations]) => operations.some(operation =>
        operation.files.some(file => file.targetPath === fixture.workspacePackRoot)))).toBe(false);
    }
    expect(outcome.error).toBeNull();
    expect(outcome.options).toMatchObject({
      providerPackRoot: fixture.workspacePackRoot,
      providerPackAuthorityDigest: fixture.sourcePack.manifest.digest,
      prpIdentity: {
        normalizedSessionId: fixture.identity.normalizedSessionId,
        runId: fixture.identity.runId,
        runnerInstanceId: fixture.identity.runnerInstanceId,
      },
    });
    expect(fixture.syncIn.mock.calls.some(([operations]) => operations.some(operation =>
      operation.files.some(file => file.kind === "directory" && file.targetPath === fixture.workspacePackRoot && file.sourcePath === fixture.sourcePack.root))))
      .toBe(true);
    const uploaded = join(fixture.workspacePackRoot, "provider-pack.json");
    await expect(readFile(uploaded, "utf8")).resolves.toContain(fixture.sourcePack.manifest.digest);
  });

  it("keeps using an installed pack that is the admitted pack without uploading", async () => {
    const fixture = await setupWarmFixture({ sourceRevision: "a", imageRevision: "a" });
    const outcome = await fixture.result();
    expect(outcome.error).toBeNull();
    expect(outcome.options).toMatchObject({
      providerPackRoot: "/opt/paperclip-runner/provider-pack",
      providerPackAuthorityDigest: fixture.sourcePack.manifest.digest,
      prpIdentity: { normalizedSessionId: fixture.identity.normalizedSessionId },
    });
    expect(fixture.syncIn.mock.calls.some(([operations]) => operations.some(operation =>
      operation.files.some(file => file.targetPath === fixture.workspacePackRoot)))).toBe(false);
  });

  it("keeps using a valid workspace-staged pack without uploading", async () => {
    const fixture = await setupWarmFixture({ sourceRevision: "a", imageRevision: "b", stagedRevision: "a" });
    const outcome = await fixture.result();
    expect(outcome.error).toBeNull();
    expect(outcome.options).toMatchObject({
      providerPackRoot: fixture.workspacePackRoot,
      providerPackAuthorityDigest: fixture.sourcePack.manifest.digest,
      prpIdentity: { normalizedSessionId: fixture.identity.normalizedSessionId },
    });
    expect(fixture.syncIn.mock.calls.some(([operations]) => operations.some(operation =>
      operation.files.some(file => file.targetPath === fixture.workspacePackRoot)))).toBe(false);
  });

  it("fails with the same error as the cold path when the uploaded pack does not verify", async () => {
    const warmFixture = await setupWarmFixture({ sourceRevision: "a", imageRevision: "b", corruptUpload: true });
    const warm = await warmFixture.result();
    expect(warm.error).toBeInstanceOf(Error);
    const warmError = warm.error as Error & { failureCheck?: string };
    expect(warmError.message).toContain("runner_remote_provider_artifact_incompatible");
    expect(warmError.failureCheck).toBe("manifest_invalid");

    // The cold installer with the same source, target and corrupting transport
    // must refuse at the same verification step with the same error shape.
    const coldFixture = await setupWarmFixture({ sourceRevision: "a", imageRevision: "b", corruptUpload: true });
    const coldError = await prepareRemoteProviderPackOnTarget({
      target: {
        kind: "remote", transport: "sandbox", remoteCwd: coldFixture.remoteRoot,
        environmentId: "env-cold", leaseId: "lease-cold", providerKey: "daytona",
        runner: { execute: coldFixture.execute, syncIn: coldFixture.syncIn },
      } as never,
      runner: { execute: coldFixture.execute, syncIn: coldFixture.syncIn, syncOut: coldFixture.syncOut } as never,
      configuredProviderPackRoot: coldFixture.sourcePack.root,
      manifest: coldFixture.sourcePack.manifest,
      provider: "opencode",
    }).then(() => null, error => error);
    expect(coldError).toBeInstanceOf(Error);
    const cold = coldError as Error & { failureCheck?: string };
    expect(cold.failureCheck).toBe(warmError.failureCheck);
    expect(cold.message).toBe(warmError.message);
  });
});
