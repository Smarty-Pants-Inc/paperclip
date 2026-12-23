import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { Db } from "@paperclipai/db";
import { logger } from "../middleware/logger.js";
import * as workspaceRecovery from "../services/workspace-recovery.js";
import * as workspaceRecoveryWork from "../services/workspace-recovery-work.js";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const cloudRuntimeStartupMocks = vi.hoisted(() => ({
  initialize: vi.fn(async () => null),
  bootstrap: vi.fn(),
  telemetry: vi.fn(),
}));

vi.mock("../services/adapter-settings.js", async () => ({
  ...await vi.importActual<typeof import("../services/adapter-settings.js")>("../services/adapter-settings.js"),
  initializeAdapterSettings: vi.fn(async () => null),
}));
vi.mock("../services/cloud-runtime-config.js", () => ({ initializeCloudRuntimeConfig: cloudRuntimeStartupMocks.initialize }));
const managedEnvironmentMocks = vi.hoisted(() => {
  const recovery = { run: vi.fn(), onStop: vi.fn(), stop: vi.fn(async () => {}) };
  return { recovery, apply: vi.fn(async () => null), factory: vi.fn(() => recovery) };
});
const cloudMigrationMocks = vi.hoisted(() => ({ migrate: vi.fn(async () => null), qualify: vi.fn(async () => null) }));
vi.mock("../services/cloud-configuration-migration.js", () => ({ migrateCloudConfiguration: cloudMigrationMocks.migrate }));
vi.mock("../services/cloud-configuration-qualification.js", () => ({ qualifyCloudConfigurationForCurrentImage: cloudMigrationMocks.qualify }));
vi.mock("../telemetry.js", () => ({
  initTelemetry: cloudRuntimeStartupMocks.telemetry,
  getTelemetryClient: vi.fn(() => null),
  createPluginWorkerTelemetrySink: vi.fn(() => vi.fn(() => "refused" as const)),
  setServerTelemetryPluginSink: vi.fn(),
  shutdownTelemetry: vi.fn(async () => {}),
}));
// Keep this shutdown fixture on a single controller with no deployment channels.
const volumeFreeMocks = vi.hoisted(() => ({
  config: vi.fn((): string | null => null),
  data: vi.fn(async (_db: unknown) => undefined),
  claim: vi.fn(async (_volumeFree: boolean) => "claimed" as const),
}));
vi.mock("../services/ephemeral-server-contract.js", async importOriginal => ({
  ...await importOriginal<typeof import("../services/ephemeral-server-contract.js")>(),
  assertEphemeralServerConfig: volumeFreeMocks.config,
  assertEphemeralServerData: volumeFreeMocks.data,
}));
vi.mock("../services/native-runtime/volume-free-controller-state.js", async importOriginal => ({
  ...await importOriginal<typeof import("../services/native-runtime/volume-free-controller-state.js")>(),
  claimVolumeFreeControllerState: volumeFreeMocks.claim,
}));
vi.mock("../services/deployment-notifications.js", () => ({
  deploymentNotifications: vi.fn(() => ({ ready: async () => {}, markReady: vi.fn(), subscribeCompany: vi.fn(() => () => {}), stop: async () => {} })),
}));
vi.mock("../services/native-runtime/native-cancellation-delivery.js", async importOriginal => ({
  ...await importOriginal<typeof import("../services/native-runtime/native-cancellation-delivery.js")>(),
  registerNativeCancellationDelivery: vi.fn(() => ({ ready: Promise.resolve(), stop: async () => {} })),
}));
vi.mock("../services/native-runtime/native-runtime-response-delivery.js", async importOriginal => ({
  ...await importOriginal<typeof import("../services/native-runtime/native-runtime-response-delivery.js")>(),
  registerNativeRuntimeResponseDelivery: vi.fn(() => ({ ready: Promise.resolve(), stop: async () => {} })),
}));

// Producer transaction/notification behavior is covered by the real PostgreSQL
// GitHub worker suite; this startup seam supplies a lightweight database mock.
vi.mock("../services/delivery-work-notifications.js", async () => ({
  ...await vi.importActual<typeof import("../services/delivery-work-notifications.js")>("../services/delivery-work-notifications.js"),
  subscribeDeliveryWork: vi.fn(() => () => {}),
}));

const {
  completionSweepMock,
  createAppMock,
  createBetterAuthInstanceMock,
  createDbMock,
  detectPortMock,
  deriveAuthTrustedOriginsMock,
  environmentCustomImagesServiceFactoryMock,
  executionWorkspaceServiceFactoryMock,
  externalObjectsServiceFactoryMock,
  feedbackServiceFactoryMock,
  createFakeServer,
  heartbeatServiceFactoryMock,
  heartbeatServiceMock,
  issueThreadInteractionServiceFactoryMock,
  loadConfigMock,
  resolveHeartbeatSchedulingSuppressionMock,
  routineServiceFactoryMock,
} = vi.hoisted(() => {
  const completionSweepMock = vi.fn(async () => undefined);
  const deliveryWorkRegisterMock = vi.fn((_queue: string, task: {
    retryMs?: number;
    nextRunAt?: () => number | null;
    run: (signal?: AbortSignal) => Promise<unknown>;
    hasPending?: () => Promise<boolean>;
  }) => ({ ready: task.run(new AbortController().signal).catch(() => undefined), wake: vi.fn(), stop: vi.fn(async () => {}),
    reconciliationSnapshot: () => ({ revision: "startup-coordinator:1", reconciled: true }) }));
  const createAppMock = vi.fn(async (_db: unknown, _options: unknown) => Object.assign((_: unknown, __: unknown) => {}, {
    locals: {
      fastResponses: { hasPending: vi.fn(async () => false), sweepPending: vi.fn(async () => undefined) },
      deliveryWork: {
        register: deliveryWorkRegisterMock,
        stop: vi.fn(async () => {}),
      },
      toolGateway: {
        settleInterruptedActionReviews: vi.fn(async () => ({ scanned: 0 })),
        nextActionReviewInterruptionAt: vi.fn(async () => null),
        recoverApprovedActionReviews: vi.fn(async () => ({ scanned: 0, retry: false })),
        repairActionReviewProjections: vi.fn(async () => ({ scanned: 0, retry: false })),
        actionReviewProjectionCompanies: vi.fn(async () => []),
        approvedActionReviewCompanies: vi.fn(async () => []),
        sweepActionReviews: vi.fn(async () => ({ scanned: 0 })),
        sweepExpiredActionReviews: vi.fn(async () => ({ scanned: 0 })),
        nextActionReviewExpiryAt: vi.fn(async () => null),
        actionReviewExpiryDeadlines: vi.fn(async () => []),
        sweepExpiredActionReviewsForCompany: vi.fn(async () => ({ scanned: 0 })),
        cleanupExpiredSessions: vi.fn(async () => ({ deletedCount: 0 })),
        nextCredentialExpiryAt: vi.fn(async () => null),
      },
      toolActionDeliveries: { hasPending: vi.fn(async () => false), sweepPending: vi.fn(async () => ({ scanned: 0, delivered: 0 })) },
    },
  }) as never);
  const createBetterAuthInstanceMock = vi.fn(() => ({}));
  const createDbMock = vi.fn(() => ({
    select: vi.fn(() => ({
      from: vi.fn(() => ({ where: vi.fn(async () => []) })),
    })),
  }) as never);
  const detectPortMock = vi.fn(async ({ port }: { port: number; hostname: string }) => port);
  const deriveAuthTrustedOriginsMock = vi.fn((_config: { port: number; authPublicBaseUrl?: string }, _opts?: { listenPort?: number }): string[] => []);
  const resolveHeartbeatSchedulingSuppressionMock = vi.fn((): { suppressed: boolean; reason: string | null } => ({
    suppressed: false,
    reason: null,
  }));
  const heartbeatServiceMock = {
    drainActiveRunExecutions: vi.fn(async () => undefined),
    reconcileCostAccounting: vi.fn(async () => ({ scanned: 0, accounted: 0 })),
    resolveSchedulingSuppression: resolveHeartbeatSchedulingSuppressionMock,
    recoverNativeRunsAfterRestart: vi.fn(async () => ({
      restartKind: "hard",
      dispositions: [],
      claims: [],
      awaitingEvidenceRunIds: [],
      blockedRunIds: [],
    })),
    reconcileHotRestartAdoption: vi.fn(async () => ({ mode: "none" })),
    reapOrphanedRuns: vi.fn(async () => ({ reaped: 0, runIds: [] })),
    registerResidualRecoveryWork: vi.fn((_coordinator: unknown, _canRun: () => boolean) => ({ ready: Promise.resolve() })),
    registerActiveRunSilenceWork: vi.fn((_coordinator: unknown, _canRun: () => boolean) => ({ ready: Promise.resolve() })),
    registerIssueStateRecoveryWork: vi.fn((_coordinator: unknown, _canRun: () => boolean) => ({ ready: Promise.resolve(),
      watchdogs: { reconciliationSnapshot: () => ({ revision: "startup-watchdogs:1", reconciled: true }), stop: vi.fn(async () => {}) } })),
    registerDeferredReceiptWork: vi.fn((_coordinator: unknown, _canRun: () => boolean) => ({ ready: Promise.resolve() })),
    registerProviderLimitResumeWork: vi.fn((_coordinator: unknown, _canRun: () => boolean, _prepareChatRetry?: () => unknown) => ({ ready: Promise.resolve() })),
    registerRunDispatchWork: vi.fn((_coordinator: unknown, _canRun: () => boolean) => ({ ready: Promise.resolve(),
      retries: { reconciliationSnapshot: () => ({ revision: "startup-retries:1", reconciled: true }), stop: vi.fn(async () => {}) } })),
    registerScheduledRetryCancellationWork: vi.fn((_coordinator: unknown, _canRun: () => boolean) => ({ ready: Promise.resolve() })),
    registerStoppedInstructionCollectionWork: vi.fn((_coordinator: unknown, _canRun: () => boolean) => ({ ready: Promise.resolve() })),
    registerRetainedNativeSessionCleanupWork: vi.fn((_coordinator: unknown, _canRun: () => boolean) => ({ ready: Promise.resolve(), stop: vi.fn() })),
    registerNativeWorkspaceFinalizationWork: vi.fn((_coordinator: unknown, _canRun: () => boolean) => ({ ready: Promise.resolve(), stop: vi.fn() })),
    registerNativeResultCommitWork: vi.fn((_coordinator: unknown, _canRun: () => boolean) => ({ ready: Promise.resolve() })),
    registerExternalConversationSettlementWork: vi.fn((_coordinator: unknown, _canRun: () => boolean) => ({ ready: Promise.resolve() })),
    registerNativeRecoveryNoticeWork: vi.fn((_coordinator: unknown, _canRun: () => boolean) => ({ ready: Promise.resolve() })),
    registerNativeRunProjectionWork: vi.fn((_coordinator: unknown, _canRun: () => boolean) => ({ ready: Promise.resolve() })),
    registerNativeEnvironmentSettlementWork: vi.fn((_coordinator: unknown, _canRun: () => boolean): { ready: Promise<void>; stop?: () => void } => ({ ready: Promise.resolve() })),
    registerNativeStatusReassessmentWork: vi.fn((_coordinator: unknown, _canRun: () => boolean) => ({ ready: Promise.resolve() })),
    registerNativeReviewResponseWork: vi.fn((_coordinator: unknown, _canRun: () => boolean) => ({ ready: Promise.resolve() })),
    registerNativeResponsePresentationWork: vi.fn((_coordinator: unknown, _canRun: () => boolean) => ({ ready: Promise.resolve(), stop: vi.fn() })),
    registerNativePendingEffectWork: vi.fn((_coordinator: unknown, _canRun: () => boolean) => ({ ready: Promise.resolve() })),
    registerUnsafeWorkspaceExportWork: vi.fn((_coordinator: unknown, _canRun: () => boolean) => ({ ready: Promise.resolve() })),
    registerAutomaticCompletionReviewWork: vi.fn((_coordinator: unknown, _canRun: () => boolean) => ({ ready: Promise.resolve() })),
    registerObsoletePolicyReviewWork: vi.fn((_coordinator: unknown, _canRun: () => boolean) => ({ ready: Promise.resolve() })),
    registerCancelledWorkspacePreservationWork: vi.fn((_coordinator: unknown, _canRun: () => boolean) => ({ ready: Promise.resolve() })),
    registerBrokenOffTurnWork: vi.fn((_coordinator: unknown, _canRun: () => boolean) => ({ ready: Promise.resolve() })),
    registerInstructionDirectoryCleanupWork: vi.fn((_coordinator: unknown, _canRun: () => boolean) => ({ ready: Promise.resolve() })),
    registerCapturedInstructionCommitWork: vi.fn((_coordinator: unknown, _canRun: () => boolean) => ({ ready: Promise.resolve() })),
    promoteDueScheduledRetries: vi.fn(async () => ({ promoted: 0, runIds: [] })),
    resumeQueuedRuns: vi.fn(async () => undefined),
    recoverPendingSessionGoalActions: vi.fn(async () => ({ scanned: 0, enqueued: 0, alreadyQueued: 0, invalid: 0 })),
    recoverActiveSessionGoals: vi.fn(async () => ({ scanned: 0, enqueued: 0 })),
    reconcileStrandedAssignedIssues: vi.fn(async () => ({
      assignmentDispatched: 0,
      dispatchRequeued: 0,
      continuationRequeued: 0,
      successfulRunHandoffEscalated: 0,
      escalated: 0,
      skipped: 0,
      issueIds: [],
    })),
    reconcileResolvedDependencyWakes: vi.fn(async () => ({ healed: 0 })),
    reconcileTaskWatchdogs: vi.fn(async () => ({ triggered: 0 })),
    scanSilentActiveRuns: vi.fn(async () => ({ created: 0, escalated: 0 })),
    sweepStaleIssueLocks: vi.fn(async () => ({ cleared: 0 })),
    sweepPendingCleanupLeases: vi.fn(async () => ({ swept: 0, destroyed: 0, capped: 0 })),
    tickAgentTimers: vi.fn(async () => ({ checked: 0, enqueued: 0, skipped: 0 })),
    nextAgentTimerAt: vi.fn(async () => null),
    tickIssueMonitors: vi.fn(async () => ({ checked: 0, triggered: 0, skipped: 0 })),
    nextIssueMonitorAt: vi.fn(async () => null),
  };
  const heartbeatServiceFactoryMock = vi.fn(() => heartbeatServiceMock);
  const issueThreadInteractionServiceMock = {
    sweepSupersededPendingRequestConfirmations: vi.fn(async () => ({ expired: 0 })),
    mergedPullRequestConfirmationPage: vi.fn(async () => ({ rows: [], complete: true })),
    mergedPullRequestConfirmationCandidates: vi.fn(async () => []),
    sweepMergedPullRequestConfirmations: vi.fn(async () => ({
      checked: 0,
      candidates: 0,
      accepted: 0,
      woken: 0,
    })),
  };
  const issueThreadInteractionServiceFactoryMock = vi.fn(() => issueThreadInteractionServiceMock);
  const environmentCustomImagesServiceMock = {
    nextSetupCleanupAt: vi.fn(async (): Promise<number | null> => null),
    cleanupExpiredSetupSessions: vi.fn(async () => ({ scanned: 0, timedOut: 0, failed: 0 })),
  };
  const environmentCustomImagesServiceFactoryMock = vi.fn(() => environmentCustomImagesServiceMock);
  const executionWorkspaceServiceMock = {
    sweepTerminalWorkspaces: vi.fn(async () => ({
      checked: 0,
      eligible: 0,
      archived: 0,
      cleanupFailed: 0,
      skippedActiveRun: 0,
      skippedNonTerminalTree: 0,
      skippedUndelivered: 0,
      skippedRace: 0,
    })),
  };
  const executionWorkspaceServiceFactoryMock = vi.fn(() => executionWorkspaceServiceMock);
  const externalObjectsServiceMock = {
    registerRefreshWork: vi.fn((coordinator: { register: typeof deliveryWorkRegisterMock }, _canRun: () => boolean) =>
      coordinator.register("external-object-refresh", { run: async () => undefined, hasPending: async () => false })),
  };
  const externalObjectsServiceFactoryMock = vi.fn(() => externalObjectsServiceMock);
  const routineServiceMock = {
    nextScheduledTriggerAt: vi.fn(async () => null),
    tickScheduledTriggers: vi.fn(async () => ({ triggered: 0 })),
  };
  const routineServiceFactoryMock = vi.fn(() => routineServiceMock);
  const feedbackExportServiceMock = {
    hasPendingFeedbackTraces: vi.fn(async () => false),
    flushPendingFeedbackTraces: vi.fn(async () => ({ attempted: 0, sent: 0, failed: 0 })),
  };
  const feedbackServiceFactoryMock = vi.fn(() => feedbackExportServiceMock);
  function createFakeServer() {
    const lifecycleListeners = new Map<string, Map<() => void, boolean>>();
    const addListener = (event: string, listener: () => void, once: boolean) => {
      const listeners = lifecycleListeners.get(event) ?? new Map<() => void, boolean>();
      listeners.set(listener, once); lifecycleListeners.set(event, listeners);
    };
    const emit = (event: string) => {
      for (const [listener, once] of [...(lifecycleListeners.get(event) ?? [])]) {
        if (once) lifecycleListeners.get(event)?.delete(listener);
        listener();
      }
    };
    let boundAddress: { address: string; family: string; port: number } | null = null;
    const fakeServer = {
      listening: false,
      address: vi.fn(() => boundAddress),
      on: vi.fn((event: string, listener: () => void) => { addListener(event, listener, false); return fakeServer; }),
      once: vi.fn((event: string, listener: () => void) => { addListener(event, listener, true); return fakeServer; }),
      off: vi.fn((event: string, listener: () => void) => { lifecycleListeners.get(event)?.delete(listener); return fakeServer; }),
      resetBoundState() { fakeServer.listening = false; boundAddress = null; },
      resetFixture() { fakeServer.resetBoundState(); lifecycleListeners.clear(); },
      listen: vi.fn((port: number, host: string, callback?: () => void) => {
        boundAddress = { address: host === "::" || host === "::1" ? host : "127.0.0.1", family: host.includes(":") ? "IPv6" : "IPv4", port };
        fakeServer.listening = true;
        emit("listening");
        callback?.();
        return fakeServer;
      }),
      close: vi.fn((callback?: (error?: Error) => void) => {
        fakeServer.resetBoundState(); emit("close"); callback?.();
      }),
    };
    return fakeServer;
  }
  const loadConfigMock = vi.fn();

  return {
    completionSweepMock,
    createAppMock,
    createBetterAuthInstanceMock,
    createDbMock,
    detectPortMock,
    deriveAuthTrustedOriginsMock,
    environmentCustomImagesServiceFactoryMock,
    executionWorkspaceServiceFactoryMock,
    externalObjectsServiceFactoryMock,
    feedbackServiceFactoryMock,
    createFakeServer,
    heartbeatServiceFactoryMock,
    heartbeatServiceMock,
    issueThreadInteractionServiceFactoryMock,
    loadConfigMock,
    resolveHeartbeatSchedulingSuppressionMock,
    routineServiceFactoryMock,
  };
});

let fakeServer = createFakeServer();

function buildTestConfig(overrides: Record<string, unknown> = {}) {
  return {
    deploymentMode: "authenticated",
    deploymentExposure: "private",
    bind: "loopback",
    customBindHost: undefined,
    host: "127.0.0.1",
    port: 3210,
    allowedHostnames: [],
    authBaseUrlMode: "auto",
    authPublicBaseUrl: undefined,
    authDisableSignUp: false,
    databaseMode: "postgres",
    databaseUrl: "postgres://paperclip:paperclip@127.0.0.1:5432/paperclip",
    embeddedPostgresDataDir: "/tmp/paperclip-test-db",
    embeddedPostgresPort: 54329,
    databaseBackupEnabled: false,
    databaseBackupIntervalMinutes: 60,
    databaseBackupRetentionDays: 30,
    databaseBackupDir: "/tmp/paperclip-test-backups",
    serveUi: false,
    uiDevMiddleware: false,
    secretsProvider: "local_encrypted",
    secretsStrictMode: false,
    secretsMasterKeyFilePath: "/tmp/paperclip-master.key",
    storageProvider: "local_disk",
    storageLocalDiskBaseDir: "/tmp/paperclip-storage",
    storageS3Bucket: "paperclip-test",
    storageS3Region: "us-east-1",
    storageS3Endpoint: undefined,
    storageS3Prefix: "",
    storageS3ForcePathStyle: false,
    feedbackExportBackendUrl: "https://telemetry.example.com",
    feedbackExportBackendToken: "telemetry-token",
    heartbeatSchedulerEnabled: false,
    heartbeatSchedulerIntervalMs: 30000,
    companyDeletionEnabled: false,
    ...overrides,
  };
}

vi.mock("node:http", async (importOriginal) => ({
  ...(await importOriginal<typeof import("node:http")>()),
  createServer: vi.fn(() => fakeServer),
}));

vi.mock("detect-port", () => ({
  default: detectPortMock,
}));

vi.mock("@paperclipai/db", async (importOriginal) => ({
  ...await importOriginal<typeof import("@paperclipai/db")>(),
  createDb: createDbMock,
  ensurePostgresDatabase: vi.fn(),
  getPostgresDataDirectory: vi.fn(),
  inspectMigrations: vi.fn(async () => ({ status: "upToDate" })),
  applyPendingMigrations: vi.fn(),
  reconcilePendingMigrationHistory: vi.fn(async () => ({ repairedMigrations: [] })),
  formatDatabaseBackupResult: vi.fn(() => "ok"),
  runDatabaseBackup: vi.fn(),
  closeLivenessDb: vi.fn(async () => {}),
}));

vi.mock("../app.js", () => ({
  createApp: createAppMock,
}));

// Startup owns registration. Durable budget/accounting state and coordinator
// retry delivery are exercised against PostgreSQL in the worker suites.
vi.mock("../services/budgets.js", () => ({
  deliverBudgetEnforcement: vi.fn(async () => undefined),
  hasPendingBudgetEnforcement: vi.fn(async () => false),
  nextBudgetReconciliationAt: vi.fn(async () => null),
  reconcileDueBudgetPolicies: vi.fn(async () => ({ nextCursor: null })),
}));
vi.mock("../services/run-cost-accounting.js", () => ({
  readCostAccountingWork: vi.fn(async () => ({ pending: false, nextRunAt: null })),
}));

// This suite exercises startup coordination; source persistence and authority
// are covered by the database-backed source worker tests.
vi.mock("../services/skill-source-sync.js", () => ({
  skillSourceSyncService: () => ({ start: vi.fn(), stop: vi.fn(async () => {}),
    reconciliationSnapshot: () => ({ revision: "startup-skills:1", reconciled: true }) }),
}));

const idleSessions = vi.hoisted(() => ({
  close: vi.fn(async (_options: { abort?: AbortSignal }) => ({ closed: 1, failed: 1, busy: 0, failures: [] })),
  warn: vi.fn(() => 1),
}));
vi.mock("../services/native-runtime/native-session-executor.js", async importOriginal => ({
  ...await importOriginal<typeof import("../services/native-runtime/native-session-executor.js")>(),
  verifyStoppedNativeSessionForReplacement: vi.fn(async () => null),
  closeIdleWarmNativeSessionsForRestart: idleSessions.close,
  warnIdleWarmNativeSessionsLeftAtShutdown: idleSessions.warn,
}));

// This suite verifies server startup scheduling; replacement correctness is
// exercised by the dedicated DB-backed recovery suites.
vi.mock("../services/native-runtime/native-safe-replacement.js", () => ({
  reconcileSafeNativeReplacements: vi.fn(async () => ({ scanned: 0, scheduled: 0 })),
}));

vi.mock("../config.js", () => ({
  loadConfig: loadConfigMock,
  loadCloudBootstrapConfig: cloudRuntimeStartupMocks.bootstrap,
}));

vi.mock("../middleware/logger.js", () => ({
  logger: {
    child: vi.fn(function child(this: unknown) {
      return this;
    }),
    info: vi.fn(),
    warn: vi.fn(),
    error: vi.fn(),
  },
}));

vi.mock("../realtime/live-events-ws.js", () => ({
  setupLiveEventsWebSocketServer: vi.fn(() => ({ clients: new Set(), close: vi.fn() })),
}));

vi.mock("../services/attention-retention.js", async importOriginal => ({
  ...await importOriginal<typeof import("../services/attention-retention.js")>(),
  attentionRetentionService: vi.fn(() => ({ load: vi.fn(async () => ({ rows: [], complete: true })), check: vi.fn() })),
}));

vi.mock("../services/join-request-retention.js", async importOriginal => ({
  ...await importOriginal<typeof import("../services/join-request-retention.js")>(),
  joinRequestRetentionService: vi.fn(() => ({ sweep: vi.fn(async () => ({ archived: 0 })), next: vi.fn(async () => null) })),
}));

vi.mock("../services/approval-queue-seeding-work.js", async importOriginal => ({
  ...await importOriginal<typeof import("../services/approval-queue-seeding-work.js")>(),
  approvalQueueSeedingService: vi.fn(() => ({ sweep: vi.fn(async () => undefined), next: vi.fn(() => null), request: vi.fn() })),
}));

vi.mock("../services/approval-retention.js", async importOriginal => ({
  ...await importOriginal<typeof import("../services/approval-retention.js")>(),
  approvalRetentionService: vi.fn(() => ({ sweep: vi.fn(async () => ({ archived: 0 })), next: vi.fn(async () => null) })),
}));

vi.mock("../services/routine-run-status.js", async importOriginal => ({
  ...await importOriginal<typeof import("../services/routine-run-status.js")>(),
  routineExecutionStatusService: vi.fn(() => ({ load: vi.fn(async () => []), settle: vi.fn(async () => false) })),
}));

vi.mock("../services/index.js", () => ({
  companySkillService: () => ({ listLocalSkillSources: async () => [], refreshLocalSkills: vi.fn() }),
  tagConnectionOAuthTokenSecrets: vi.fn(async () => 0),
  recordExistingCredentialDestinations: vi.fn(async () => ({
    recorded: 0, alreadyRecorded: 0, skipped: 0, needAttention: 0, skippedByReason: {},
  })),
  backfillLegacyToolOAuthTokens: vi.fn(async () => ({
    scannedConnections: 0,
    migratedConnections: 0,
    sanitizedConnections: 0,
    createdSecrets: 0,
    rotatedSecrets: 0,
    accessTokensBackfilled: 0,
    refreshTokensBackfilled: 0,
  })),
  backfillPrincipalAccessCompatibility: vi.fn(async () => ({
    agentMembershipsInserted: 0,
    humanGrantsInserted: 0,
  })),
  attentionService: vi.fn(() => ({
    list: vi.fn(async () => ({ items: [], nextCursor: null })),
  })),
  decisionService: vi.fn(() => ({
    sweepInvalidTargets: vi.fn(async () => ({ expired: 0 })),
    decisionTargetsChanged: vi.fn(),
    hasDecisionTargetWork: vi.fn(() => false),
    recoverEffects: vi.fn(async () => ({ resumed: 0 })),
    nextEffectRecoveryAt: vi.fn(async () => null),
    sweepTtlExpiry: vi.fn(async () => ({ expired: 0 })),
    nextExpiryAt: vi.fn(async () => null),
    sweepContinuations: vi.fn(async () => ({ retry: false })),
  })),
  decisionRetentionService: vi.fn(() => ({
    autoArchive: vi.fn(async () => 0),
    deliverNotifications: vi.fn(async () => ({ notifiedAgents: 0, delivered: 0 })),
    nextArchiveNotificationAt: vi.fn(async () => null),
  })),
  feedbackService: feedbackServiceFactoryMock,
  bootstrapExecutionPolicyFromEnv: vi.fn(async () => null),
  applyManagedEnvironments: managedEnvironmentMocks.apply,
  createManagedEnvironmentRecovery: managedEnvironmentMocks.factory,
  environmentCustomImageService: environmentCustomImagesServiceFactoryMock,
  executionWorkspaceService: executionWorkspaceServiceFactoryMock,
  externalObjectService: externalObjectsServiceFactoryMock,
  heartbeatService: heartbeatServiceFactoryMock,
  githubConnectionEventService: vi.fn(() => ({
    nextPollAt: vi.fn(() => null),
    pollOnce: vi.fn(async () => ({
      leased: 0,
      processed: 0,
      duplicate: 0,
      ignored: 0,
      failed: 0,
    })),
  })),
  issueThreadInteractionService: issueThreadInteractionServiceFactoryMock,
  issueService: vi.fn(() => ({ update: vi.fn(async () => null) })),
  instanceSettingsService: vi.fn(() => ({
    getExperimental: vi.fn(async () => ({
      enableExternalObjects: true,
      enableStatusCards: false,
    })),
    getGeneral: vi.fn(async () => ({
      backupRetention: {
        dailyDays: 7,
        weeklyWeeks: 4,
        monthlyMonths: 1,
      },
    })),
  })),
  reconcileCodexLocalManagedHomesOnStartup: vi.fn(async () => ({
    scanned: 0,
    seeded: 0,
    alreadySeeded: 0,
    externalOverride: 0,
    noManagedHome: 0,
    sourceAuthMissing: 0,
    failed: 0,
    seededAgentIds: [],
  })),
  reconcileBuiltInAgentsOnStartup: vi.fn(async () => ({
    scanned: 0,
    reconciled: 0,
    unknown: 0,
    duplicates: 0,
  })),
  reconcilePersistedRuntimeServicesOnStartup: vi.fn(async () => ({ reconciled: 0 })),
  expirePendingInteractionsOnClosedIssues: vi.fn(async () => ({ issues: 0, expired: 0, failed: 0 })),
  resolveHeartbeatSchedulingSuppression: resolveHeartbeatSchedulingSuppressionMock,
  routineService: routineServiceFactoryMock,
  statusCardService: vi.fn(() => ({})),
  toolAccessService: vi.fn(() => ({
    scheduledHealth: { load: vi.fn(async () => []), check: vi.fn(async () => null) },
    sweepConnectionHealth: vi.fn(async () => ({
      checked: 0,
      healthy: 0,
      needsAttention: 0,
      failed: 0,
    })),
    nextGitHubConnectionContinuityAt: vi.fn(async () => null),
    githubConnectionContinuitySchedule: vi.fn(async () => []),
    sweepGitHubConnectionContinuity: vi.fn(async () => ({
      checked: 0,
      due: 0,
      refreshed: 0,
      failed: 0,
    })),
  })),
}));

vi.mock("../services/chat-completion-delivery.js", () => ({
  CHAT_COMPLETION_WAKE_REASON: "chat_task_completed",
  chatCompletionDeliveryService: () => ({ hasPending: vi.fn(async () => false), sweepPending: completionSweepMock }),
}));

vi.mock("../services/connection-intent-delivery.js", () => ({
  connectionIntentDeliveryService: vi.fn(() => ({
    hasPending: vi.fn(async () => false),
    sweepPending: vi.fn(async () => ({ scanned: 0, failed: 0 })),
  })),
}));

vi.mock("../services/question-response-delivery.js", async importOriginal => ({
  ...await importOriginal<typeof import("../services/question-response-delivery.js")>(),
  questionResponseDeliveryService: vi.fn(() => ({
    hasPending: vi.fn(async () => false),
    sweepPending: vi.fn(async () => ({
      scanned: 0,
      steered: 0,
      coalesced: 0,
      wakeFallback: 0,
      failed: 0,
    })),
  })),
}));

vi.mock("../services/native-runtime/native-question-bridge.js", () => ({
  deliverNativeQuestionResponse: vi.fn(async () => "not_native"),
  nativeQuestionCancellationIdentity: vi.fn(() => null),
  nativeQuestionRunToCancel: vi.fn(async () => null),
  validateNativeQuestionResponseInput: vi.fn(),
}));

vi.mock("../services/status-card-evaluation.js", () => ({
  statusCardEvaluationService: vi.fn(() => ({ run: vi.fn(async () => {}), next: vi.fn(async () => null), changed: vi.fn() })),
  registerStatusCardEvaluationWork: vi.fn((_coordinator, service, canRun) => ({
    ready: canRun() ? service.run(new AbortController().signal) : Promise.resolve(), wake: vi.fn(), stop: vi.fn(async () => {}),
    reconciliationSnapshot: () => ({ revision: "startup-status:1", reconciled: true }),
  })),
}));

vi.mock("../services/secret-proposals.js", () => ({
  createSecretProposalsService: vi.fn(() => ({
    expiryDeadlines: vi.fn(async () => []),
    sweepExpiredForCompany: vi.fn(async () => 0),
    nextExpiryAt: vi.fn(async () => null),
    sweepExpired: vi.fn(async () => 0),
  })),
}));

vi.mock("../storage/index.js", () => ({
  createStorageServiceFromConfig: vi.fn(() => ({ id: "storage-service" })),
}));

vi.mock("../services/feedback-share-client.js", () => ({
  createFeedbackTraceShareClientFromConfig: vi.fn(() => ({ id: "feedback-share-client" })),
}));

vi.mock("../services/plugin-worker-manager.js", () => ({
  createPluginWorkerManager: vi.fn(() => ({ id: "plugin-worker-manager" })),
}));

vi.mock("../startup-banner.js", () => ({
  printStartupBanner: vi.fn(),
}));

vi.mock("../board-claim.js", () => ({
  getBoardClaimWarningUrl: vi.fn(() => null),
  initializeBoardClaimChallenge: vi.fn(async () => undefined),
}));

vi.mock("../services/native-runtime/native-harness-backup-expiration.js", () => ({
  NATIVE_HARNESS_BACKUP_EXPIRATION_INTERVAL_MS: 60 * 60_000,
  NATIVE_HARNESS_BACKUP_EXPIRATION_STARTUP_DELAY_MS: 2 * 60_000,
  NATIVE_HARNESS_BACKUP_EXPIRATION_DEFAULT_DAYS: 7,
  NATIVE_RUNNER_EVIDENCE_RETENTION_DEFAULT_DAYS: 7,
  nativeHarnessBackupExpirationService: vi.fn(() => ({
    tick: vi.fn(async () => ({ checked: 0, candidates: 0, evidenceCandidates: 0, failed: 0, truncated: false })),
    noteEvidence: vi.fn(), nextEvidenceAt: vi.fn(() => null),
    tickCheckpoints: vi.fn(), registerCheckpointExpiration: vi.fn(),
    backupScopes: vi.fn(async () => ({ names: [], complete: true })),
    reconcileBackup: vi.fn(async () => null), expireBackup: vi.fn(),
  })),
}));

vi.mock("../services/skill-version-retention.js", () => ({
  skillVersionRetentionService: vi.fn(() => ({
    listCompanies: vi.fn(async () => []), pruneCompany: vi.fn(async () => ({ checked: 0, truncated: false, nextRunAt: null })),
    dispose: vi.fn(async () => {}), graceMs: 60 * 60_000,
  })),
}));

vi.mock("../auth/better-auth.js", () => ({
  createBetterAuthHandler: vi.fn(() => undefined),
  createBetterAuthInstance: createBetterAuthInstanceMock,
  deriveAuthTrustedOrigins: deriveAuthTrustedOriginsMock,
  resolveBetterAuthSession: vi.fn(async () => null),
  resolveBetterAuthSessionFromHeaders: vi.fn(async () => null),
}));

import { startServer } from "../index.ts";
// Startup housekeeping runs after readiness and starts the heartbeat scheduler
// interval when it finishes. Let that background work settle.
async function settleStartupHousekeeping() {
  for (let index = 0; index < 10; index += 1) {
    await new Promise<void>((resolve) => setImmediate(resolve));
  }
}

beforeEach(() => {
  fakeServer.resetFixture();
  fakeServer = createFakeServer();
});

describe("server shutdown close wiring", () => {
  let home: string;
  beforeEach(async () => {
    vi.clearAllMocks();
    home = await mkdtemp(join(tmpdir(), "shutdown-close-server-"));
    vi.stubEnv("PAPERCLIP_HOME", home);
    vi.stubEnv("PAPERCLIP_PRE_DRAIN_SHUTDOWN_BUDGET_MS", "20000");
    volumeFreeMocks.config.mockReturnValue(null);
    vi.stubEnv("PAPERCLIP_DECISION_SIGNING_SECRET", "fedcba9876543210fedcba9876543210");
    vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", "0123456789abcdef0123456789abcdef");
    loadConfigMock.mockReturnValue(buildTestConfig());
    cloudRuntimeStartupMocks.initialize.mockReset().mockResolvedValue(null);
    cloudRuntimeStartupMocks.bootstrap.mockReturnValue({ databaseMode: "postgres", databaseUrl: buildTestConfig().databaseUrl, databaseMigrationUrl: undefined });
    resolveHeartbeatSchedulingSuppressionMock.mockReturnValue({
      suppressed: false,
      reason: null,
    });
    createBetterAuthInstanceMock.mockReturnValue({});
    deriveAuthTrustedOriginsMock.mockReturnValue([]);
    vi.stubEnv("BETTER_AUTH_SECRET", "test-secret");
  });

  afterEach(async () => {
    vi.unstubAllEnvs();
    if (home) await rm(home, { recursive: true, force: true });
  });

  it.each([false, true])("releases the shutdown join after thirty seconds (skipDrain=%s)", async skipDrain => {
    loadConfigMock.mockReturnValue(buildTestConfig({ heartbeatSchedulerEnabled: true }));
    let releaseFirst!: () => void;
    let releaseSecond!: () => void;
    const first = new Promise<void>(resolve => { releaseFirst = resolve; });
    const second = new Promise<void>(resolve => { releaseSecond = resolve; });
    const scan = vi.spyOn(workspaceRecovery, "reconcileRetainedWorkspaces").mockResolvedValue([first, second]);
    const register = vi.spyOn(workspaceRecoveryWork, "registerWorkspaceRecoveryWork");
    const drain = vi.fn(async () => undefined);
    const heartbeat = { ...heartbeatServiceMock,
      drainRunningRunsForShutdown: drain,
      prepareHotRestartShutdown: vi.fn(async () => ({ skipDrain })),
    };
    heartbeatServiceFactoryMock.mockReturnValueOnce(heartbeat);
    const interval = vi.spyOn(globalThis, "setInterval").mockImplementation(() => 1 as unknown as ReturnType<typeof setInterval>);
    let stopping: Promise<void> | undefined;
    let stop: ReturnType<typeof vi.spyOn> | undefined;
    try {
      const server = await startServer();
      await settleStartupHousekeeping();
      expect(scan).toHaveBeenCalledOnce();
      stop = vi.spyOn(register.mock.results[0]!.value, "stop");
      const app = await createAppMock.mock.results.at(-1)!.value as {
        locals: { paperclipShutdown?: () => Promise<void>; paperclipDatabaseClosing?: boolean };
      };
      const appShutdown = vi.fn(async () => undefined);
      app.locals.paperclipShutdown = appShutdown;
      vi.useFakeTimers({ toFake: ["Date", "setTimeout", "clearTimeout"] });
      let stopped = false;
      stopping = server.shutdown().then(() => { stopped = true; });
      await settleStartupHousekeeping();
      expect(stop).toHaveBeenCalledOnce();
      await vi.advanceTimersByTimeAsync(20_000);
      await settleStartupHousekeeping();
      expect(logger.info).toHaveBeenCalledWith(
        expect.objectContaining({ step: "workspace_recovery_stop" }),
        "shutdown step timed out; continuing shutdown without it",
      );
      expect(drain).toHaveBeenCalledTimes(skipDrain ? 0 : 1);
      expect(heartbeatServiceMock.drainActiveRunExecutions).toHaveBeenCalledTimes(skipDrain ? 0 : 1);
      expect(appShutdown).not.toHaveBeenCalled();
      expect(app.locals.paperclipDatabaseClosing).toBeUndefined();
      expect(stopped).toBe(false);
      releaseFirst();
      await settleStartupHousekeeping();
      expect(appShutdown).not.toHaveBeenCalled();
      expect(stopped).toBe(false);
      // A repair that stays stalled for the whole join bound no longer holds the exit.
      await vi.advanceTimersByTimeAsync(30_000);
      await settleStartupHousekeeping();
      expect(stopped).toBe(true);
      await stopping;
      expect(logger.info).toHaveBeenCalledWith(
        expect.objectContaining({ step: "workspace_recovery_stop_join", timeoutMs: 30_000 }),
        "shutdown step timed out; continuing shutdown without it",
      );
      expect(appShutdown).toHaveBeenCalledOnce();
      expect(app.locals.paperclipDatabaseClosing).toBe(true);
      expect(stopped).toBe(true);
      expect(stop).toHaveBeenCalledOnce();
      releaseSecond();
    } finally {
      releaseFirst();
      releaseSecond();
      await stopping;
      vi.useRealTimers();
      stop?.mockRestore();
      interval.mockRestore();
      register.mockRestore();
      scan.mockRestore();
    }
  });


  it("enters recovery shutdown and closes idle sessions through the server even when the scheduler is busy", async () => {
    loadConfigMock.mockReturnValue(buildTestConfig({ heartbeatSchedulerEnabled: true }));
    const interval = vi.spyOn(globalThis, "setInterval").mockImplementation(() => 1 as unknown as ReturnType<typeof setInterval>);
    const { createHeartbeatRecovery } = await import("../services/heartbeat/recovery.js");
    const { publishLiveEvent } = await import("../services/live-events.js");
    const enterShutdown = vi.fn<() => void>();
    // The real close uses only this lifecycle callback; no other recovery operation runs.
    const closeDependencies: Pick<Parameters<typeof createHeartbeatRecovery>[1], "enterShutdown"> = { enterShutdown };
    const recovery = createHeartbeatRecovery({} as Db, closeDependencies as Parameters<typeof createHeartbeatRecovery>[1]);
    const prepareHotRestartShutdown = vi.fn(async () => ({ skipDrain: true }));
    const drainRunningRunsForShutdown = vi.fn(async () => undefined);
    const heartbeat = { ...heartbeatServiceMock,
      closeIdleWarmSessionsForShutdown: recovery.closeIdleWarmSessionsForShutdown,
      prepareHotRestartShutdown,
      drainRunningRunsForShutdown,
    };
    heartbeatServiceFactoryMock.mockReturnValueOnce(heartbeat);
    let release!: () => void;
    const held = new Promise<undefined>(resolve => { release = () => resolve(undefined); });
    let stopping: Promise<void> | undefined;
    try {
      const server = await startServer();
      await settleStartupHousekeeping();
      completionSweepMock.mockClear();
      completionSweepMock.mockReturnValueOnce(held);
      publishLiveEvent({ companyId: "close-fixture", type: "activity.logged",
        payload: { action: "issue.updated", entityId: "close-issue" } });
      vi.useFakeTimers({ toFake: ["Date", "setTimeout", "clearTimeout"] });
      stopping = server.shutdown();
      await vi.advanceTimersByTimeAsync(10_000);
      await settleStartupHousekeeping();
      expect(completionSweepMock).toHaveBeenCalledWith({ companyId: "close-fixture", taskId: "close-issue" });
      expect(enterShutdown).toHaveBeenCalledOnce();
      expect(idleSessions.close).toHaveBeenCalledOnce();
      expect(enterShutdown.mock.invocationCallOrder[0]).toBeLessThan(idleSessions.close.mock.invocationCallOrder[0]!);
      expect(idleSessions.warn).toHaveBeenCalledOnce();
      expect(logger.warn).toHaveBeenCalledWith({ idleSessions: { closed: 1, failed: 1, busy: 0, failures: [] } },
        "idle native session cleanup failed before controller shutdown");
      expect(prepareHotRestartShutdown).not.toHaveBeenCalled();
      expect(drainRunningRunsForShutdown).toHaveBeenCalledOnce();
    } finally {
      release();
      if (stopping) {
        await vi.advanceTimersByTimeAsync(60_000);
        await stopping;
      }
      vi.useRealTimers();
      interval.mockRestore();
    }
  });
});
