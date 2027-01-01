import type { ConnectionAvailability, ConnectionReplay } from "../connection-instructions.js";
import { wakeWithHomeNotice } from "../home-left-out.fork.js";
import { liveAppContext, usesLiveApps } from "../native-runtime/app-tool-contract.js";
import { ASSIGNED_TOOL_PROMPT_REVISIONS, isNativeSessionId, nativeWorkspaceDiffers, piLiveAppComparison, warnNativeCheckpointNotAccepted } from "../native-runtime/native-session-resume.js";
import { FOLDER_RESET_REASON } from "./conversation-keep-rule.fork.js";
import type { NativeSessionHandoffLoader } from "../native-runtime/native-session-handoff.js";
import { readKeptPiCrash } from "../native-runtime/native-terminal-hold.js";
import { recordRunPromptSources } from "../managed-ai-session-personal-use.js";
import { createFreshSessionSelection } from "./fresh-session-selection.js";
import { assertPaperclipRunnerBinaryConfiguration } from "../native-runtime/native-codex-runner.js";
import { resolveAntigravitySwarmRun } from "../antigravity-swarm.js";
import { antigravityForcesSameSessionRecovery } from "../native-runtime/antigravity-release.js";
import { readNativeWorkspaceMigration, migratedNativeExecutionCwd } from "../native-runtime/native-workspace-migration.js";
import { resolveProviderApiPlacement } from "../native-runtime/provider-api-placement.js";
import { readClaimedNativeStopRecovery } from "../native-runtime/native-cancellation-request.js";
import { museRunnerBroker } from "../muse-runner-broker.js";
import { assertEphemeralNativeRuntime, readRemoteWorkspaceAuthority } from "../remote-workspaces.js";
import { measureRunTransaction } from "../execution-transaction-timing.js";
import { measureRunPhase } from "../execution-preparation-timing.js";
import {
  ConfigurationIncompleteFailure,
  type buildPaperclipWakePayload,
  type createHeartbeatRunPreparation,
} from "./run-preparation.js";
import { dotRunnerBroker } from "../dot-runner-broker.js";
import { crossProcessWorkEnabled } from "../cross-process-work.js";
import { isAgentDirectoryCopy } from "../agent-directory-working-copies.js";
import { isConversation } from "../agent-conversations.js";
import { renewLegacyControllerLease } from "../legacy-controller-lease.js";
import { retryTransientLockContention } from "../transient-lock-contention.js";
import type { prepareManagedAiRuntime } from "../ai-connection-runtime.js";
import { resolveHeartbeatNativeLifecyclePolicy, type NativeLifecyclePolicy } from "./native-lifecycle.js";
import { resolveWarmProviderSelection } from "../native-runtime/native-warm-capability.js";
import {
  getNativeReviewAssignment,
  readNativeReviewAssignmentContext,
} from "../native-runtime/native-review-participant.js";
import { buildNativeReviewRequest } from "../native-runtime/native-review-prompt.js";
import { projectHumanInteractionResponse, submitsNoTaskOpening, type buildExecutionContinuation } from "../execution-continuation.js";
import { nativeSha256 } from "../native-runtime/canonical.js";
import { decisionDigests, hasNewDecision, TOLD_DECISIONS_KEY, toldDecisionsToRecord } from "../native-runtime/new-decision.fork.js";
import { OPENING_HISTORY_KEY, type OpeningHistoryReceipt } from "../native-runtime/opening-history-receipt.js";
import { checkpointEvents } from "../native-runtime/kept-restart-source.fork.js";
import type { agentInstructionWorkingCopyService } from "../agent-instruction-working-copies.js";
import { agentInstructionsService } from "../agent-instructions.js";
import { createHash, randomUUID } from "node:crypto";
import { and, eq, inArray, sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { agentHarnessType, CHAT_PROVIDERS } from "@paperclipai/shared";
import {
  type agents,
  type executionWorkspaces,
  completionContracts,
  heartbeatRunEvents,
  heartbeatRuns,
  issues,
  issueThreadInteractions,
  nativeRunFinalizations,
} from "@paperclipai/db";
import { getStartupTracer } from "../../instrumentation.js";
import { documentService } from "../documents.js";
import { readPortableTaskReseed } from "../plugin-task-ownership.js";
import type { PluginTaskDescription } from "../environment-task-runtime.js";
import { managedAgentProfileService } from "../managed-agent-profiles.js";
import { NO_REQUEST_LEFT } from "../person-stop-result.js";
import { remoteAgentProfileService } from "../remote-agent-profiles.js";
import { authorizeCompanyMicrosoftFoundryConnection } from "../microsoft-foundry/index.js";
import {
  buildNativeExecutionInput,
  buildNativeExecutionWithCheckpoint,
  piRuntimePromptRefreshMatches,
  buildNativeRuntimeContext,
  ensureNativeCompletionContract,
  findNativeSessionResumeRun,
  isUnusedNativeSessionBootstrap,
  isUnusedLegacyNativeRetryReplacement,
  materializeNativeInteractionResponses,
  nativeCompletionRequestsWithSources,
  nativeCompletionSource,
  nativeImmediateObjectiveSource,
  nativeToolContractFingerprintForTarget,
  prepareNativeSessionBootstrapPersistence,
  prepareNativeWorkspaceSync,
  type NativeRestartRecoveryClaim,
  rebindNativeSessionCheckpoint,
  type resolveHeartbeatNativeRuntimeMode,
} from "../native-runtime/index.js";
import {
  PaperclipRunnerProviderProfileError,
  assertAgentCoreProfileRecoveryBinding,
  assertManagedProfileRecoveryBinding,
  projectPaperclipRunnerTaskConfig,
  resolvePaperclipRunnerNativeProviderInput,
  supportsPaperclipRunnerPreconfiguredHome,
} from "../native-runtime/provider-profile.js";
import { readRemoteCodexModelCliVersion } from "../native-runtime/codex-model-fallback.js";
import {
  describeRunnerdNativeSessionBackend,
  parseNativeExecutionInput,
  type NativeExecutionInput,
} from "../../vendor/paperclip-runner/index.js";
import { PROVIDER_TRACE_MAX_BYTES } from "../provider-trace-store.js";
import type { AdapterRuntimeEvent } from "../../adapters/index.js";
import { parseObject } from "../../adapters/utils.js";
import { answersNotBrought, answersOnTheWay } from "../answers-not-brought.fork.js";
import { EXTERNAL_CHAT_QUESTION_RESPONSE_KEY } from "../native-runtime/external-chat-question-response.js";
import {
  materializeExternalChatQuestionResponseInput,
} from "../native-runtime/external-chat-question-response-input.js";
import { CHAT_CONTROL_RECOVERY_ADMISSION_KEY } from "../chat-control-recovery-stop.js";
import { NATIVE_PREPARATION_FENCING_VERSION } from "../native-runtime/native-active-runs.js";
import type { issueService } from "../issues.js";
import { buildPlanReviewContext } from "../plan-review-context.js";
import { normalizePaperclipWakePayload, selectPaperclipTaskMarkdown, trimMessageBody } from "@paperclipai/adapter-utils/server-utils";
import type { ProviderResourceDisposition } from "../environment-runtime.js";
import { stageNativeRuntimeSkillAssets, bindStagedNativeRuntimeSkillAssets } from "../native-runtime/runtime-skill-preservation.js";
import { isPinnedPluginWorkspaceBranch } from "../native-runtime/native-plugin-workspace-finalization.js";
import { refusedTurnGoesOn } from "../native-runtime/refused-conversation.fork.js";
import { configuredSecretGuidance } from "../native-runtime/configured-secret-guidance.js";
import { PROVIDER_INPUT_ID_HOLDS_VALUE, PROVIDER_INPUT_NOT_SENT_CODES, providerInputRedactor, type ProviderExcerpts } from "../provider-input-redaction.js";
import { failRefusedWakeAnswers } from "../question-response-delivery.js";
import { failRefusedCarriedAnswers, sendableInteractionResponses, storedContinuationProjection } from "../withheld-answers.js";
import { nominateKeptSkillVersions } from "./skill-version-continuity.js";
import { authorizationsForSelectedSource } from "./saved-context-authorization.fork.js";
import { taskNotice } from "./task-notice.js";

type Run = typeof heartbeatRuns.$inferSelect;
type Agent = typeof agents.$inferSelect;
type IssueContext = Awaited<ReturnType<ReturnType<typeof createHeartbeatRunPreparation>["getIssueExecutionContext"]>> | null;
type IssueRef = Parameters<typeof ensureNativeCompletionContract>[0]["issue"] & Parameters<typeof buildNativeExecutionInput>[0]["issue"];

/**
 * The digest of the brief a kept session holds, as a run's full opening prints it: the task's brief as task-context
 * renders it without the wake's comments (paperclipTaskBriefSha256), the sections runtime selection adds to it
 * (worktree, repositories, secret names), and the task's own fields the wake prints (title, description, status,
 * priority, work mode). Versioned: a digest of another version never matches. Without a recorded brief the digest
 * matches nothing (fail closed).
 */
export function nativeAssignmentDigest(input: { brief: unknown; sections: string; wakeIssue?: unknown; wakeDecisions?: unknown;
  wakeOutcomes?: unknown }) {
  const brief = readNonEmptyString(input.brief);
  if (!brief) return `unproven:${randomUUID()}`;
  const issue = parseObject(input.wakeIssue);
  const field = (key: string) => issue[key] ?? null;
  // People's decisions on the task's questions and confirmations (the wake's verified human responses): one made
  // between two turns may wake no one, and only the full framing renders every decision, so a new or changed one
  // changes the digest.
  const decisions = (Array.isArray(input.wakeDecisions) ? input.wakeDecisions : []).map((entry) => {
    const decision = parseObject(entry);
    return { id: decision.id ?? null, status: decision.status ?? null, resolvedAt: decision.resolvedAt ?? null, result: decision.result ?? null };
  }).sort((left, right) => String(left.id).localeCompare(String(right.id)));
  // Every other card's outcome the full framing renders (the wake's interaction outcomes): an item verdict, a
  // cancelled or expired card, a child's review. One that changed between two turns may wake no one either.
  const outcomes = (Array.isArray(input.wakeOutcomes) ? input.wakeOutcomes : []).map((entry) => {
    const outcome = parseObject(entry);
    return { id: outcome.id ?? null, kind: outcome.kind ?? null, status: outcome.status ?? null, result: outcome.result ?? null };
  }).sort((left, right) => String(left.id).localeCompare(String(right.id)));
  return "v3:" + createHash("sha256").update(JSON.stringify({ brief, sections: input.sections, issue: {
    title: field("title"), description: field("description"), descriptionTruncated: field("descriptionTruncated"),
    status: field("status"), priority: field("priority"), workMode: field("workMode"),
  }, ...(decisions.length ? { decisions } : {}), ...(outcomes.length ? { outcomes } : {}) })).digest("hex");
}

/**
 * The assignment digest a run records as the brief its session now holds: its own when it submits the task's opening
 * (whole, or compact only when the digest is unchanged); a session control run's predecessor's, which it only carries,
 * and only when that predecessor submitted a turn.
 */
export function nativeAssignmentDigestToRecord(input: {
  context: unknown;
  assignmentDigest: string;
  previous: { run: { runnerProfileJson: unknown }; submitted: boolean } | null;
}) {
  if (!submitsNoTaskOpening(input.context)) return input.assignmentDigest;
  return input.previous?.submitted
    ? readNonEmptyString(parseObject(input.previous.run.runnerProfileJson).nativeDeliveredAssignmentDigest) : null;
}

/** Whether a run's turn was accepted by its session (an autonomous turn.started alone proves no submission). */
export async function nativeRunSubmittedTurn(db: Db, run: { id: string; companyId: string }) {
  const [turn] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.id),
    eq(heartbeatRunEvents.eventType, "turn.accepted"))).limit(1);
  return !!turn;
}

/**
 * The previous turn a kept native session's next opening is measured against: its run, the task brief it carries
 * (the saved canonical brief for external chat, whose native inputs use a neutral title), and whether that run
 * delivered no brief at all (a session control run prepares the task but submits only the control).
 * Only an unchanged assignment keeps it: the compact turn carries events, not the brief, so a run whose recorded
 * assignment digest differs from the current one, or that recorded none or submitted no turn, gets none (the full
 * framing).
 */
export function previousNativeTurn(
  previousNativeRun: NonNullable<Awaited<ReturnType<typeof findNativeSessionResumeRun>>>,
  input: { issueId: string; currentExternalChat: boolean; assignmentDigest: string; previousSubmitted: boolean;
    onRefused?: (reason: string) => void },
) {
  const refused = (reason: string) => { input.onRefused?.(reason); return null; };
  const recordedDigest = readNonEmptyString(parseObject(previousNativeRun.runnerProfileJson).nativeDeliveredAssignmentDigest);
  if (!input.previousSubmitted) return refused("previous_run_sent_no_turn");
  if (!recordedDigest) return refused("previous_run_recorded_no_assignment");
  if (recordedDigest !== input.assignmentDigest) return refused("assignment_changed");
  try {
    const previousInput = parseNativeExecutionInput(parseObject(previousNativeRun.runnerProfileJson).nativeExecutionInput);
    const previousWake = normalizePaperclipWakePayload(parseObject(previousNativeRun.contextSnapshot).paperclipWake);
    const deliveredNoBrief = submitsNoTaskOpening(previousNativeRun.contextSnapshot);
    // A session control run submitted none of its wake's review configurations either.
    const githubReviewConfigurationKeys = deliveredNoBrief ? undefined : previousWake?.githubReviewConfigurations.map((config) => config.key);
    if (input.currentExternalChat || previousWake?.externalChatProvider) {
      // External native inputs use a neutral task title. Compare the saved canonical brief so old provider text is
      // not repeated as a change, while genuine edits still arrive.
      const savedIssue = parseObject(parseObject(previousNativeRun.contextSnapshot).paperclipIssue);
      if (savedIssue.id !== input.issueId || typeof savedIssue.title !== "string" ||
        (savedIssue.description !== null && typeof savedIssue.description !== "string")) return refused("previous_input_unreadable");
      return { runId: previousNativeRun.id, task: { title: savedIssue.title, description: savedIssue.description as string | null },
        githubReviewConfigurationKeys, nativeExecutionInput: previousInput, deliveredNoBrief };
    }
    return { runId: previousNativeRun.id, task: previousInput.task, githubReviewConfigurationKeys, nativeExecutionInput: previousInput,
      deliveredNoBrief };
  } catch {
    // An invalid prior snapshot must use the fresh bootstrap.
    return refused("previous_input_unreadable");
  }
}

export interface NativeLifecycleTelemetry {
  provider: string;
  harness: string;
  lifecycleMode: "per_turn" | "warm";
  sandboxResource: "keep_running" | "stop_and_reuse" | "destroy_after_turn";
}

export interface HeartbeatRuntimeSelectionInput {
  run: Run;
  agent: Agent;
  nativeRuntimeResolution: ReturnType<typeof resolveHeartbeatNativeRuntimeMode>;
  task: {
    issueRef: IssueRef | null;
    issueContext: IssueContext;
    context: Record<string, unknown>;
    executionContinuation: Awaited<ReturnType<typeof buildExecutionContinuation>> | null;
    safeWakeComments: Parameters<typeof nativeCompletionRequestsWithSources>[0];
    safeWakeCommentContext: { id: string; body: string } | null;
    paperclipWakePayload: Awaited<ReturnType<typeof buildPaperclipWakePayload>>;
    providerExcerpts?: ProviderExcerpts;
    acceptedPlanContinuationWake: boolean;
  };
  session: {
    persistedNativeExecutionInput: NativeExecutionInput | null;
    persistedRunnerProfile: Record<string, unknown>;
    taskResumeSessionId: string | null;
    configFreshness?: Record<string, unknown>;
    /** Skill versions whose replay kept the saved session at the fingerprint (tracker #25608). */
    skillVersionsReplayed?: ReadonlyArray<{ key: string; from: string; to: string }>;
    /** The fingerprint kept the saved session across an instructions edit. */
    instructionsReplayed?: boolean;
    /** Fork: the keep rule kept the saved session, whatever its settings (conversation-keep-rule.fork.ts). */
    settingsKept?: boolean;
    /** Fork: the one line that tells the kept conversation what changed, when something did. */
    settingsNotice?: string | null;
    /** The fingerprint kept the saved session under its previous connection-instruction composition: this run's omissions. */
    connectionNoticeReplayed?: ReadonlyArray<{ id: string; name: string; reason: string }>;
    /** Fork: the authorizations for a saved native context whose digest differs from this run's (session-preparation.ts). */
    authorizeSavedContext?: (digests: { saved: string | null | undefined; current: string | null | undefined; savedRunId: string | null | undefined }) => Promise<{
      connectionNoticeReplayed: ReadonlyArray<{ id: string; name: string; reason: string }>;
      connectionAvailability?: ConnectionAvailability;
      skillVersionsReplayed: ReadonlyArray<{ key: string; from: string; to: string }>;
    }>;
    isFailedChatRunRetry: boolean;
    getFreshSessionHandoff: NativeSessionHandoffLoader | undefined;
  };
  workspace: {
    persistedExecutionWorkspace: Pick<typeof executionWorkspaces.$inferSelect,
      "id" | "companyId" | "mode" | "strategyType" | "providerType" | "metadata"> | null;
    executionWorkspace: Omit<Parameters<typeof buildNativeExecutionInput>[0]["workspace"], "id">;
    executionTarget: Parameters<typeof prepareNativeWorkspaceSync>[0]["target"];
    activeEnvironmentLease: (Pick<Parameters<typeof prepareNativeWorkspaceSync>[0], "lease"> & {
      pluginTaskDescription?: PluginTaskDescription;
    }) | null;
    isDotRun: boolean;
    projectRepositoryPaths: string[];
    /** Fork: the provider's own look at the sandbox of an earlier lease. */
    inspectLease?: Parameters<typeof import("../native-runtime/last-saved-turn.fork.js")["goBackToLastSavedTurn"]>[1]["inspect"];
    /** Fork: the start was stopped. */ signal?: AbortSignal;
    onCheckpoint?: Parameters<typeof prepareNativeWorkspaceSync>[0]["onCheckpoint"];
    onPhase?: Parameters<typeof prepareNativeWorkspaceSync>[0]["onPhase"];
  };
  config: {
    nativeLifecyclePolicy?: NativeLifecyclePolicy | null;
    runtimeConfig: Record<string, unknown>;
    runtimeSkillEntries: Parameters<typeof buildNativeRuntimeContext>[0]["runtimeSkillEntries"];
    runScopedMentionedSkillKeys: string[];
    /** Configured entries resolved from secrets, by name only. */
    configuredSecretNames?: readonly string[];
    instructionCopy: Awaited<ReturnType<ReturnType<typeof agentInstructionWorkingCopyService>["prepare"]>>;
    agentIdentity: { keyId: string } | undefined;
    issueAssigneeOverrides: { adapterConfig: Record<string, unknown> | null } | null;
    resolvedConfig: Record<string, unknown>;
    // Selection receives an acquired runtime. Only configuration can accept a prefetch.
    managedAiRuntime: Omit<Awaited<ReturnType<typeof prepareManagedAiRuntime>>, "isCurrentForHandoff"> | undefined;
    codeModeEnabled?: boolean;
    interactiveDecisionViewsEnabled?: boolean;
    preparedInstructionsPromise?: Promise<Pick<HeartbeatRuntimeSelectionInput["config"], "runtimeConfig" | "instructionCopy">>;
  };
  recovery: { nativeLeaseOwner?: string; nativeRestartRecovery?: NativeRestartRecoveryClaim; onNativeExecutionLeaseAcquired?: () => Promise<void> };
  trace: { providerTraceRequested: boolean; providerTraceCapture: { metadata: { id: string } } | null };
  issuesSvc: Pick<ReturnType<typeof issueService>, "addComment">;
  runtimeEnv: Record<string, string | undefined>;
  beforeNativeRuntimeSelection?: (runId: string) => Promise<void>;
  /** Optional barrier (e.g. overlapped run_output + workspace validation) awaited
   * before runtime_selection emits adapter events or writes to heartbeat_runs. */
  beforeRuntimeSelectionCommit?: () => Promise<void>;
  onAdapterEvent: (event: AdapterRuntimeEvent) => Promise<void>;
  // Teardown must observe these updates even when a later preparation step throws.
  onNativeLifecycleSelected: (telemetry: NativeLifecycleTelemetry) => void;
  onProviderResourceDisposition: (disposition: ProviderResourceDisposition | undefined) => void;
  onNativeOwnershipHeld: () => void;
  stopControllerLease: () => void;
}

export type HeartbeatRuntimeSelectionResult = { selected: false } | {
  selected: true;
  nativeExecution: NativeExecutionInput | null;
  nativeRunnerInstanceId: string | null;
  brandNewNativeSession?: boolean;
  pluginTaskDescription?: PluginTaskDescription;
  toolRefreshOnResume?: boolean;
  piLegacyMcpDigest?: string;
  /** The checkpoint selection's verified change in available connections or notice composition. */
  allowPiConnectionNotice?: ReadonlyArray<ConnectionReplay>;
  /** The checkpoint selection's authorization for an edited instructions entry (the update notice was built for this turn). */
  allowPiInstructionChange?: boolean;
  allowPiSkillVersionChange?: boolean;
  getNativeFreshSessionHandoff: NativeSessionHandoffLoader | undefined;
  nativeWorkspaceSync: Awaited<ReturnType<typeof prepareNativeWorkspaceSync>>;
  /** Fork: the checkpoint selection's authorization for any change of settings. */
  allowPiSettingsChange?: boolean;
  /** Fork, memory only: every value registered for the task's runs, as read to mask the provider's input. */
  registeredTaskValues?: readonly string[];
};

export interface NativeSandboxLifecycle {
  runnerProcess: "per_turn" | "warm";
  sandboxResource: "keep_running" | "stop_and_reuse" | "destroy_after_turn";
  failoverBackup: "verified";
}

/** The acquired sandbox lease is reusable: configured, and supported by the provider. */
function sandboxTargetHasReusableLease(target: {
  reusableLeaseConfigured?: boolean;
  effectiveCapabilities?: { reusableLeases: boolean } | null;
}): boolean {
  return target.reusableLeaseConfigured === true && target.effectiveCapabilities?.reusableLeases === true;
}

export function resolveReusableSandboxLifecycle(input: {
  lifecyclePolicy:
    | { mode: "per_turn"; idleTimeoutMs: null }
    | { mode: "warm"; idleTimeoutMs: number };
  target: {
    kind: "local" | "remote";
    transport?: string;
    reusableLeaseConfigured?: boolean;
    effectiveCapabilities?: { reusableLeases: boolean } | null;
  } | null;
}): NativeSandboxLifecycle | null {
  if (input.target?.kind !== "remote" || input.target.transport !== "sandbox") {
    return null;
  }
  const reusableLease = sandboxTargetHasReusableLease(input.target);
  if (input.lifecyclePolicy.mode === "warm" && !reusableLease) {
    throw new Error("runner_warm_lifecycle_requires_reusable_provider_lease");
  }
  return {
    runnerProcess: input.lifecyclePolicy.mode,
    sandboxResource:
      input.lifecyclePolicy.mode === "warm"
        ? "keep_running"
        : reusableLease
          ? "stop_and_reuse"
          : "destroy_after_turn",
    failoverBackup: "verified",
  };
}

export function resolveNativeSandboxLifecycle(input: {
  adapterType: string;
  lifecyclePolicy:
    | { mode: "per_turn"; idleTimeoutMs: null }
    | { mode: "warm"; idleTimeoutMs: number };
  target: {
    kind: "local" | "remote";
    transport?: string;
    reusableLeaseConfigured?: boolean;
    effectiveCapabilities?: { reusableLeases: boolean } | null;
  } | null;
}): NativeSandboxLifecycle | null {
  if (
    input.adapterType !== "paperclip_runner" ||
    input.target?.kind !== "remote" ||
    input.target.transport !== "sandbox"
  )
    return null;
  return resolveReusableSandboxLifecycle(input);
}

export async function postNativeModelFallbackWarning(input: {
  issuesSvc: Pick<ReturnType<typeof issueService>, "addComment">;
  onEvent: (event: AdapterRuntimeEvent) => Promise<void>;
  issueId: string;
  runId: string;
  requestedModel: string | null;
  effectiveModel: string | null;
  codexCliVersion: string;
}): Promise<void> {
  const message = `Using ${input.effectiveModel} because the sandbox's Codex ${input.codexCliVersion} does not support ${input.requestedModel}. Work will continue with the compatible model. Update the sandbox's Codex CLI to use the requested model.`;
  await input.onEvent({
    eventType: "runner.model_fallback",
    stream: "system",
    level: "warn",
    message,
    payload: {
      requestedModel: input.requestedModel,
      effectiveModel: input.effectiveModel,
      codexCliVersion: input.codexCliVersion,
    },
  });
  await input.issuesSvc.addComment(input.issueId, message, { runId: input.runId }, {
    authorType: "system",
    presentation: {
      kind: "system_notice",
      tone: "warning",
      title: `Using ${input.effectiveModel}`,
      density: "compact",
      detailsDefaultOpen: false,
    },
  });
}

function unwrapSettled<T>(result: PromiseSettledResult<T>): T {
  if (result.status === "rejected") throw result.reason;
  return result.value;
}

function readNonEmptyString(value: unknown): string | null {
  return typeof value === "string" && value.trim().length > 0 ? value : null;
}

function worktreeGuidance(workspace: HeartbeatRuntimeSelectionInput["workspace"]["persistedExecutionWorkspace"]): string | null {
  if (workspace?.mode !== "isolated_workspace" || workspace.strategyType !== "git_worktree") return null;
  const canChangeBranch = workspace.providerType === "plugin" && !isPinnedPluginWorkspaceBranch(workspace.metadata);
  return [
    "## Task workspace",
    "Your working directory is already an isolated Git worktree for this task. Use it directly for dependency installs, edits, tests, and commits. Preserve existing changes.",
    canChangeBranch
      ? "You can switch or rename branches here. End each turn on a named branch."
      : "Keep the assigned branch checked out.",
    "Create another worktree or clone only if you need multiple revisions checked out at once.",
  ].join("\n");
}

function resolveRuntimeLifecyclePolicy(input: HeartbeatRuntimeSelectionInput): NativeLifecyclePolicy | null {
  if (input.nativeRuntimeResolution.kind !== "native") return null;
  const target = input.workspace.executionTarget;
  const sandboxTarget = target?.kind === "remote" && target.transport === "sandbox" ? target : null;
  const backend = input.nativeRuntimeResolution.profile.backend;
  const rawAcpxAgent = parseObject(input.agent.adapterConfig).acpxAgent;
  // The environment view resolves the harness through the runtime's resolver
  // (ACPX without an agent is Claude); use the same harness here so the lease
  // and the runner decisions agree.
  const resolved = backend === "acpx_runtime" && rawAcpxAgent === undefined
    ? resolveWarmProviderSelection(input.agent.adapterConfig, input.agent.companyId) : null;
  return resolveHeartbeatNativeLifecyclePolicy({
    adapterType: input.agent.adapterType, backend,
    acpxAgent: resolved?.backend === backend ? resolved.acpxAgent : rawAcpxAgent,
    agentMode: parseObject(input.agent.adapterConfig).lifecycleMode, agentIdleTimeoutMs: parseObject(input.agent.adapterConfig).idleTimeoutMs,
    environmentPolicy: sandboxTarget ? sandboxTarget.runnerLifecyclePolicy : null,
    persistedPolicy: input.session.persistedNativeExecutionInput?.session.lifecyclePolicy,
    managedAiSelected: Boolean(input.config.managedAiRuntime), managedAiAttribution: input.config.managedAiRuntime?.attribution,
    taskOwned: Boolean(sandboxTarget?.runnerTask),
    localTarget: target?.kind !== "remote",
    remoteSandboxTarget: sandboxTarget && !sandboxTarget.runnerTask
      ? { reusableLease: sandboxTargetHasReusableLease(sandboxTarget), idleTimeoutMs: sandboxTarget.runnerIdleTimeoutMs } : undefined,
  });
}

export async function prepareAndSelectHeartbeatRuntime(
  db: Db,
  input: HeartbeatRuntimeSelectionInput,
  preparation: {
    prepareInstructions: (policy: NativeLifecyclePolicy | null) => Promise<Pick<HeartbeatRuntimeSelectionInput["config"], "runtimeConfig" | "instructionCopy">>;
    measure: <T>(phase: "instructions" | "runtime_selection", work: () => Promise<T>) => Promise<T>;
  },
): Promise<HeartbeatRuntimeSelectionResult> {
  const nativeLifecyclePolicy = resolveRuntimeLifecyclePolicy(input);
  if (input.nativeRuntimeResolution.kind === "native") {
    const preparedInstructionsPromise = preparation.measure("instructions", () =>
      preparation.prepareInstructions(nativeLifecyclePolicy),
    );
    preparedInstructionsPromise.catch(() => {});
    try {
      return await preparation.measure("runtime_selection", () => selectHeartbeatRuntime(db, {
        ...input,
        config: { ...input.config, nativeLifecyclePolicy, preparedInstructionsPromise },
      }));
    } finally {
      await preparedInstructionsPromise.catch(() => {});
    }
  }
  const prepared = await preparation.measure("instructions", () => preparation.prepareInstructions(nativeLifecyclePolicy));
  return preparation.measure("runtime_selection", () => selectHeartbeatRuntime(db, {
    ...input,
    config: { ...input.config, ...prepared, nativeLifecyclePolicy },
  }));
}

/**
 * Ours: a selection that refuses what it would send (an id or a key that holds a registered value) sends nothing, so the
 * answers this run was woken to carry (its wake-fallback deliveries) were not sent either. They fail, bounded, and the
 * person is told once (question-response-delivery.ts), rather than the answer being lost with no word. The refusal stands.
 */
export async function selectHeartbeatRuntime(db: Db, input: HeartbeatRuntimeSelectionInput): Promise<HeartbeatRuntimeSelectionResult> {
  try {
    return await selectHeartbeatRuntimeOnce(db, input);
  } catch (error) {
    const code = error instanceof Error ? error.message : "";
    // An id that holds a value fails only the carried answers whose own card holds it (withheld-answers.ts); values that
    // cannot be checked at all leave every carried answer unsent.
    if (code === PROVIDER_INPUT_ID_HOLDS_VALUE) {
      await failRefusedCarriedAnswers(db, { companyId: input.agent.companyId, runId: input.run.id });
    } else if (PROVIDER_INPUT_NOT_SENT_CODES.includes(code)) {
      await failRefusedWakeAnswers(db, { companyId: input.agent.companyId, runId: input.run.id, errorCode: code });
    }
    throw error;
  }
}

async function selectHeartbeatRuntimeOnce(db: Db, input: HeartbeatRuntimeSelectionInput): Promise<HeartbeatRuntimeSelectionResult> {
  const { run, agent, nativeRuntimeResolution, issuesSvc, runtimeEnv, beforeNativeRuntimeSelection, beforeRuntimeSelectionCommit, onAdapterEvent,
    onNativeLifecycleSelected, onProviderResourceDisposition, onNativeOwnershipHeld, stopControllerLease } = input;
  let runtimeSelectionCommitBarrier: Promise<void> | null = null;
  const awaitRuntimeSelectionCommitBarrier = () =>
    (runtimeSelectionCommitBarrier ??= beforeRuntimeSelectionCommit
      ? beforeRuntimeSelectionCommit()
      : Promise.resolve());
  const { issueContext, context, acceptedPlanContinuationWake } = input.task;
  // Ours: what the model receives is masked with every value registered for the task's runs and this run, in both
  // registries (provider-input-redaction.ts), read strictly: the task brief (title, description), the continuation,
  // the wake's comments and the saved answers below. These are provider-facing copies; the stored task, comments and
  // answers keep their text, and ids and revision receipts are not text a value can match. Only a native run with a task
  // sends them to a model (every use is in the native branch below, after its eligibility checks), so only that run reads
  // the registries; any other run keeps them as they are and reads nothing here, as before this mask.
  const providerExcerpts = input.task.providerExcerpts ?? new WeakMap();
  const maskForProvider = nativeRuntimeResolution.kind === "native" && input.task.issueRef
    ? await providerInputRedactor(db, { companyId: agent.companyId, issueId: input.task.issueRef.id, runId: run.id, providerExcerpts })
    : Object.assign(<T>(value: T): T => value, { values: [] as string[] });
  const { executionContinuation, safeWakeComments, safeWakeCommentContext, paperclipWakePayload } = maskForProvider({
    executionContinuation: input.task.executionContinuation, safeWakeComments: input.task.safeWakeComments,
    safeWakeCommentContext: input.task.safeWakeCommentContext, paperclipWakePayload: input.task.paperclipWakePayload,
  });
  // The task row: only its text (title, description); its ids, mode and status are read as they are.
  const issueRef = input.task.issueRef && { ...input.task.issueRef, title: maskForProvider(input.task.issueRef.title),
    description: maskForProvider(input.task.issueRef.description) };
  /**
   * The opening witness (nativeOpeningHumanResponses) of each answer the bootstrap or resume rendered. The input builder
   * hashes the masked rendering; the settling side (queued-interaction-response.ts, question-response-delivery.ts)
   * hashes the stored original. Where the rendering is exactly the masked original, record the original's revision, so
   * an answer that holds a registered value is still recognised as delivered. A bounded rendering keeps its own hash.
   */
  const originalOpeningWitness = async (executor: Db, witness: Record<"bootstrap" | "resume", Record<string, string>> | null) => {
    if (!witness || !issueRef) return witness;
    const ids = [...new Set([...Object.keys(witness.bootstrap ?? {}), ...Object.keys(witness.resume ?? {})])];
    if (ids.length === 0) return witness;
    const rows = await executor.select().from(issueThreadInteractions).where(and(eq(issueThreadInteractions.companyId, agent.companyId),
      eq(issueThreadInteractions.issueId, issueRef.id), inArray(issueThreadInteractions.id, ids)));
    const stripControl = (value: unknown) => JSON.parse(JSON.stringify(value, (_key, item) =>
      typeof item === "string" ? item.replace(/[\u0000-\u0008\u000b-\u001f\u007f]/g, "") : item));
    const out = { bootstrap: { ...(witness.bootstrap ?? {}) }, resume: { ...(witness.resume ?? {}) } };
    for (const row of rows) {
      const original = projectHumanInteractionResponse(row);
      if (!original) continue;
      const masked = maskForProvider(original);
      for (const branch of ["bootstrap", "resume"] as const) {
        const revision = (value: unknown) => nativeSha256(branch === "bootstrap" ? stripControl(value) : value);
        if (out[branch][row.id] === revision(masked)) out[branch][row.id] = revision(original);
      }
    }
    return out;
  };
  const { persistedNativeExecutionInput, persistedRunnerProfile, taskResumeSessionId, isFailedChatRunRetry, getFreshSessionHandoff } = input.session;
  const { persistedExecutionWorkspace, executionWorkspace, executionTarget, activeEnvironmentLease, isDotRun, projectRepositoryPaths } = input.workspace;
  const { runtimeConfig, runtimeSkillEntries, runScopedMentionedSkillKeys, instructionCopy, agentIdentity, issueAssigneeOverrides, resolvedConfig, managedAiRuntime } = input.config;
  const runOptions = input.recovery;
  const { providerTraceRequested, providerTraceCapture } = input.trace;
  const sshAuthority = readRemoteWorkspaceAuthority(persistedExecutionWorkspace?.metadata);
  if (!isDotRun) assertEphemeralNativeRuntime(nativeRuntimeResolution.kind === "native", {
    adapterType: agent.adapterType,
    environmentDriver: executionTarget?.kind === "remote" ? executionTarget.transport : null,
    remoteAuthority: Boolean(sshAuthority?.location && executionTarget?.kind === "remote" && executionTarget.transport === "ssh"
      && persistedExecutionWorkspace?.companyId === agent.companyId && sshAuthority.writerRunId === run.id
      && executionTarget.spec.remoteCwd === executionTarget.remoteCwd
      && sshAuthority.location.environmentId === executionTarget.environmentId
      && sshAuthority.location.leaseId === executionTarget.leaseId),
    remoteCwd: executionTarget?.kind === "remote" ? executionTarget.remoteCwd : null,
    authorityCwd: sshAuthority?.location?.remoteCwd ?? null,
  });
  let nativeExecution: NativeExecutionInput | null = null;
  // Delivered continuation messages per built task prompt, reported by the builder.
  const deliveredContinuationByPrompt = new Map<string, { delivered: Record<string, string>; bootstrap: Record<string, string>; history: OpeningHistoryReceipt }>();
  // The assignment digest each built opening records as the brief its session holds (nativeAssignmentDigestToRecord).
  const deliveredAssignmentDigestByPrompt = new Map<string, string | null>();
  // Fork: the decisions each built opening was prepared with (new-decision.fork.ts).
  const toldDecisionsByPrompt = new Map<string, string[] | null>();
  const openingResponsesByPrompt = new Map<string, Record<"bootstrap" | "resume", Record<string, string>>>();
  let toolRefreshOnResume: boolean | undefined;
  let piLegacyMcpDigest: string | undefined;
  let allowPiConnectionNotice: ReadonlyArray<ConnectionReplay> | undefined;
  let allowPiInstructionRecovery: boolean | undefined;
  let allowPiSkillRecovery: boolean | undefined;
  let allowPiSettingsRecovery: boolean | undefined;
  let getNativeFreshSessionHandoff: NativeSessionHandoffLoader | undefined;
  let nativeRunnerInstanceId: string | null = null;
  let brandNewNativeSession = false;
  let pluginTaskDescription = activeEnvironmentLease?.pluginTaskDescription;
  let nativeWorkspaceSync: Awaited<ReturnType<typeof prepareNativeWorkspaceSync>> = null;
  let providerResourceDispositionForRun: ProviderResourceDisposition | undefined;
  if (nativeRuntimeResolution.kind === "native") {
    if (!issueRef) {
      throw new Error("native_runtime_ineligible: issue is required");
    }
    if (run.runtimeMode !== "native" && agent.adapterType === "paperclip_runner"
      && executionTarget?.kind !== "remote"
      && nativeRuntimeResolution.profile.backend !== "cursor_cloud_api"
      && nativeRuntimeResolution.profile.backend !== "claude_managed_agents_api"
      && nativeRuntimeResolution.profile.backend !== "aws_agentcore_harness_api"
      && nativeRuntimeResolution.profile.backend !== "azure_foundry_agent_api") {
      assertPaperclipRunnerBinaryConfiguration();
    }
    const nativeExecutionWorkspaceId =
      persistedNativeExecutionInput?.provider.kind === "cursor_cloud"
        // Older Cursor runs keep their admitted binding identity. Their task
        // files and Computer are not part of the recovered API controller.
        ? persistedNativeExecutionInput.binding.executionWorkspaceId
        : persistedExecutionWorkspace?.id ?? run.id;
    const nativeReviewContext = readNativeReviewAssignmentContext(context);
    const nativeReview = nativeReviewContext
      ? await measureRunPhase("runtime_selection.review", () => getNativeReviewAssignment(db, {
          companyId: agent.companyId, issueId: issueRef.id, agentId: agent.id,
          contextSnapshot: nativeReviewContext,
        }))
      : null;
    if (nativeReviewContext && !nativeReview) throw new Error("native_review_assignment_no_longer_available");
    const nativeReviewRequest = nativeReview
      ? buildNativeReviewRequest({
          title: nativeReview.interaction.title,
          summary: nativeReview.interaction.summary,
          payload: nativeReview.interaction.payload,
        })
      : null;
    // Only a server-verified human resolution may supply a current answer
    // reference. Tool/agent results and generated summaries stay evidence.
    const currentHumanResponseId = !nativeReviewRequest
      ? executionContinuation?.humanResponses?.find(
          (response) => response.id === executionContinuation.trigger.interactionId,
        )?.id
      : undefined;
    const immediateCompletion = (() => {
      if (nativeReviewRequest) return { requests: [nativeReviewRequest], sources: [null] };
      const { requests, sources } = nativeCompletionRequestsWithSources(
        safeWakeComments.length > 0
          ? safeWakeComments
          : safeWakeCommentContext?.body
            ? [safeWakeCommentContext]
            : [],
        {
          requiredFullWakeCommentCount:
            paperclipWakePayload?.fallbackFetchNeeded === true &&
            CHAT_PROVIDERS.some(
              (provider) =>
                provider ===
                paperclipWakePayload.externalChatProvider,
            ) &&
            Array.isArray(paperclipWakePayload.commentIds)
              ? paperclipWakePayload.commentIds.length
              : undefined,
        },
      );
      // Preserve every admitted pending chat request while also
      // retaining newer user direction materialized by recovery.
      // A file-only wake must not inherit an old task objective.
      // Fork: the current request is the one that the continuation names. The newest message can be one that its sender stopped:
      // that is told with a note, and is nothing that this turn has to fulfil.
      const currentRequest = executionContinuation?.objectiveSource;
      const latestComment = executionContinuation?.objective === NO_REQUEST_LEFT || (currentRequest && currentRequest.kind !== "comment") ? undefined
        : executionContinuation?.messages.findLast(
          (message) =>
            message.authorType === "user" &&
            !message.createdByRunId &&
            !message.deleted &&
            message.body.trim().length > 0 &&
            (!currentRequest || message.id === currentRequest.id),
        );
      const latestRequest = latestComment?.body;
      // The same comment can arrive both ways: the wake's inline copy is cut to 4,000 characters
      // (run-preparation.ts MAX_INLINE_WAKE_COMMENT_BODY_CHARS) while the continuation keeps the full body.
      // Match by comment id as well as text, or a long message becomes a second criterion carrying its
      // whole body (tracker #25803).
      const wakeCommentIds = new Set(
        (safeWakeComments.length > 0 ? safeWakeComments : safeWakeCommentContext ? [safeWakeCommentContext] : [])
          .map((comment) => comment.id)
          .filter((id): id is string => typeof id === "string" && id.length > 0),
      );
      const latestRequestText = latestRequest ? trimMessageBody(latestRequest) : "";
      if (
        latestRequest &&
        !wakeCommentIds.has(latestComment!.id) &&
        !requests.some(
          (request) => request === latestRequestText,
        )
      ) {
        requests.push(latestRequestText);
        sources.push(nativeCompletionSource("comment", latestComment!.id, latestRequest));
      }
      return { requests: requests.length > 0 ? requests : undefined, sources };
    })();
    const effectiveLifecyclePolicy = input.config.nativeLifecyclePolicy ?? resolveRuntimeLifecyclePolicy(input)!;
    if (
      effectiveLifecyclePolicy.mode === "warm" &&
      executionTarget?.kind === "remote" &&
      executionTarget.transport === "sandbox" &&
      (executionTarget.reusableLeaseConfigured !== true ||
        executionTarget.effectiveCapabilities?.reusableLeases !== true)
    ) {
      throw new Error("runner_warm_environment_requires_reusable_lease");
    }
    // Rebuilding a default contract is not a change in user direction.
    // In particular, an upgraded checkpoint may have an intentionally
    // authored contract and no continuation envelope yet.
    const loadCompletionContract = async () => {
      if (run.completionContractId && persistedNativeExecutionInput) {
        const persistedContract = await measureRunPhase("runtime_selection.contract_read", () => db
          .select()
          .from(completionContracts)
          .where(
            and(
              eq(completionContracts.id, run.completionContractId!),
              eq(completionContracts.companyId, agent.companyId),
              eq(completionContracts.issueId, issueRef.id),
            ),
          )
          .limit(1)
          .then((rows) => rows[0] ?? null));
        if (persistedContract) {
          return {
            row: persistedContract,
            contract: persistedContract.contractJson as never,
          };
        }
      }
      return measureRunPhase("runtime_selection.contract_ensure", () => ensureNativeCompletionContract({
        db,
        companyId: agent.companyId,
        issue: issueRef,
        actorId: agent.id,
        immediateRequest:
          nativeReviewRequest ?? (currentHumanResponseId
            ? null
            : executionContinuation?.objective ?? safeWakeCommentContext?.body ?? null),
        immediateRequestSource: nativeImmediateObjectiveSource({
          issueId: issueRef.id,
          objectiveSource: executionContinuation?.objectiveSource,
          excluded: Boolean(nativeReviewRequest || currentHumanResponseId),
        }),
        humanResponseId: currentHumanResponseId,
        immediateRequests: immediateCompletion.requests,
        immediateRequestSources: immediateCompletion.sources,
      }));
    };
    const loadResumeState = async () => {
      const portableLease = activeEnvironmentLease?.lease;
      const runnerTask = executionTarget?.kind === "remote" && executionTarget.transport === "sandbox" &&
        executionTarget.leaseId === portableLease?.id ? executionTarget.runnerTask : undefined;
      const needProviderEvidenceKnown = Boolean(run.nativeSessionId || persistedNativeExecutionInput);
      const speculativeSessionId = isDotRun ? null : (run.nativeSessionId ?? taskResumeSessionId ?? null);
      // Fork: this start keeps the conversation of the last good turn. A start that fell in between is not its source.
      const passFallenStarts = context.preTurnRetrySession != null || typeof context.crashStartKept === "string";
      const canSpeculateResumeRun = Boolean(speculativeSessionId && isUnusedNativeSessionBootstrap(run, false));
      const readProviderEvidence = () => measureRunPhase("runtime_selection.resume", () => db
        .select({ id: heartbeatRunEvents.id })
        .from(heartbeatRunEvents)
        .where(
          and(
            eq(heartbeatRunEvents.runId, run.id),
            inArray(heartbeatRunEvents.eventType, [
              "harness.ready",
              "session.started",
              "session.resumed",
              "session.updated",
              "turn.started",
              "provider.event",
              "provider.rpc_result",
            ]),
          ),
        )
        .limit(1)
        .then((rows) => rows.length > 0));
      const [portable, legacyRetrySource, knownProviderEvidence, speculativePreviousNativeRun] = await Promise.all([
        portableLease && runnerTask ? readPortableTaskReseed(db, {
          companyId: agent.companyId, runId: run.id, lease: portableLease, description: pluginTaskDescription,
          runnerTask,
        }) : Promise.resolve(null),
        // An exact crash resume requires the task's current pointer. Reset Sessions
        // removes that authority even though retryOfRunId still names a checkpoint.
        run.retryOfRunId && !isFailedChatRunRetry && context.requireSameSession !== true && context.preTurnRetrySession == null
          ? measureRunPhase("runtime_selection.resume", () => db
              .select({
                id: heartbeatRuns.id,
                companyId: heartbeatRuns.companyId,
                agentId: heartbeatRuns.agentId,
                runnerInstanceId: heartbeatRuns.runnerInstanceId,
                nativeSessionId: heartbeatRuns.nativeSessionId,
                runnerProfileJson: heartbeatRuns.runnerProfileJson,
                runtimeMode: heartbeatRuns.runtimeMode,
                status: heartbeatRuns.status,
              })
              .from(heartbeatRuns)
              .where(
                and(
                  eq(heartbeatRuns.id, run.retryOfRunId!),
                  eq(heartbeatRuns.companyId, agent.companyId),
                  eq(heartbeatRuns.agentId, agent.id),
                ),
              )
              .limit(1)
              .then((rows) => rows[0] ?? null))
          : Promise.resolve(null),
        needProviderEvidenceKnown ? readProviderEvidence() : Promise.resolve(false),
        canSpeculateResumeRun
          ? measureRunPhase("runtime_selection.resume", () => findNativeSessionResumeRun(db, {
              companyId: agent.companyId,
              agentId: agent.id,
              issueId: issueRef.id,
              normalizedSessionId: speculativeSessionId!,
              currentRunId: run.id,
              beforeCreatedAt: run.createdAt,
              passFallenStarts,
            }))
          : Promise.resolve(null),
      ]);
      const reseed = portable?.reseed;
      if (reseed && run.nativeSessionId && (!reseed.previousSessionId || run.nativeSessionId === reseed.previousSessionId ||
          persistedNativeExecutionInput?.session.normalizedSessionId !== run.nativeSessionId)) {
        throw new Error("native_portable_reseed_session_already_attached");
      }
      const reseedPortableSession = Boolean(reseed);
      const nativeBootstrapHasProviderEvidence = needProviderEvidenceKnown
        ? knownProviderEvidence
        : legacyRetrySource
          ? await readProviderEvidence()
          : false;
      const compatibleLegacyRetrySource =
        !managedAiRuntime && !isConversation(issueContext) && context.forceFreshSession !== true && isUnusedLegacyNativeRetryReplacement({
          replacement: run,
          source: legacyRetrySource,
          hasProviderEvents: nativeBootstrapHasProviderEvidence,
        })
          ? legacyRetrySource
          : null;
      const legacyRetrySessionId =
        compatibleLegacyRetrySource?.nativeSessionId;
      const resumableTaskSessionId = reseedPortableSession || isDotRun ? null : taskResumeSessionId ?? legacyRetrySessionId ?? null;
      const requestedNativeSessionId =
        run.nativeSessionId ?? resumableTaskSessionId;
      const needsPreviousNativeRun = Boolean(
        requestedNativeSessionId &&
        isUnusedNativeSessionBootstrap(
          run,
          nativeBootstrapHasProviderEvidence,
        ),
      );
      const previousNativeRun = !needsPreviousNativeRun
        ? null
        : canSpeculateResumeRun && requestedNativeSessionId === speculativeSessionId
          ? speculativePreviousNativeRun
          : await measureRunPhase("runtime_selection.resume", () => findNativeSessionResumeRun(db, {
              companyId: agent.companyId,
              agentId: agent.id,
              issueId: issueRef.id,
              normalizedSessionId: requestedNativeSessionId!,
              currentRunId: run.id,
              beforeCreatedAt: run.createdAt,
              passFallenStarts,
            }));
      // Fork: the stock selector must independently find the pinned writer.
      // A late turn on the failed follower cannot promote its staged copy.
      const retry = parseObject(persistedRunnerProfile.personRetryCheckpoint);
      if (retry.digest && previousNativeRun && (previousNativeRun.id !== retry.writerId ||
        nativeSha256(previousNativeRun.runnerProfileJson.sessionCheckpoint) !== retry.writerDigest ||
        nativeSha256(await checkpointEvents(db, agent.companyId, [previousNativeRun.id])) !== retry.writerEventsDigest)) {
        return { portable, nativeBootstrapHasProviderEvidence, resumableTaskSessionId: null, previousNativeRun: null };
      }
      return { portable, nativeBootstrapHasProviderEvidence, resumableTaskSessionId, previousNativeRun };
    };
    const executionMode =
      issueRef.workMode === "planning" && !isConversation(issueContext) && !acceptedPlanContinuationWake
        ? ("plan" as const)
        : ("default" as const);
    const runnerAdapterConfig = parseObject(agent.adapterConfig);
    const interactionId = readNonEmptyString(context.interactionId);
    const precomputedCodexModel = (() => {
      if (persistedNativeExecutionInput || agent.adapterType !== "paperclip_runner" || nativeRuntimeResolution.profile.backend !== "codex_app_server") {
        return null;
      }
      const projected = projectPaperclipRunnerTaskConfig(
        nativeRuntimeResolution.profile.backend,
        agent.adapterConfig,
        issueAssigneeOverrides?.adapterConfig,
        managedAiRuntime ? readNonEmptyString(resolvedConfig.model) ?? undefined : undefined,
      );
      const homeMode = runtimeConfig.homeMode === "preconfigured" && executionTarget?.kind === "remote" && executionTarget.transport === "ssh"
        && !supportsPaperclipRunnerPreconfiguredHome(projected, { companyId: agent.companyId })
        ? "isolated" : runtimeConfig.homeMode;
      const cfg = homeMode !== undefined ? { ...parseObject(projected), homeMode } : projected;
      const requested = resolvePaperclipRunnerNativeProviderInput({
        companyId: agent.companyId,
        backend: nativeRuntimeResolution.profile.backend,
        adapterConfig: cfg,
      });
      return requested.provider === "codex" ? { model: requested.model } : null;
    })();
    const loadFreshReadOnlyInputs = () => Promise.allSettled([
      nativeRuntimeResolution.profile.backend === "claude_managed_agents_api"
        ? measureRunPhase("runtime_selection.profile", () => managedAgentProfileService(db).requireQualified(
            agent.companyId,
            readNonEmptyString(runnerAdapterConfig.managedProfileId) ?? "",
          ))
        : Promise.resolve(null),
      nativeRuntimeResolution.profile.backend === "aws_agentcore_harness_api"
        ? measureRunPhase("runtime_selection.profile", () => remoteAgentProfileService(db).requireQualified(
            agent.companyId,
            readNonEmptyString(runnerAdapterConfig.agentCoreProfileId) ?? "",
            "aws_bedrock_agentcore_harness",
          ))
        : Promise.resolve(null),
      executionMode === "plan"
        ? documentService(db).getIssueDocumentByKey(issueRef.id, "plan")
        : Promise.resolve(null),
      executionMode === "plan"
        ? buildPlanReviewContext({
            db,
            maskForProvider, providerExcerpts,
            companyId: agent.companyId,
            issueId: issueRef.id,
            issueWorkMode: issueRef.workMode,
            interactionId,
          })
        : Promise.resolve(null),
      persistedExecutionWorkspace?.metadata?.nativeWorkspaceMigration
        ? measureRunPhase("runtime_selection.workspace_migration", () =>
            readNativeWorkspaceMigration(db, { companyId: agent.companyId, id: nativeExecutionWorkspaceId }),
          )
        : Promise.resolve(null),
      precomputedCodexModel
        ? measureRunPhase("runtime_selection.codex_cli_version", () => readRemoteCodexModelCliVersion({
            model: precomputedCodexModel.model,
            target: executionTarget,
            remoteCodexPath: runtimeEnv.PAPERCLIP_RUNNER_REMOTE_CODEX_PATH,
            remoteCodexNpmSpec: runtimeEnv.PAPERCLIP_RUNNER_REMOTE_CODEX_NPM_SPEC,
          }))
        : Promise.resolve(null),
      nativeRuntimeResolution.profile.backend === "muse_external"
        ? museRunnerBroker(db).snapshot(agent.companyId, agent.id, String(runnerAdapterConfig.museBindingId ?? ""))
        : Promise.resolve(undefined),
      ["openai_dot_mcp", "grok_bot_mcp"].includes(nativeRuntimeResolution.profile.backend)
        ? dotRunnerBroker(db).snapshot(
            agent.companyId,
            agent.id,
            String(runnerAdapterConfig[nativeRuntimeResolution.profile.backend === "grok_bot_mcp" ? "externalBindingId" : "dotBindingId"] ?? ""),
            nativeRuntimeResolution.profile.backend === "grok_bot_mcp" ? "grok_bot" : "openai_dot",
          )
        : Promise.resolve(undefined),
      nativeRuntimeResolution.profile.backend === "azure_foundry_agent_api"
        ? measureRunPhase("runtime_selection.profile", () =>
            authorizeCompanyMicrosoftFoundryConnection(db, {
              companyId: agent.companyId,
              connectionId: readNonEmptyString(runnerAdapterConfig.connectionId) ?? "",
              userId: run.responsibleUserId ?? null,
              agentId: agent.id,
              allowSystemSharedWithoutUser: !run.responsibleUserId,
            }).then((authorized) => ({
              id: authorized.connectionId,
              projectEndpoint: authorized.parsedEndpoint.projectEndpoint,
            })),
          )
        : Promise.resolve(null),
    ]);
    // Fork: before anything is chosen from the newest turn, be sure that it can still be opened.
    const savedSessionId = run.nativeSessionId ?? taskResumeSessionId;
    if (savedSessionId && !isDotRun && !persistedNativeExecutionInput && context.forceFreshSession !== true && isUnusedNativeSessionBootstrap(run, false)) {
      const { goBackToLastSavedTurn } = await import("../native-runtime/last-saved-turn.fork.js");
      await goBackToLastSavedTurn(db, { companyId: agent.companyId, agentId: agent.id, issueId: issueRef.id, sessionId: savedSessionId, runId: run.id, context,
        createdAt: run.createdAt, target: executionTarget, inspect: input.workspace.inspectLease, prepared: input.config.preparedInstructionsPromise, signal: input.workspace.signal });
    }
    const resumeStatePromise = loadResumeState();
    const readOnlyInputsPromise = persistedNativeExecutionInput ? Promise.resolve(null) : loadFreshReadOnlyInputs();
    resumeStatePromise.catch(() => {});
    readOnlyInputsPromise.catch(() => {});
    let preparedInstructions: Pick<HeartbeatRuntimeSelectionInput["config"], "runtimeConfig" | "instructionCopy">;
    try {
      preparedInstructions = input.config.preparedInstructionsPromise
        ? await input.config.preparedInstructionsPromise
        : { runtimeConfig, instructionCopy };
      // Await the run-start barrier (run_output, run started event, workspace
      // validation) before any runtime-selection DB write (completion contract,
      // Antigravity swarm state, skill staging, or heartbeat_runs update).
      await awaitRuntimeSelectionCommitBarrier();
    } catch (error) {
      await Promise.allSettled([resumeStatePromise, readOnlyInputsPromise]);
      throw error;
    }
    const preparedRuntimeConfig = preparedInstructions.runtimeConfig;
    const preparedInstructionCopy = preparedInstructions.instructionCopy;
    const loadFreshPostInstructionInputs = () => Promise.allSettled([
      context[EXTERNAL_CHAT_QUESTION_RESPONSE_KEY]
        ? measureRunPhase("runtime_selection.interactions", () => materializeExternalChatQuestionResponseInput({
            db,
            binding: {
              companyId: agent.companyId,
              issueId: issueRef.id,
              runId: run.id,
              agentId: agent.id,
            },
            contextSnapshot: context,
          }))
        : measureRunPhase("runtime_selection.interactions", async () => {
          // Ours: what a start that failed, or that the person's own parking held off, didn't bring (answers-not-brought.fork.ts). An outside chat's
          // answer has a delivery of its own.
          const owed = context[EXTERNAL_CHAT_QUESTION_RESPONSE_KEY] ? null : await answersNotBrought(db,
            { companyId: agent.companyId, issueId: issueRef.id, agentId: agent.id, runId: run.id });
          if (owed?.messageIds.length) {
            const own = Array.isArray(context.carriedQuestionCommentIds) ? context.carriedQuestionCommentIds : [];
            context.carriedQuestionCommentIds = [...new Set([...own, ...owed.messageIds])];
            await db.update(heartbeatRuns).set({ contextSnapshot: sql`coalesce(${heartbeatRuns.contextSnapshot}, '{}'::jsonb) || ${JSON.stringify({
              carriedQuestionCommentIds: context.carriedQuestionCommentIds })}::jsonb` }).where(and(eq(heartbeatRuns.companyId, agent.companyId), eq(heartbeatRuns.id, run.id)));
          }
          return materializeNativeInteractionResponses({
            db,
            companyId: agent.companyId,
            issueId: issueRef.id,
            runId: run.id,
            agentId: agent.id,
            interactionIds: [
              ...new Set([
                ...(interactionId ? [interactionId] : []),
                ...(Array.isArray(context.interactionIds) ? context.interactionIds.filter(
                  (id): id is string => typeof id === "string",
                ) : []),
                ...(owed?.cardIds ?? []),
              ]),
            ],
          });
        }),
      measureRunPhase("runtime_selection.runtime_context", () => buildNativeRuntimeContext({
        appTools: nativeReview || issueRef.workMode === "skill_test" ||
          ["grok_bot_mcp", "muse_external"].includes(nativeRuntimeResolution.profile.backend) ? "disabled" : "live",
        db,
        agent,
        runId: run.id,
        runtimeConfig: preparedRuntimeConfig,
        runtimeSkillEntries,
        instructionWorkingCopy: preparedInstructionCopy ? { rootPath: preparedInstructionCopy.executionRoot, entryPath: preparedInstructionCopy.entryFile, ...(isAgentDirectoryCopy(preparedInstructionCopy) ? { kind: "agent_files" as const } : {}) } : undefined,
      })),
      agent.adapterType === "paperclip_runner"
        ? measureRunPhase("runtime_selection.antigravity_swarm", () =>
            resolveAntigravitySwarmRun(db, {
              companyId: agent.companyId, issueId: issueRef.id, runId: run.id, retryOfRunId: run.retryOfRunId, agent,
              context, remote: executionTarget?.kind === "remote", planning: executionMode === "plan", workMode: issueRef.workMode ?? null,
            }),
          )
        : Promise.resolve(false as const),
    ]);
    const [resumeStateResult, readOnlyInputsResult, completionContractResult, postInstructionInputsResult] = await Promise.allSettled([
      resumeStatePromise,
      readOnlyInputsPromise,
      loadCompletionContract(),
      persistedNativeExecutionInput ? Promise.resolve(null) : loadFreshPostInstructionInputs(),
    ]);
    if (resumeStateResult.status === "rejected") throw resumeStateResult.reason;
    if (readOnlyInputsResult.status === "rejected") throw readOnlyInputsResult.reason;
    if (completionContractResult.status === "rejected") throw completionContractResult.reason;
    if (postInstructionInputsResult.status === "rejected") throw postInstructionInputsResult.reason;
    const completionContract = completionContractResult.value;
    const { portable, nativeBootstrapHasProviderEvidence, resumableTaskSessionId, previousNativeRun } = resumeStateResult.value;
    const requestedNativeSessionId =
      run.nativeSessionId ?? resumableTaskSessionId;
    // The wake requests an exact resume; the committed watchdog delivery authorizes it.
    const keepPreTurnSession = context.preTurnRetrySession != null;
    const crash = context.requireSameSession === true
      ? await readKeptPiCrash(db, { companyId: agent.companyId, agentId: agent.id, issueId: issueRef.id, runId: run.id }) : undefined;
    if (portable) pluginTaskDescription = portable.description;
    nativeRunnerInstanceId =
      previousNativeRun?.runnerInstanceId &&
      previousNativeRun.nativeSessionId ===
        (run.nativeSessionId ?? resumableTaskSessionId)
        ? previousNativeRun.runnerInstanceId
        : (run.runnerInstanceId ?? randomUUID());
    let nativeSessionId =
      run.nativeSessionId ?? resumableTaskSessionId ?? randomUUID();
    let nativeResumeCheckpoint: ReturnType<
      typeof rebindNativeSessionCheckpoint
    > = null;
    const persistedProfile = persistedRunnerProfile;
    // Also for a run started again on its saved input: it can open a new conversation too. The Runner asks for the handoff
    // only then, never for a conversation it recovered.
    // The handoff masks its own text with the same strict union (native-session-handoff.ts).
    getNativeFreshSessionHandoff = nativeReviewRequest ? undefined : getFreshSessionHandoff;
    if (persistedNativeExecutionInput) {
      nativeExecution = persistedNativeExecutionInput;
      toolRefreshOnResume = persistedProfile.nativeToolRefreshOnResume === true;
      if (
        nativeExecution.binding.companyId !== agent.companyId ||
        nativeExecution.binding.runId !== run.id ||
        nativeExecution.binding.issueId !== issueRef.id ||
        nativeExecution.binding.agentId !== agent.id ||
        nativeExecution.binding.executionWorkspaceId !==
          nativeExecutionWorkspaceId ||
        nativeExecution.completionContract.id !==
          completionContract.row.id ||
        nativeExecution.completionContract.sha256 !==
          completionContract.row.canonicalSha256
      )
        throw new Error(
          "native_execution_input_persisted_binding_mismatch",
        );
      if ("runtimeContext" in nativeExecution) {
        const savedVersions = parseObject(run.contextSnapshot?.skillVersions);
        const currentEntries = new Map(runtimeSkillEntries.map(entry => [entry.key, entry]));
        const savedSkills = nativeExecution.runtimeContext.skills.filter(skill =>
          Object.prototype.hasOwnProperty.call(savedVersions, skill.key));
        if (savedSkills.some(skill => !currentEntries.has(skill.key))) {
          throw new ConfigurationIncompleteFailure("Project skill access changed while this execution was suspended. Restore access or start a new execution.", {
            configurationIncomplete: { reason: "skill_access_changed", actionUrl: "/skills" },
          });
        }
        const unprepared = savedSkills.find(skill => currentEntries.get(skill.key)?.sourceStatus === "missing");
        if (unprepared) {
          const detail = currentEntries.get(unprepared.key)?.missingDetail?.trim() || "its saved files are unavailable";
          throw new Error(`Saved skill "${unprepared.key}" could not be prepared for this resumed execution: ${detail}`);
        }
      }
      // Recover only the originally admitted request. A stored idle
      // checkpoint can precede an already-started provider turn, so even
      // apparent idleness is not authority to rewrite its contract.
      // Newer user direction retains its separate durable wakeup cause.
      // A failed pre-bootstrap attempt may have persisted its immutable
      // input before discovering that lastRunId no longer names this
      // session. Restore only an exactly compatible prior checkpoint;
      // never rewrite the admitted input or skip current provider work.
      if (
        previousNativeRun &&
        isUnusedNativeSessionBootstrap(
          run,
          nativeBootstrapHasProviderEvidence,
        )
      ) {
        nativeResumeCheckpoint = rebindNativeSessionCheckpoint({
          previousRun: previousNativeRun,
          currentExecution: nativeExecution,
          executionTargetKind: executionTarget?.kind ?? "local",
          codeModeEnabled: input.config.codeModeEnabled === true,
        interactiveDecisionViewsEnabled: input.config.interactiveDecisionViewsEnabled === true,
          lockedCurrentToolContractFingerprint: persistedProfile.nativeToolContractFingerprint,
          requireSameSession: keepPreTurnSession || crash !== undefined, keptPiCrash: crash,
        });
      }
      if (nativeExecution.provider.kind === "claude_managed") {
        const recoveryProfileId = nativeExecution.provider.managedProfile.profileId;
        const recoveryProfile = await measureRunPhase("runtime_selection.profile", () => managedAgentProfileService(
          db,
        ).requireQualified(
          agent.companyId,
          recoveryProfileId,
        ));
        assertManagedProfileRecoveryBinding({
          adapterConfig: agent.adapterConfig,
          snapshot: nativeExecution.provider.managedProfile,
          stored: recoveryProfile,
        });
      }
      if (nativeExecution.provider.kind === "aws_agentcore") {
        const recoveryProfileId = nativeExecution.provider.agentCoreProfile.profileId;
        const recoveryProfile = await measureRunPhase("runtime_selection.profile", () => remoteAgentProfileService(
          db,
        ).requireQualified(
          agent.companyId,
          recoveryProfileId,
          "aws_bedrock_agentcore_harness",
        ));
        assertAgentCoreProfileRecoveryBinding({
          snapshot: nativeExecution.provider.agentCoreProfile,
          stored: recoveryProfile,
        });
      }
      if (nativeExecution.provider.kind === "azure_foundry") {
        const recoveryConnectionId = nativeExecution.provider.azureFoundryProfile.connectionId;
        const recoveryEndpoint = nativeExecution.provider.azureFoundryProfile.projectEndpoint;
        const recoveryConnection = await measureRunPhase("runtime_selection.profile", () =>
          authorizeCompanyMicrosoftFoundryConnection(db, {
            companyId: agent.companyId,
            connectionId: recoveryConnectionId,
            userId: run.responsibleUserId ?? null,
            agentId: agent.id,
            allowSystemSharedWithoutUser: !run.responsibleUserId,
          }),
        );
        if (recoveryConnection.parsedEndpoint.projectEndpoint !== recoveryEndpoint) {
          throw new PaperclipRunnerProviderProfileError(
            "paperclip_runner_azure_foundry_recovery_endpoint_mismatch",
            "The persisted Microsoft Foundry project endpoint no longer matches the company connection.",
          );
        }
      }
    } else {
      const [
        managedProfileResult,
        agentCoreProfileResult,
        pinnedPlanResult,
        pinnedReviewContextResult,
        workspaceMigrationResult,
        codexCliVersionResult,
        museBindingResult,
        dotBindingResult,
        azureFoundryConnectionResult,
      ] = readOnlyInputsResult.value!;
      const [
        interactionResponsesResult,
        nativeRuntimeContextResult,
        antigravitySwarmResult,
      ] = postInstructionInputsResult.value!;
      // Ours: each answer masked on its own; one whose ids hold a registered value is left out (withheld-answers.ts).
      const verifiedResponses = unwrapSettled(interactionResponsesResult);
      const interactionResponses = await sendableInteractionResponses(db, maskForProvider, verifiedResponses,
        { companyId: agent.companyId, issueId: issueRef.id, runId: run.id });
      const latest = verifiedResponses.at(-1);
      const withheldExternalChatAnswer = Boolean(context[EXTERNAL_CHAT_QUESTION_RESPONSE_KEY] && interactionId
        && latest?.interactionId === interactionId && latest.kind === "ask_user_questions" && latest.response.status === "answered"
        && !interactionResponses.some(response => response.interactionId === interactionId));
      const managedProfile = unwrapSettled(managedProfileResult);
      const agentCoreProfile = unwrapSettled(agentCoreProfileResult);
      const pinnedPlan = unwrapSettled(pinnedPlanResult);
      const pinnedReviewContext = unwrapSettled(pinnedReviewContextResult);
      const museBinding = unwrapSettled(museBindingResult);
      const dotBinding = unwrapSettled(dotBindingResult);
      const azureFoundryConnection = unwrapSettled(azureFoundryConnectionResult);
      const nativeRuntimeContext = unwrapSettled(nativeRuntimeContextResult);
      const workspaceMigration = unwrapSettled(workspaceMigrationResult);
      const antigravitySwarm = unwrapSettled(antigravitySwarmResult);
      const preloadedCodexCliVersion = unwrapSettled(codexCliVersionResult);
      if (managedProfile) {
        const rawApiKeyBinding = parseObject(
          runnerAdapterConfig.env,
        ).ANTHROPIC_API_KEY;
        const boundSecretId =
          typeof rawApiKeyBinding === "object" &&
          rawApiKeyBinding !== null
            ? readNonEmptyString(
                (rawApiKeyBinding as Record<string, unknown>).secretId,
              )
            : null;
        if (boundSecretId !== managedProfile.apiKeySecretId) {
          throw new ConfigurationIncompleteFailure(
            "configuration incomplete: Claude Managed profile API key is not bound at env.ANTHROPIC_API_KEY",
            {
              configurationIncomplete: {
                reason: "managed_agent_profile_secret_binding_mismatch",
                companyId: agent.companyId,
                agentId: agent.id,
                profileId: managedProfile.id,
                requiredEnvKeys: ["ANTHROPIC_API_KEY"],
              },
            },
          );
        }
      }
      // The plan's text and its review context (a person's annotations, selected text, rejection reasons) are masked;
      // planningContext.sha256 below stays the stored plan's receipt.
      const storedPlanMarkdown = pinnedPlan?.body ?? "";
      const pinnedPlanMarkdown = maskForProvider(storedPlanMarkdown);
      const projectedNativeProviderConfig = nativeRuntimeResolution.profile.backend === "cursor_cloud_api"
        || nativeRuntimeResolution.profile.backend === "codex_app_server"
        || (nativeRuntimeResolution.profile.backend === "acpx_runtime" && ["claude_local", "grok_local"].includes(agentHarnessType(agent.adapterType, parseObject(agent.adapterConfig))))
        || nativeRuntimeResolution.profile.backend === "opencode_server"
        || nativeRuntimeResolution.profile.backend === "pi_rpc"
        || (nativeRuntimeResolution.profile.backend === "acpx_runtime"
          && (parseObject(agent.adapterConfig).acpxAgent === "copilot"
            || parseObject(agent.adapterConfig).acpxAgent === "antigravity"))
        ? projectPaperclipRunnerTaskConfig(
            nativeRuntimeResolution.profile.backend,
            agent.adapterConfig,
            issueAssigneeOverrides?.adapterConfig,
            managedAiRuntime ? readNonEmptyString(resolvedConfig.model) ?? undefined : undefined,
          )
        : agent.adapterConfig;
      const runnerHomeMode = preparedRuntimeConfig.homeMode === "preconfigured" && executionTarget?.kind === "remote" && executionTarget.transport === "ssh"
        && !supportsPaperclipRunnerPreconfiguredHome(projectedNativeProviderConfig, { companyId: agent.companyId })
        ? "isolated" : preparedRuntimeConfig.homeMode;
      const nativeProviderConfig = agent.adapterType === "paperclip_runner" && runnerHomeMode !== undefined
        ? { ...parseObject(projectedNativeProviderConfig), homeMode: runnerHomeMode }
        : projectedNativeProviderConfig;
      const requestedNativeProvider = resolvePaperclipRunnerNativeProviderInput({
        companyId: agent.companyId,
        backend: nativeRuntimeResolution.profile.backend,
        adapterConfig: nativeProviderConfig, managedProfile, agentCoreProfile, dotBinding, museBinding, azureFoundryConnection,
      });
      const codexCliVersion = agent.adapterType === "paperclip_runner" && requestedNativeProvider.provider === "codex"
        ? precomputedCodexModel && requestedNativeProvider.model === precomputedCodexModel.model
          ? preloadedCodexCliVersion
          : await measureRunPhase("runtime_selection.codex_cli_version", () => readRemoteCodexModelCliVersion({
              model: requestedNativeProvider.model,
              target: executionTarget,
              remoteCodexPath: runtimeEnv.PAPERCLIP_RUNNER_REMOTE_CODEX_PATH,
              remoteCodexNpmSpec: runtimeEnv.PAPERCLIP_RUNNER_REMOTE_CODEX_NPM_SPEC,
            }))
        : null;
      const nativeProvider = codexCliVersion
        ? resolvePaperclipRunnerNativeProviderInput({
            companyId: agent.companyId,
            backend: nativeRuntimeResolution.profile.backend,
            adapterConfig: nativeProviderConfig, codexCliVersion, managedProfile, agentCoreProfile, dotBinding, museBinding, azureFoundryConnection,
          }) : requestedNativeProvider;
      if (nativeProvider.model !== requestedNativeProvider.model) {
        await awaitRuntimeSelectionCommitBarrier();
        await postNativeModelFallbackWarning({
          issuesSvc, onEvent: onAdapterEvent, issueId: issueRef.id, runId: run.id,
          requestedModel: requestedNativeProvider.model, effectiveModel: nativeProvider.model,
          codexCliVersion: codexCliVersion!,
        });
      }
      // Ours: as it stands now, not when this run was made: it can have waited long for its machine.
      const onTheWay = await answersOnTheWay(db, { companyId: agent.companyId, issueId: issueRef.id, agentId: agent.id });
      if (onTheWay || parseObject(context.paperclipWake).answersOnTheWay) context.paperclipWake = { ...parseObject(context.paperclipWake), answersOnTheWay: onTheWay };
      // Ours: a prompt carrying anything that is not this task's own (another task's summary or result, a plug-in's or a
      // connected app's output, the project repositories prepared as this run's person) marks the run before the prompt
      // is built, so its conversation never continues for another person (managed-ai-session-personal-use.ts).
      await recordRunPromptSources(db, { companyId: agent.companyId, runId: run.id, context, projectRepositoryPaths,
        nativeReview: Boolean(nativeReviewRequest),
        // Every other prompt-bearing input of the native execution below, under the same default-deny list.
        otherInputs: {
          communicationGuidance: context.paperclipTaskCommunicationGuidance,
          turnContext: context.paperclipTurnContext,
          caseContext: nativeReviewRequest ? null : context.paperclipCase,
          planningContext: executionMode === "plan" ? pinnedPlanMarkdown : null,
          interactionResponses,
          swarmRequest: antigravitySwarm ? antigravitySwarm.request : null,
          configuredSecretNames: input.config.configuredSecretNames ?? [],
        } });
      const previousTurnSubmitted = previousNativeRun ? await nativeRunSubmittedTurn(db, previousNativeRun) : false;
      // Fork: the names of the calls that refused turns had finished stay with that conversation (refused-conversation.fork.ts).
      const finishedCallsIn = parseObject(context.paperclipWake).finishedCalls
        ? await refusedTurnGoesOn(db, { companyId: agent.companyId, agentId: agent.id, issueId: issueRef.id }, run) : null;
      // Fork: why the kept conversation gets the full framing, if it does, in a fixed word.
      let longWakeReason = "";
      const buildExecution = ({ normalizedSessionId, resumedSession }: { normalizedSessionId: string; resumedSession: boolean }) => {
            if (resumedSession) longWakeReason = nativeReviewRequest ? "review_request" : executionMode === "plan" ? "planning_turn" : "other";
            const taskMarkdownText =
                nativeReviewRequest ?? readNonEmptyString(maskForProvider(
                  selectPaperclipTaskMarkdown(context, {
                    resumedSession: false,
                    includeCommunicationGuidance: false,
                  }),
                )) ??
                `# ${issueRef.identifier ?? issueRef.id}: ${issueRef.title}`;
            // The sections runtime selection adds to the task's brief.
            const ownSections = [
                !nativeReviewRequest && executionMode !== "plan" && issueRef.workMode !== "ask" &&
                ["codex", "opencode", "acpx"].includes(nativeProvider.provider)
                  ? worktreeGuidance(persistedExecutionWorkspace)
                  : null,
                !["openai_dot_mcp", "grok_bot_mcp", "muse_external", "cursor_cloud_api"].includes(nativeRuntimeResolution.profile.backend) && projectRepositoryPaths.length > 0
                  ? `## Project repositories\nThe task workspace also contains these editable Git repositories:\n${projectRepositoryPaths.map((repo) => `- ${repo}`).join("\n")}`
                  : null,
                configuredSecretGuidance(input.config.configuredSecretNames ?? []),
                // A review's request stands in place of the task's brief, which carries the notice.
                nativeReviewRequest ? taskNotice(issueContext) : null,
              ].filter(Boolean).join("\n\n");
            const assignment = [taskMarkdownText, ownSections].filter(Boolean).join("\n\n");
            // The wake as the workspace preparation last left it (it can restore the continuation into it), masked.
            // Fork: masked once for this prompt. It holds the task's whole history.
            const wakeNow = wakeWithHomeNotice(context, normalizedSessionId);
            const maskedWake = maskForProvider(finishedCallsIn?.(normalizedSessionId) === false ? { ...parseObject(wakeNow), finishedCalls: null } : wakeNow);
            const maskedContinuation = parseObject(parseObject(maskedWake).executionContinuation);
            const assignmentInput = { brief: nativeReviewRequest ? null : context.paperclipTaskBriefSha256,
              sections: ownSections, wakeIssue: parseObject(maskedWake).issue,
              wakeDecisions: maskedContinuation.humanResponses, wakeOutcomes: maskedContinuation.interactionOutcomes };
            const assignmentDigest = nativeAssignmentDigest(assignmentInput);
            // Recovery left a question for its own turn. The short turn carries that verified answer itself
            // (buildNativeContinuationPrompt). Compare the rest of the brief with what the session actually got,
            // or the full opening will ask again for the message it just answered. Record the whole new brief below.
            let previousBrief = assignmentDigest;
            if (previousNativeRun?.contextSnapshot?.leavesWaitingMessages === true && currentHumanResponseId &&
                previousNativeRun.runnerProfileJson.nativeDeliveredAssignmentDigest !== assignmentDigest &&
                parseObject(maskedWake).interactionId === currentHumanResponseId &&
                interactionResponses.some(answer => answer.interactionId === currentHumanResponseId &&
                  answer.kind === "ask_user_questions" && answer.response.status === "answered")) {
              const otherCards = (entries: unknown) => Array.isArray(entries)
                ? entries.filter(entry => parseObject(entry).id !== currentHumanResponseId) : entries;
              previousBrief = nativeAssignmentDigest({ ...assignmentInput,
                wakeDecisions: otherCards(assignmentInput.wakeDecisions), wakeOutcomes: otherCards(assignmentInput.wakeOutcomes) });
            }
            const decisions = decisionDigests(normalizePaperclipWakePayload(maskedWake)?.executionContinuation?.recoveryOutcomes ?? []);
            const built = buildNativeExecutionInput({
              newDecision: resumedSession && previousNativeRun !== null && hasNewDecision(decisions, previousNativeRun),
              onLongWake: reason => { longWakeReason = reason; },
              onDeliveredContinuationMessages: (prompt, delivered, bootstrap, history) => deliveredContinuationByPrompt.set(prompt, { delivered, bootstrap, history }),
              onOpeningHumanResponses: (prompt, responses) => openingResponsesByPrompt.set(prompt, responses),
              agentKeyId: agentIdentity?.keyId,
              companyId: agent.companyId,
              runId: run.id,
              issue: { ...(nativeReviewRequest ? { ...issueRef, title: `Review: ${issueRef.title}`, description: nativeReviewRequest } : issueRef), conversationAgentId: issueContext?.conversationAgentId, notice: taskNotice(issueContext) },
              taskPrompt: assignment,
              // Fork: a failed provider terminal can only be rebound with the accepted-transport pin.
              resumeAcceptedTurn: resumedSession && previousNativeRun?.errorCode === "native_provider_terminal_failed",
              initialCommunicationGuidance: nativeReviewRequest ? null : readNonEmptyString(maskForProvider(context.paperclipTaskCommunicationGuidance)),
              wakePayload: maskedWake,
              turnContext: context.paperclipTurnContext,
              githubInstructionSkillKeys: runScopedMentionedSkillKeys,
              resumedSession,
              previousTurn: !previousNativeRun || nativeReviewRequest ? null : previousNativeTurn(previousNativeRun, {
                issueId: issueRef.id, currentExternalChat: !!paperclipWakePayload?.externalChatProvider,
                assignmentDigest: previousBrief, previousSubmitted: previousTurnSubmitted, onRefused: reason => { if (resumedSession) longWakeReason = reason; },
              }),
              conversationMode: context.conversationMode === true,
              agentId: agent.id,
              workspace: {
                // Projectless paperclip_runner tasks still have a resolved local cwd. Bind that
                // transient workspace to the run id so the native input remains durable and replayable
                // without fabricating a project-scoped execution_workspaces row.
                id: nativeExecutionWorkspaceId,
                cwd: migratedNativeExecutionCwd(workspaceMigration, { agentId: agent.id, issueId: issueRef.id, sessionId: normalizedSessionId }) ?? executionWorkspace.cwd,
                repoUrl: executionWorkspace.repoUrl,
                repoRef: executionWorkspace.repoRef,
                branchName: executionWorkspace.branchName,
              },
              normalizedSessionId,
              executionMode,
              planningContext:
                executionMode === "plan"
                  ? {
                      documentId: pinnedPlan?.id ?? null,
                      baseRevisionId:
                        pinnedPlan?.latestRevisionId ?? null,
                      baseRevisionNumber:
                        pinnedPlan?.latestRevisionNumber ?? 0,
                      markdown: pinnedPlanMarkdown,
                      sha256: createHash("sha256")
                        .update(storedPlanMarkdown)
                        .digest("hex"),
                      reviewContext: pinnedReviewContext
                        ? (structuredClone(maskForProvider(pinnedReviewContext)) as unknown as Record<string, unknown>)
                        : {},
                    }
                  : null,
              ...nativeProvider,
              // The swarm's only instruction: the verified request, in its own field (never task.prompt).
              ...(antigravitySwarm ? { antigravitySwarmRequest: antigravitySwarm.request } : {}),
              lifecyclePolicy: effectiveLifecyclePolicy,
              interactionResponses,
              withheldExternalChatAnswer,
              completionContract: {
                id: completionContract.row.id,
                sha256: completionContract.row.canonicalSha256,
                schemaVersion: completionContract.row.schemaVersion,
                contract: completionContract.contract,
                sources: "sources" in completionContract ? completionContract.sources : undefined,
              },
              runtimeContext: nativeRuntimeContext,
            });
            toldDecisionsByPrompt.set(built.task.prompt, toldDecisionsToRecord(decisions, submitsNoTaskOpening(context), previousNativeRun));
            deliveredAssignmentDigestByPrompt.set(built.task.prompt, nativeAssignmentDigestToRecord({ context, assignmentDigest,
              previous: previousNativeRun ? { run: previousNativeRun, submitted: previousTurnSubmitted } : null }));
            return built;
      };
      const backendDescriptor = await measureRunPhase("runtime_selection.provider_discovery", () => describeRunnerdNativeSessionBackend(buildExecution({
        normalizedSessionId: nativeSessionId, resumedSession: previousNativeRun !== null,
      })));
      toolRefreshOnResume = backendDescriptor.capabilities.toolRefreshOnResume === true;
      // The native skill-version exception needs the fingerprint's own authorization:
      // replayed skills for exactly the saved task session. A legacy retry source or a
      // preassigned native id never receives it.
      // A run live across an install can leave a row the fingerprint accepts and a checkpoint it does not account for: when the saved
      // native context's digest differs from this run's, the authorizations it needs are read for the source this run selected.
      const authorized = await authorizationsForSelectedSource(input.session, previousNativeRun, nativeRuntimeContext.aggregateDigest);
      const replayed = authorized.skillVersionsReplayed;
      const noticeReplayed = authorized.connectionAvailability
        ? [{ availability: authorized.connectionAvailability }] : authorized.connectionNoticeReplayed;
      const allowPiSkillVersionChange = replayed.length > 0 && taskResumeSessionId !== null
        && requestedNativeSessionId === taskResumeSessionId;
      // The same authority for an instructions edit. The saved conversation holds the
      // text it began with, so a kept session also needs the current text in its next
      // turn; without it the session is not kept.
      const instructionsUpdateNotice = input.session.instructionsReplayed === true && taskResumeSessionId !== null
        && requestedNativeSessionId === taskResumeSessionId
        ? await readAgentInstructionsUpdateNotice(db, agent, runtimeConfig, nativeRuntimeContext.instructions.workingCopy?.rootPath ?? null)
        : null;
      // Fork: one authority for every change of settings, for exactly the saved session that the keep rule kept. The turn
      // tells the conversation what changed; the changed text itself comes with the new launch.
      const allowPiSettingsChange = input.session.settingsKept === true && taskResumeSessionId !== null
        && requestedNativeSessionId === taskResumeSessionId;
      allowPiSettingsRecovery = allowPiSettingsChange ? true : undefined;
      const settingsChangeNotice = allowPiSettingsChange ? input.session.settingsNotice : null;
      const allowPiInstructionChange = instructionsUpdateNotice !== null;
      allowPiInstructionRecovery = allowPiInstructionChange ? true : undefined;
      // The same authority for a session saved while this run's availability notice was in its connection instructions.
      allowPiConnectionNotice = (noticeReplayed?.length ?? 0) > 0 && taskResumeSessionId !== null
        && requestedNativeSessionId === taskResumeSessionId ? noticeReplayed : undefined;
      // A Pi blocker continuation keeps its task session (native-provider-capacity-retry.ts keepTaskSession): it may
      // resume only that exact session. A refused resume is reported and continued fresh by the resume-refused lane,
      // never answered by archiving the session and opening a replacement.
      const keptSessionBlockerContinuation = keepPreTurnSession || context.forceFreshSession !== true
        && (context.livenessContinuationReason === "native_environment_blocker"
          || context.livenessContinuationReason === "native_agent_blocker_continuation"
          // Fork: the Pi driver's tool-call cap continuation keeps its task session too (native-tool-call-limit.ts).
          || context.livenessContinuationReason === "pi_tool_call_limit_reached");
      // A legacy retry can still name the prior session after preparation reset it.
      // That id cannot authorize a combined prompt refresh, whatever caused the reset.
      const vetoPiPromptComposition = parseObject(input.session.configFreshness?.session).reset === true;
      // Fork: bind the comparison to the selected checkpoint, not today's grants.
      // Pi refreshes declarations on resume; the gateway checks access on each call.
      const savedExecution = parseObject(parseObject(previousNativeRun?.runnerProfileJson).nativeExecutionInput) as unknown as NativeExecutionInput;
      if (toolRefreshOnResume && !vetoPiPromptComposition && taskResumeSessionId && taskResumeSessionId === requestedNativeSessionId &&
          nativeRuntimeResolution.profile.backend === "pi_rpc" && liveAppContext(nativeRuntimeContext) &&
          "runtimeContext" in savedExecution && ASSIGNED_TOOL_PROMPT_REVISIONS.has(savedExecution.runtimeContext?.prompt?.revision) &&
          savedExecution.runtimeContext.mcp?.assignmentSetId?.startsWith("sha256:")) {
        piLegacyMcpDigest = savedExecution.runtimeContext.mcp.digest;
      }
      // One input for both selections below: a field that only one of them had would make the second refuse the checkpoint.
      const checkpointSelection = {
        piLegacyMcpDigest, vetoPiPromptComposition,
        allowPiSkillVersionChange,
        allowPiInstructionChange,
        allowPiSettingsChange,
        allowPiConnectionNotice,
        normalizedSessionId: nativeSessionId,
        executionTargetKind: executionTarget?.kind ?? "local",
        assignedRemoteRoot: executionTarget?.kind === "remote" ? executionTarget.remoteCwd : null,
        toolRefreshOnResume,
        refreshTools: context.refreshTools === true,
        requireSameSession: keptSessionBlockerContinuation || crash !== undefined, keptPiCrash: crash,
        codeModeEnabled: input.config.codeModeEnabled === true,
        interactiveDecisionViewsEnabled: input.config.interactiveDecisionViewsEnabled === true,
        buildExecution,
      };
      const nativeExecutionWithCheckpoint = buildNativeExecutionWithCheckpoint({
        ...checkpointSelection,
        previousRun: previousNativeRun,
      });
      let selectedNativeExecution = nativeExecutionWithCheckpoint;
      nativeExecution = nativeExecutionWithCheckpoint.execution;
      nativeResumeCheckpoint = nativeExecutionWithCheckpoint.checkpoint;
      brandNewNativeSession =
        !persistedNativeExecutionInput &&
        !runOptions.nativeRestartRecovery &&
        !nativeReviewRequest &&
        run.nativeSessionId == null &&
        resumableTaskSessionId == null &&
        previousNativeRun == null;
      // Only a nomination: the saved session's own checkpoint was selected. Completion
      // records it once the run really ended on this provider session.
      if (allowPiSkillVersionChange && nativeResumeCheckpoint
        && nativeExecutionWithCheckpoint.normalizedSessionId === taskResumeSessionId) {
        allowPiSkillRecovery = true;
        nominateKeptSkillVersions(input.session.configFreshness, replayed, nativeResumeCheckpoint.providerSessionId);
      }
      // Deliver the changed instructions once, in this turn: the session's saved
      // fingerprint takes the new instructions when this run settles.
      if ((settingsChangeNotice || instructionsUpdateNotice) && nativeResumeCheckpoint
        && nativeExecutionWithCheckpoint.normalizedSessionId === taskResumeSessionId) {
        // Fork: each has a field of its own, and the compact turn carries both.
        context.paperclipWake = { ...parseObject(context.paperclipWake),
          ...(settingsChangeNotice ? { settingsChangeNotice } : {}),
          ...(instructionsUpdateNotice ? { agentInstructionsUpdate: instructionsUpdateNotice } : {}) };
        // Select again with the notice in the wake: the same checkpoint and input
        // format (a retained older format included), now carrying the notice.
        selectedNativeExecution = buildNativeExecutionWithCheckpoint({
          ...checkpointSelection,
          previousRun: previousNativeRun,
        });
        nativeExecution = selectedNativeExecution.execution;
        nativeResumeCheckpoint = selectedNativeExecution.checkpoint;
      }
      // Fork (pi_rpc): a kept session that takes a changed runtime prompt from this launch (a release) is recorded on the run, once its
      // checkpoint was selected: the run it came from and the two prompt revisions, never the text.
      if (!nativeResumeCheckpoint) piLegacyMcpDigest = undefined;
      // Fork: the keep rule leaves the folder to the native check; when the folder is what differs, the person reads that.
      if (!nativeResumeCheckpoint && allowPiSettingsChange && previousNativeRun && nativeWorkspaceDiffers(previousNativeRun, nativeExecution,
        executionTarget?.kind === "remote" ? executionTarget.remoteCwd ?? null : null)) {
        parseObject(input.session.configFreshness?.session).refusedReason = FOLDER_RESET_REASON;
      }
      if (nativeResumeCheckpoint && previousNativeRun && "runtimeContext" in savedExecution && "runtimeContext" in nativeExecution
        && piRuntimePromptRefreshMatches(piLiveAppComparison(savedExecution, nativeExecution, { toolRefreshOnResume, piLegacyMcpDigest }),
          nativeExecution, { toolRefreshOnResume, allowPiSkillVersionChange, allowPiInstructionChange })) {
        await onAdapterEvent({ eventType: "native.runtime_context_refreshed", stream: "system", level: "info",
          message: "The kept session takes this release's runtime prompt.",
          payload: { priorRunId: previousNativeRun.id, normalizedSessionId: selectedNativeExecution.normalizedSessionId, parts: ["prompt"],
            fromPromptRevision: savedExecution.runtimeContext.prompt.revision, toPromptRevision: nativeExecution.runtimeContext.prompt.revision } });
      }
      // Fork: each such message costs the task's whole history again, so the run says why it was prepared.
      if (nativeResumeCheckpoint && context.conversationMode !== true && !submitsNoTaskOpening(context) && "task" in nativeExecution
        && !("continuationPrompt" in nativeExecution && nativeExecution.continuationPrompt) && !("resumedTaskPrompt" in nativeExecution && nativeExecution.resumedTaskPrompt)) {
        await onAdapterEvent({ eventType: "native.long_wake_message", stream: "system", level: "info",
          message: `The kept conversation gets the full wake message (${longWakeReason}).`,
          payload: { reason: longWakeReason, promptChars: nativeExecution.task.prompt.length } });
      }
      if (
        nativeSessionId !==
        selectedNativeExecution.normalizedSessionId
      ) {
        nativeRunnerInstanceId = randomUUID();
      }
      nativeSessionId = selectedNativeExecution.normalizedSessionId;
    }
    if (nativeResumeCheckpoint && antigravityForcesSameSessionRecovery(nativeExecution.provider)) {
      nativeResumeCheckpoint = { ...nativeResumeCheckpoint, providerRecoveryPolicy: "same_session_only" };
    }
    const nativeSandboxLifecycle = resolveNativeSandboxLifecycle({
      adapterType: agent.adapterType,
      lifecyclePolicy: nativeExecution.session.lifecyclePolicy,
      target: executionTarget,
    });
    if (nativeSandboxLifecycle) {
      onNativeLifecycleSelected({
        provider: nativeExecution.provider.kind,
        harness: nativeExecution.session.driverKind,
        lifecycleMode: nativeExecution.session.lifecyclePolicy.mode,
        sandboxResource: nativeSandboxLifecycle.sandboxResource,
      });
      const selectedLifecycleSpan = getStartupTracer(
        "paperclip.environment-lifecycle",
      ).startSpan("sandbox.lifecycle.selected", {
        attributes: {
          "paperclip.native.span.provider": nativeExecution.provider.kind,
          "paperclip.native.span.harness":
            nativeExecution.session.driverKind,
          "paperclip.native.span.lifecycle_mode":
            nativeExecution.session.lifecyclePolicy.mode,
          "paperclip.native.span.sandbox_resource":
            nativeSandboxLifecycle.sandboxResource,
          "paperclip.native.span.outcome": "selected",
          "paperclip.native.span.bytes_transferred": 0,
        },
      });
      selectedLifecycleSpan.end();
    }
    providerResourceDispositionForRun =
      nativeSandboxLifecycle?.sandboxResource === "keep_running"
        ? "keep_running"
        : nativeSandboxLifecycle?.sandboxResource === "stop_and_reuse"
          ? "stop_and_retain"
          : nativeSandboxLifecycle?.sandboxResource ===
              "destroy_after_turn"
            ? "destroy"
            : undefined;
    onProviderResourceDisposition(providerResourceDispositionForRun);
    await awaitRuntimeSelectionCommitBarrier();
    const stagedRuntimeSkills = await measureRunPhase("runtime_selection.skill_assets", () => stageNativeRuntimeSkillAssets(db, {
      companyId: agent.companyId, agentId: agent.id, runId: run.id, issueId: issueRef.id, execution: nativeExecution!,
    }));
    await beforeNativeRuntimeSelection?.(run.id);
    const freshSelection = createFreshSessionSelection(db, input, run, agent, context, issueRef, taskResumeSessionId);
    // Ours: the run's record keeps the continuation's masked projection, with its revision evidence (withheld-answers.ts).
    const storedContinuation = await storedContinuationProjection(db, context.executionContinuation,
      { companyId: agent.companyId, issueId: issueRef.id, runId: run.id, providerExcerpts });
    let ownershipHeld = false;
    const selectNative = () => measureRunTransaction(db, "runtime_selection", async (tx) => {
      ownershipHeld = false;
      const lockedRun = await measureRunPhase("runtime_selection.row_lock", async () => {
        // Pipeline both row locks on the same transaction connection while
        // preserving strict lock acquisition order (issues -> heartbeat_runs).
        // Keep both Drizzle queries lazy (no chained .then()) so Promise.all
        // dispatches the issue lock strictly before the run lock.
        const [, rows] = await Promise.all([
          tx
            .select({ id: issues.id })
            .from(issues)
            .where(and(eq(issues.id, issueRef.id), eq(issues.companyId, agent.companyId)))
            .for("key share"),
          tx
            .select()
            .from(heartbeatRuns)
            .where(eq(heartbeatRuns.id, run.id))
            .for("update")
            .limit(1),
        ]);
        return rows[0] ?? null;
      });
      if (!lockedRun) throw new Error("native_runtime_run_missing");
      // Cancellation and runtime selection serialize on this row. A
      // stopped preparation must never create a new native coordinator.
      const stopRecovery = runOptions.nativeRestartRecovery?.kind === "reattach_remote_runner"
        && runOptions.nativeRestartRecovery.runId === lockedRun.id
        && runOptions.nativeRestartRecovery.leaseOwner === runOptions.nativeLeaseOwner
        && await readClaimedNativeStopRecovery(tx as unknown as Db, lockedRun, runOptions.nativeLeaseOwner);
      if (lockedRun.status !== "running" || (lockedRun.resultJson?.startupCancellation && !stopRecovery)) return false;
      if (lockedRun.runtimeMode === "legacy" && lockedRun.controllerBootId &&
          !(await renewLegacyControllerLease(tx as unknown as Db, lockedRun))) {
        ownershipHeld = true;
        return false;
      }
      if (
        lockedRun.runtimeModeResolvedAt &&
        lockedRun.runtimeMode !== "native"
      ) {
        throw new Error("native_runtime_mode_conflict");
      }
      const lockedProfile = parseObject(lockedRun.runnerProfileJson);
      const openingWitness = lockedProfile.nativeExecutionInput ? null
        : await originalOpeningWitness(tx as unknown as Db, openingResponsesByPrompt.get(nativeExecution!.task.prompt) ?? null);
      const [runtimeSkillPreservation, persistedNativeSessionId] = await Promise.all([
        bindStagedNativeRuntimeSkillAssets(tx as unknown as Db, {
          companyId: lockedRun.companyId, agentId: lockedRun.agentId, runId: lockedRun.id, issueId: issueRef.id,
          execution: (lockedProfile.nativeExecutionInput ?? nativeExecution) as NativeExecutionInput, staged: stagedRuntimeSkills,
        }),
        measureRunPhase("runtime_selection.bootstrap", () => prepareNativeSessionBootstrapPersistence(tx, {
          run: lockedRun,
          selectedSessionId: nativeSessionId,
          execution: nativeExecution!,
          restoringCheckpoint: nativeResumeCheckpoint !== null,
        })),
      ]);
      freshSelection.capture(lockedRun, previousNativeRun, nativeResumeCheckpoint, lockedProfile, persistedNativeExecutionInput, persistedNativeSessionId);
      // TEST build only (tracker #4605): display IDs never become resume inputs.
      try {
        const priorNativeSessionId = requestedNativeSessionId ?? (isNativeSessionId(run.sessionIdBefore) ? run.sessionIdBefore : null);
        if (!nativeResumeCheckpoint && lockedProfile.sessionCheckpoint == null && priorNativeSessionId) {
          warnNativeCheckpointNotAccepted("profile_checkpoint", run.id, priorNativeSessionId, "present", "missing");
          if (!taskResumeSessionId) {
            // No extra caller argument: an absent row and an unusable pointer are indistinguishable here.
            warnNativeCheckpointNotAccepted("task_session_row", run.id, priorNativeSessionId, "present", "unknown");
            warnNativeCheckpointNotAccepted("task_session_resume_id", run.id, priorNativeSessionId, "present", "missing");
          }
          if (!previousNativeRun) {
            warnNativeCheckpointNotAccepted("resume_source_lookup", run.id, priorNativeSessionId, "present", "missing");
            if (!requestedNativeSessionId) {
              warnNativeCheckpointNotAccepted("requested_native_session_id", run.id, priorNativeSessionId, "present", "missing");
            } else if (!isUnusedNativeSessionBootstrap(run, nativeBootstrapHasProviderEvidence)) {
              warnNativeCheckpointNotAccepted("resume_lookup_unused_bootstrap", run.id, priorNativeSessionId, true, false);
            }
            // The existing builder has no prior-ID argument; report this missing-source case here.
            warnNativeCheckpointNotAccepted("fresh_execution", run.id, priorNativeSessionId, "accepted", "missing");
          }
        }
      } catch { /* measuring only */ }
      // Upstream (ffdc74d8): the run write and the finalization write run in parallel. Fork: the run
      // write keeps its fresh-session statement timing and its recorded selection.
      const [[selectionWrite]] = await Promise.all([
        measureRunPhase("runtime_selection.run_write", () => freshSelection.returningStatementTime((fields) => tx
          .update(heartbeatRuns)
          .set({
            runtimeMode: "native",
            // Full renders save their bounded projection; delta renders keep
            // the full baseline of messages already held by the same session.
            ...(!lockedProfile.nativeExecutionInput ? { contextSnapshot: sql`coalesce(${heartbeatRuns.contextSnapshot}, '{}'::jsonb) || ${JSON.stringify({
              executionContinuation: storedContinuation,
              // Fork: retire the compatibility reset only together with an
              // actual rebound checkpoint. A lost Retry can then be retried.
              ...(nativeResumeCheckpoint && previousNativeRun && taskResumeSessionId === persistedNativeSessionId &&
                parseObject(lockedProfile.personRetryCheckpoint).writerId === previousNativeRun.id
                ? { forceFreshSession: false } : {}),
            })}::jsonb` } : {}),
            legacyProcessSettlement: null,
            controllerBootId: null,
            controllerLeaseExpiresAt: null,
            executionStage: null,
            runtimeModeResolverVersion:
              lockedRun.runtimeModeResolverVersion ??
              nativeRuntimeResolution.resolverVersion,
            runtimeModeReason:
              lockedRun.runtimeModeReason ?? nativeRuntimeResolution.reason,
            runtimeModeResolvedAt:
              lockedRun.runtimeModeResolvedAt ?? new Date(),
            runnerProfileJson: {
              ...nativeRuntimeResolution.profile,
              ...lockedProfile,
              ...(runtimeSkillPreservation ? { nativeRuntimeSkillPreservation: runtimeSkillPreservation } : {}),
              ...(nativeExecution?.provider.kind === "cursor_cloud" ? { executionPlacement: resolveProviderApiPlacement({ agent, run }) } : {}),
              nativePreparationFencingVersion: !lockedRun.runnerInstanceId && !lockedRun.nativeSessionId
                ? NATIVE_PREPARATION_FENCING_VERSION
                : lockedProfile.nativePreparationFencingVersion,
              ...(lockedProfile.nativeExecutionInput
                ? {}
                : { recoveryEventInventoryVersion: 1 }),
              ...(providerTraceRequested
                ? {
                    providerTrace: {
                      mode: "raw",
                      traceId: providerTraceCapture?.metadata.id ?? null,
                      maxBytes: PROVIDER_TRACE_MAX_BYTES,
                    },
                  }
                : {}),
              nativeExecutionInput:
                lockedProfile.nativeExecutionInput ?? nativeExecution,
              // The continuation messages this turn delivered whole, as the input
              // builder reported them from the structures it submits (the resume
              // delta or the bounded bootstrap history). Queued-comment delivery
              // trusts only these for a retry.
              nativeDeliveredContinuationMessages: lockedProfile.nativeExecutionInput
                ? lockedProfile.nativeDeliveredContinuationMessages ?? null
                : deliveredContinuationByPrompt.get(String(parseObject(parseObject(nativeExecution).task).prompt ?? ""))?.delivered ?? {},
              // A failed resume can fall back to the bootstrap envelope in the
              // runner; delivery then follows the turn it actually submitted.
              nativeBootstrapDeliveredContinuationMessages: lockedProfile.nativeExecutionInput
                ? lockedProfile.nativeBootstrapDeliveredContinuationMessages ?? null
                : deliveredContinuationByPrompt.get(String(parseObject(parseObject(nativeExecution).task).prompt ?? ""))?.bootstrap ?? {},
              // Fork: what each form did with the messages it did not carry whole (opening-history-receipt.ts).
              [OPENING_HISTORY_KEY]: lockedProfile.nativeExecutionInput
                ? lockedProfile[OPENING_HISTORY_KEY] ?? null
                : deliveredContinuationByPrompt.get(String(parseObject(parseObject(nativeExecution).task).prompt ?? ""))?.history ?? null,
              nativeDeliveredAssignmentDigest: lockedProfile.nativeExecutionInput
                ? lockedProfile.nativeDeliveredAssignmentDigest ?? null
                : deliveredAssignmentDigestByPrompt.get(String(parseObject(parseObject(nativeExecution).task).prompt ?? "")) ?? null,
              [TOLD_DECISIONS_KEY]: lockedProfile.nativeExecutionInput
                ? lockedProfile[TOLD_DECISIONS_KEY] ?? null
                : toldDecisionsByPrompt.get(String(parseObject(parseObject(nativeExecution).task).prompt ?? "")) ?? null,
              nativeOpeningHumanResponses: lockedProfile.nativeExecutionInput
                ? lockedProfile.nativeOpeningHumanResponses ?? null
                : openingWitness,
              nativeToolRefreshOnResume: lockedProfile.nativeExecutionInput
                ? lockedProfile.nativeToolRefreshOnResume === true : toolRefreshOnResume === true,
              ...(typeof lockedProfile.inheritedProcessIdentityRunId === "string"
                ? { inheritedProcessIdentityRunId: lockedProfile.inheritedProcessIdentityRunId }
                : lockedRun.processPid == null && lockedRun.processGroupId == null && lockedRun.processStartedAt == null
                  && previousNativeRun?.nativeSessionId === nativeSessionId
                  && (previousNativeRun.processPid != null || previousNativeRun.processGroupId != null)
                  ? { inheritedProcessIdentityRunId: previousNativeRun.id }
                  : {}),
              nativeResourceDisposition: providerResourceDispositionForRun,
              nativeToolContractFingerprint:
                lockedProfile.nativeExecutionInput &&
                typeof lockedProfile.nativeToolContractFingerprint === "string"
                  ? lockedProfile.nativeToolContractFingerprint
                  : nativeToolContractFingerprintForTarget(
                      executionTarget?.kind ?? "local",
                      nativeExecution!.provider.kind,
                      {
                        codeModeEnabled: input.config.codeModeEnabled === true,
                        interactiveDecisionViewsEnabled: input.config.interactiveDecisionViewsEnabled === true,
                        liveApps: usesLiveApps(nativeExecution!),
                      },
                    ),
              ...(lockedProfile.sessionCheckpoint != null
                ? { sessionCheckpoint: lockedProfile.sessionCheckpoint }
                : nativeResumeCheckpoint
                  ? {
                      sessionCheckpoint:
                        nativeResumeCheckpoint as unknown as Record<
                          string,
                          unknown
                        >,
                    }
                  : {}),
            },
            runnerInstanceId:
              previousNativeRun?.runnerInstanceId &&
              persistedNativeSessionId === previousNativeRun.nativeSessionId
                ? previousNativeRun.runnerInstanceId
                : lockedRun.nativeSessionId !== persistedNativeSessionId
                  ? nativeRunnerInstanceId
                  : (lockedRun.runnerInstanceId ?? nativeRunnerInstanceId),
            nativeSessionId: persistedNativeSessionId,
            processPid:
              lockedRun.processPid ??
              (previousNativeRun?.nativeSessionId === nativeSessionId
                ? previousNativeRun.processPid
                : null),
            processGroupId:
              lockedRun.processGroupId ??
              (previousNativeRun?.nativeSessionId === nativeSessionId
                ? previousNativeRun.processGroupId
                : null),
            processStartedAt:
              lockedRun.processStartedAt ??
              (previousNativeRun?.nativeSessionId === nativeSessionId
                ? previousNativeRun.processStartedAt
                : null),
            ...(crossProcessWorkEnabled() && lockedRun.processPid == null && lockedRun.processGroupId == null
              && lockedRun.processStartedAt == null && previousNativeRun?.nativeSessionId === nativeSessionId
              ? { processHostHash: sql<string | null>`(select predecessor.process_host_hash from ${heartbeatRuns} predecessor
                where predecessor.id = ${previousNativeRun.id})` } : {}),
            nativeIssueId: lockedRun.nativeIssueId ?? issueRef.id,
            driverKind:
              lockedRun.driverKind ??
              nativeExecution?.session.driverKind ??
              "codex_app_server",
            driverVersion: lockedRun.driverVersion ?? "phase6-v1",
            completionContractId:
              lockedRun.completionContractId ?? completionContract.row.id,
            completionContractSha256:
              lockedRun.completionContractSha256 ??
              completionContract.row.canonicalSha256,
            nativePhase: lockedRun.nativePhase ?? "observed",
            nativePhaseUpdatedAt:
              lockedRun.nativePhaseUpdatedAt ?? new Date(),
            updatedAt: new Date(),
          })
          .where(eq(heartbeatRuns.id, run.id)).returning(fields))),
        measureRunPhase("runtime_selection.finalization_write", () => tx
          .insert(nativeRunFinalizations)
          .values({
            runId: run.id,
            companyId: agent.companyId,
            issueId: issueRef.id,
            phase: "observed",
          })
          .onConflictDoNothing()),
      ]);
      freshSelection.recordedAt(selectionWrite!);
      return true;
    });
    const nativeSelected = await retryTransientLockContention(selectNative);
    if (ownershipHeld) onNativeOwnershipHeld();
    if (!nativeSelected) return { selected: false };
    freshSelection.dispatch();
    stopControllerLease();
    if (nativeExecution?.provider.kind !== "cursor_cloud" && !activeEnvironmentLease) throw new Error("native_environment_lease_unavailable");
    nativeWorkspaceSync = nativeExecution?.provider.kind === "cursor_cloud" || readRemoteWorkspaceAuthority(persistedExecutionWorkspace?.metadata) ? null
      : await measureRunPhase("runtime_selection.workspace_sync", () => prepareNativeWorkspaceSync({
      db,
      runId: run.id,
      companyId: agent.companyId,
      workspaceId: nativeExecutionWorkspaceId,
      workspaceLocalDir: executionWorkspace.cwd,
      target: executionTarget,
      lease: activeEnvironmentLease!.lease,
      restartRecovery: runOptions.nativeRestartRecovery,
      sameRunRecovery: Boolean(runOptions.nativeLeaseOwner),
      resourceDisposition: providerResourceDispositionForRun,
      workspaceGitIndexRefresh: nativeExecution?.provider.kind === "opencode",
      // Grok's task attachment grants use Paperclip storage independently of the Runner sandbox.
      controllerOnly: !persistedExecutionWorkspace && (
        nativeExecution?.provider.kind === "grok_bot"
        || (nativeExecution?.provider.kind === "openai_dot" && context.conversationMode === true
          && resolvedConfig.dotWorkspaceAccess !== true && resolvedConfig.dotAttachmentAccess !== true)
      ),
      onCheckpoint: input.workspace.onCheckpoint,
      onPhase: input.workspace.onPhase,
      onEvent: onAdapterEvent,
    }));
  } else {
    const legacyWarmLifecycle =
      executionTarget?.kind === "remote" &&
      executionTarget.transport === "sandbox" &&
      executionTarget.runnerLifecyclePolicy?.mode === "warm"
        ? resolveReusableSandboxLifecycle({
            lifecyclePolicy: executionTarget.runnerLifecyclePolicy,
            target: executionTarget,
          })
        : null;
    if (legacyWarmLifecycle?.sandboxResource === "keep_running") {
      providerResourceDispositionForRun = "keep_running";
      onProviderResourceDisposition(providerResourceDispositionForRun);
    }
    await awaitRuntimeSelectionCommitBarrier();
    await measureRunPhase("runtime_selection.run_write", () => db
      .update(heartbeatRuns)
      .set({
        runtimeMode: "legacy",
        runtimeModeResolverVersion:
          nativeRuntimeResolution.resolverVersion,
        runtimeModeReason: nativeRuntimeResolution.reason,
        runtimeModeResolvedAt: run.runtimeModeResolvedAt ?? new Date(),
        // Preserve server-owned admission and dispatch evidence on this
        // row; never copy another run's execution profile.
        runnerProfileJson: sql`(case when ${heartbeatRuns.runnerProfileJson} ? ${CHAT_CONTROL_RECOVERY_ADMISSION_KEY}
                then jsonb_build_object(${CHAT_CONTROL_RECOVERY_ADMISSION_KEY}::text, ${heartbeatRuns.runnerProfileJson}->${CHAT_CONTROL_RECOVERY_ADMISSION_KEY})
                else '{}'::jsonb end)
              || (case when ${heartbeatRuns.runnerProfileJson} ? 'adapterDispatch'
                then jsonb_build_object('adapterDispatch', ${heartbeatRuns.runnerProfileJson}->'adapterDispatch')
                else '{}'::jsonb end)
              || (case when ${heartbeatRuns.runnerProfileJson}#>>'{remoteWorkspace,schema}' = 'paperclip.remote-workspace-run.v1'
                then jsonb_build_object('remoteWorkspace', ${heartbeatRuns.runnerProfileJson}->'remoteWorkspace')
                else '{}'::jsonb end) || ${JSON.stringify(providerTraceRequested ? { providerTrace: { mode: "raw", traceId: providerTraceCapture?.metadata.id ?? null, maxBytes: PROVIDER_TRACE_MAX_BYTES } } : {})}::jsonb`,
        updatedAt: new Date(),
      })
      .where(eq(heartbeatRuns.id, run.id)));
  }
  return { selected: true, nativeExecution, nativeRunnerInstanceId, brandNewNativeSession, pluginTaskDescription, toolRefreshOnResume, piLegacyMcpDigest, allowPiConnectionNotice,
    allowPiInstructionChange: allowPiInstructionRecovery, allowPiSkillVersionChange: allowPiSkillRecovery, getNativeFreshSessionHandoff, nativeWorkspaceSync,
    allowPiSettingsChange: allowPiSettingsRecovery, registeredTaskValues: maskForProvider.values };
}

/**
 * The selection's authorizations for a kept Pi session, as the runtime execution takes them (warm recovery reuses them). One object built
 * by one function: the heartbeat hands it over whole, so no authorization is dropped by a hand-written copy.
 */
export function resumeAuthorizationsFor(selection: {
  piLegacyMcpDigest?: string;
  allowPiConnectionNotice?: ReadonlyArray<ConnectionReplay>;
  allowPiInstructionChange?: boolean;
  allowPiSkillVersionChange?: boolean;
  allowPiSettingsChange?: boolean;
}) {
  return {
    piLegacyMcpDigest: selection.piLegacyMcpDigest,
    allowPiConnectionNotice: selection.allowPiConnectionNotice,
    allowPiInstructionChange: selection.allowPiInstructionChange,
    allowPiSkillVersionChange: selection.allowPiSkillVersionChange,
    allowPiSettingsChange: selection.allowPiSettingsChange,
  };
}

/** What the heartbeat's handoff must carry whole: its caller proves it by type (`satisfies`), so a dropped spread is a compile error. */
export type ResumeAuthorizations = ReturnType<typeof resumeAuthorizationsFor>;

/**
 * The note that carries an edited instruction entry into a kept Pi conversation.
 * The conversation holds the instructions it began with, so its next turn names
 * the change and gives the whole current entry. Null when the entry cannot be read:
 * then the session is not kept and a fresh one starts with the current text.
 */
export async function readAgentInstructionsUpdateNotice(
  db: Db,
  agent: Parameters<ReturnType<typeof agentInstructionsService>["readFile"]>[0],
  runtimeConfig: Record<string, unknown>,
  agentHome: string | null,
): Promise<string | null> {
  try {
    const current = { ...agent, adapterConfig: runtimeConfig };
    const service = agentInstructionsService(db);
    const { entryFile } = await service.getBundleLocation(current);
    const file = await service.readFile(current, entryFile);
    if (file.binary || typeof file.content !== "string") return null;
    // A fence longer than any backtick run inside keeps the entry intact.
    const longestRun = Math.max(0, ...[...file.content.matchAll(/`+/gu)].map((match) => match[0].length));
    const fence = "`".repeat(Math.max(3, longestRun + 1));
    return [
      "## Agent instructions changed",
      "",
      "This is a Paperclip system notice, not a message from a person.",
      `Your agent instructions changed since this conversation began. They now read as below (${entryFile}). Follow these instead of the earlier copy.`,
      ...(agentHome ? [`Your agent directory (AGENT_HOME) for this turn is ${agentHome}; its ${entryFile} has this text.`] : []),
      "",
      `${fence}markdown`,
      file.content,
      fence,
    ].join("\n");
  } catch {
    return null;
  }
}
