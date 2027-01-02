import { isContextCompactionRun } from "../context-compaction.js";
import { isNativeSessionId } from "../native-runtime/index.js";
import { and, asc, desc, eq } from "drizzle-orm";
import { agentConfigRevisions, heartbeatRuns, projectWorkspaces, type Db, type agents, type agentTaskSessions, type issues, type projects } from "@paperclipai/db";
import { PRIMARY_AGENT_LINK_MESSAGE_WAKE_REASON, type AiConnectionBinding, type AiRuntimeConnectionBinding, type ConnectionInstructionsSnapshot } from "@paperclipai/shared";
import { addUnavailableConnectionNotice, connectionInstructionsWithUnavailableNotice, verifiedLegacyNoticeOmissions, type ConnectionInstructionOmission } from "../connection-instructions.js";
import { connectionAvailabilityReplay, connectionInventory, inventoryDigests, previousConnectionSelection } from "./connection-availability.fork.js";
import { getServerAdapter } from "../../adapters/index.js";
import type { prepareManagedAiRuntime } from "../ai-connection-runtime.js";
import { aiConnectionSessionCompatibilityInputs, managedAiSessionIdentityCompatible } from "../ai-connection-session.js";
import { managedAiTaskSessionCompatible, movedByServer, readSharedAudience, readsAreCounted, runsAsPortableTask } from "../managed-ai-session-personal-use.js";
import { createNativeSessionHandoffLoader } from "../native-runtime/native-session-handoff.js";
import { onlyAfterUnfinishedRun } from "../native-runtime/last-saved-turn-pin.fork.js";
import { historyExclusions } from "../native-runtime/crash-start-waiting.fork.js";
import { queuedCommentIdsFromRunContext } from "../../lib/queued-comment-context.js";
import { continuationOriginCommentIds } from "../execution-continuation.js";
import { agentInstructionsService } from "../agent-instructions.js";
import {
  describeSessionResetReason, shouldResetTaskSessionForWake, isCanonicalSessionIdForAdapter,
  normalizeResumeParamsForAdapter, normalizeSessionParams, requiresCanonicalSessionIds,
  truncateDisplayId, type createHeartbeatRunState, type getAdapterSessionCodec,
} from "./run-state.js";
import {
  buildEffectiveRunSessionConfigMetadata, readConfigFingerprintFromSessionParams, readSessionNoticeOwed, type SessionNoticeOwedCategory,
  readConfiguredModelFromAdapterConfig, readConfiguredModelFromSessionParams, resolveTaskSessionConfigFreshness,
  knownSessionConfigChanges, readSettingsNoticeOwed, SESSION_CONVERSATION_IDENTITY_KEY,
  sessionCatalogDigest, SESSION_OMITTED_CATALOG_KEY, stripPaperclipSessionMetadataFromSessionParams, type EffectiveRunSessionConfigMetadata,
} from "./workspaces.js";
import { canSwitchPiSessionModel, ENVIRONMENT_CONFIG_KEYS_HASHED_BEFORE_POOL_EXCLUSION, isQualifiedPiSessionModel, sessionRoutingCatalog } from "./session-fingerprint-inputs.js";
import type { HeartbeatWorkspacePreparationInput, prepareHeartbeatWorkspace } from "./workspace-preparation.js";
import type { prepareHeartbeatTaskContext } from "./task-context.js";
import { HttpError } from "../../errors.js";
import { runContentDeleted } from "../tool-access/connections/run-session-reset.js";
import { conversationIdentityOf, conversationKeepRuleIsOn, decideConversationKeep, resetReasonForPerson, PROVIDER_RESET_REASON, SERVER_RESET_REASON, TRUST_RESET_REASON, PERSON_RESET_REASON } from "./conversation-keep-rule.fork.js";
import { noteRetryFreshReason, retryFreshReason } from "../native-runtime/retry-conversation.fork.js";
import { boundedLines, settingsChangeLines, settingsChangeNotice } from "./settings-change-notice.fork.js";
import type { SkillVersionChange } from "./skill-version-continuity.js";
import { savedSandboxChange } from "./sandbox-settings.fork.js";
import { WORKSPACE_SELECTION_RESET_REASON, DELETED_RUN_CONTENT_RESET_REASON, nameCredentialIdentityReset } from "./session-continuity.js";

type RunState = ReturnType<typeof createHeartbeatRunState>;
type WorkspaceInput = HeartbeatWorkspacePreparationInput;
type PreparedWorkspace = Awaited<ReturnType<typeof prepareHeartbeatWorkspace>>;
type TaskContext = Awaited<ReturnType<typeof prepareHeartbeatTaskContext>>;
type SessionMetadataInput = Parameters<typeof buildEffectiveRunSessionConfigMetadata>[0];
type ManagedAiRuntime = Awaited<ReturnType<typeof prepareManagedAiRuntime>>;
type TaskSession = typeof agentTaskSessions.$inferSelect | null;
type SessionCodec = ReturnType<typeof getAdapterSessionCodec>;

export interface HeartbeatSessionPreparationInput {
  run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "createdAt"> & Partial<Pick<typeof heartbeatRuns.$inferSelect, "retryOfRunId" | "runnerProfileJson" | "responsibleUserId" | "nativeSessionId">>;
  agent: typeof agents.$inferSelect;
  task: {
    context: Record<string, unknown>;
    /** Fork: the server itself asks for a new conversation, because the saved one can't go on. The person is told so. */
    freshByServer?: boolean;
    issueRef: (Pick<typeof issues.$inferSelect, "id"> & { projectId?: string | null }) | null;
    excludedHistoryIds?: ReadonlySet<string>;
    issueContext: Pick<typeof issues.$inferSelect, "updatedAt"> | null;
    taskProjectContext: (Pick<typeof projects.$inferSelect, "env"> & { id?: string }) | null;
    workspaceProjectContext: (Pick<typeof projects.$inferSelect, "updatedAt"> & { id?: string }) | null;
    wakeCommentId: string | null;
    acceptedPlanContinuationWake: boolean;
    acceptedPlanWakeRoutingDecision: unknown;
  };
  session: {
    taskSession: TaskSession;
    taskSessionDecodedParams: Record<string, unknown> | null;
    explicitResumeSessionParams: Record<string, unknown> | null;
    explicitResumeSessionDisplayId: string | null;
    sessionCodec: SessionCodec;
    /** Fork: assignedToAnotherPerson of the keep rule. */
    assignedToAnother?: boolean;
  };
  config: {
    runtimeConfig: Record<string, unknown>;
    agentIdentity: { keyId: string } | undefined;
    issueAssigneeOverrides: unknown;
    originalAiIssueOverrides: unknown;
    managedAiRuntime: ManagedAiRuntime | undefined;
    /** The person responsible for this run; an organization grant's session checks it for personal data. */
    responsibleUserId?: string | null;
    aiBinding: AiConnectionBinding | undefined;
    requestedAiBinding: AiRuntimeConnectionBinding | undefined;
    secretManifest: SessionMetadataInput["secretManifest"];
    runtimeSkillEntries: SessionMetadataInput["runtimeSkills"];
    routineEnvContext: { env: unknown };
    /** Connections whose guidance this run's identity cannot use (resolveConnectionInstructionsForRun). */
    connectionInstructionOmissions?: ReadonlyArray<ConnectionInstructionOmission>;
    /** Fork: the server moved this conversation to another connection after a refusal; the grants it ran on before. */
    movedFromGrants?: readonly string[];
  };
  workspace: Pick<WorkspaceInput["policy"], "requestedExecutionWorkspaceMode" | "effectiveExecutionWorkspaceMode" | "projectExecutionWorkspacePolicy" | "issueExecutionWorkspaceSettings" | "executionPolicy"> & {
    requestedReusableExecutionWorkspaceConfig: NonNullable<WorkspaceInput["reuse"]["reusableExistingExecutionWorkspace"]>["config"] | null;
    reusableExistingExecutionWorkspace: WorkspaceInput["reuse"]["reusableExistingExecutionWorkspace"];
    requestedShouldReuseExisting?: boolean;
  };
  environment: Pick<WorkspaceInput["environment"], "environmentResolution" | "selectedEnvironmentId" | "selectedEnvironmentForConfig">;
  getLatestAgentConfigRevision: RunState["getLatestAgentConfigRevision"];
}

function readNonEmptyString(value: unknown): string | null {
  return typeof value === "string" && value.trim().length > 0 ? value : null;
}

function parseObjectValue(value: unknown): Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value) ? value as Record<string, unknown> : {};
}

/**
 * A session saved while the standing connection instructions carried the run's availability notice.
 * The candidate composes them that way again, with this run's notice; any other change still fails to match.
 */
export function priorConnectionInstructionComposition<T extends { effectiveAdapterConfig: Record<string, unknown> }>(
  candidate: T,
  omissions: ReadonlyArray<ConnectionInstructionOmission>,
): T | null {
  if (!omissions.length || !Object.prototype.hasOwnProperty.call(candidate.effectiveAdapterConfig, "paperclipConnectionInstructions")) return null;
  const standing = candidate.effectiveAdapterConfig.paperclipConnectionInstructions as ConnectionInstructionsSnapshot | null;
  return { ...candidate, effectiveAdapterConfig: { ...candidate.effectiveAdapterConfig,
    paperclipConnectionInstructions: connectionInstructionsWithUnavailableNotice(standing, omissions) } };
}

/** Versions of this run's selected skills that differ from the saved session's last run. */
async function previousRunSkillVersionChanges(db: Db, companyId: string, lastRunId: string | null, runtimeSkillEntries: unknown) {
  if (!lastRunId || !Array.isArray(runtimeSkillEntries)) return null;
  const [previousRun] = await db.select({ contextSnapshot: heartbeatRuns.contextSnapshot }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.id, lastRunId), eq(heartbeatRuns.companyId, companyId)));
  const recorded = previousRun?.contextSnapshot?.skillVersions;
  if (!recorded || typeof recorded !== "object" || Array.isArray(recorded)) return null;
  const previous = parseObjectValue(recorded);
  const remaining = new Set(Object.keys(previous));
  const changes: SkillVersionChange[] = [];
  for (const entry of runtimeSkillEntries) {
    const skill = parseObjectValue(entry);
    const key = readNonEmptyString(skill.key), to = readNonEmptyString(skill.versionId);
    if (!key) continue;
    if (!Object.hasOwn(previous, key)) {
      // App overlays aren't selected versions. The broader keep rule already
      // handles additions; don't override a refusal there (e.g. low trust).
      if (!to) continue;
      if (conversationKeepRuleIsOn() || previousRun?.contextSnapshot?.skillSelectionSnapshot !== true) return null;
      changes.push({ key, from: null, to });
      continue;
    }
    remaining.delete(key);
    const from = readNonEmptyString(previous[key]);
    if (from === to) continue;
    if (!from || !to) return null;
    changes.push({ key, from, to });
  }
  return remaining.size === 0 && changes.length > 0 ? changes : null;
}

/** Fork: the project's primary workspace id, the value migration 0553 folds the removed policy field into. */
async function readProjectPrimaryWorkspaceId(db: Db, companyId: string, projectId: string | null): Promise<string | null> {
  if (!projectId) return null;
  const [workspace] = await db.select({ id: projectWorkspaces.id }).from(projectWorkspaces)
    .where(and(eq(projectWorkspaces.companyId, companyId), eq(projectWorkspaces.projectId, projectId), eq(projectWorkspaces.isPrimary, true)))
    .orderBy(asc(projectWorkspaces.createdAt), asc(projectWorkspaces.id)).limit(1);
  return readNonEmptyString(workspace?.id);
}

/** Fork: the same inputs with the switch "only managed sandboxes" the other way round. */
function switchBefore<Input extends SessionMetadataInput>(candidate: Input): Input {
  const environment = parseObjectValue(candidate.environment), policy = parseObjectValue(environment.executionPolicy);
  return { ...candidate, environment: { ...environment, executionPolicy: { ...policy, managedSandboxOnly: policy.managedSandboxOnly !== true } } };
}

/** Selects a resumable session before workspace preparation; acquires no runtime resources. */
export async function prepareHeartbeatSession(db: Db, input: HeartbeatSessionPreparationInput) {
  const { run, agent, getLatestAgentConfigRevision } = input;
  const { context, issueRef, issueContext, taskProjectContext, workspaceProjectContext, wakeCommentId, acceptedPlanContinuationWake, acceptedPlanWakeRoutingDecision } = input.task;
  const { taskSession, taskSessionDecodedParams, explicitResumeSessionParams, explicitResumeSessionDisplayId, sessionCodec, assignedToAnother = false } = input.session;
  const { runtimeConfig, agentIdentity, issueAssigneeOverrides, originalAiIssueOverrides, managedAiRuntime, aiBinding, requestedAiBinding, secretManifest, runtimeSkillEntries, routineEnvContext } = input.config;
  // A run that resumes a session it named (a Resume of an earlier run) is judged on that exact source, never on the row's record.
  const explicitResume = explicitResumeSessionParams || explicitResumeSessionDisplayId
    ? { runId: readNonEmptyString(context.resumeFromRunId) } : null;
  const { environmentResolution, selectedEnvironmentId, selectedEnvironmentForConfig } = input.environment;
  // A portable plug-in task (the Runner in a plugin environment) never continues for another person: decided here, before placement.
  const managedAiSession = managedAiRuntime && taskSession ? await managedAiTaskSessionCompatible(db, {
    companyId: agent.companyId, responsibleUserId: input.config.responsibleUserId ?? null,
    sessionParams: taskSession.sessionParamsJson, lastRunId: taskSession.lastRunId, managedAiRuntime, explicitResume,
    portableTask: runsAsPortableTask(agent.adapterType, selectedEnvironmentForConfig?.driver),
    readsCounted: readsAreCounted(agent.adapterType), movedFromGrants: input.config.movedFromGrants,
    // Every run that ran the session this row resumes is checked, not only the row's record (nativeSessionLineage).
    agentId: agent.id, nativeSessionId: readNonEmptyString(taskSessionDecodedParams?.sessionId),
  }) : null;
  const { requestedExecutionWorkspaceMode, effectiveExecutionWorkspaceMode, projectExecutionWorkspacePolicy, issueExecutionWorkspaceSettings, executionPolicy, requestedReusableExecutionWorkspaceConfig, reusableExistingExecutionWorkspace } = input.workspace;
  const willForceFreshForToolRefresh = (() => {
    if (context.refreshTools !== true || agent.adapterType === "paperclip_runner") return false;
    const capability = getServerAdapter(agent.adapterType).supportsToolRefreshOnResume;
    const canRefresh = typeof capability === "function" ? capability(runtimeConfig) : capability === true;
    return !canRefresh;
  })();
  // Fork: the person check wins over any Retry comparison. Only the
  // verified receipt may disregard its own default, never a person reset.
  let resetContext = context;
  const pinnedBinding = issueRef && agent.adapterType === "paperclip_runner"
    ? { companyId: agent.companyId, agentId: agent.id, issueId: issueRef.id, runId: run.id } : null;
  const undecidedRecord = pinnedBinding ? await (await import("../native-runtime/pre-turn-session.js"))
    .carryReplacedSession(db, pinnedBinding, { retryOfRunId: run.retryOfRunId ?? null, openedSessionId: run.nativeSessionId ?? null }, context) : null;
  const preTurn = parseObjectValue(context.preTurnRetrySession);
  if (issueRef && preTurn.failedStartId && preTurn.receivingRunId === run.id) {
    const { checkPreTurnOpening } = await import("../native-runtime/pre-turn-session.js");
    if (await checkPreTurnOpening(db, { companyId: agent.companyId, agentId: agent.id, issueId: issueRef.id, runId: run.id },
      input.config.responsibleUserId ?? null, context)) noteRetryFreshReason(context, "another_person");
  }
  const retry = parseObjectValue(run.runnerProfileJson?.personRetryCheckpoint);
  // Only preparation may reconsider this server reset. Leave it on the run:
  // any subsequent retry has to prove its own opening after coalescing ends.
  const serverReset = agent.adapterType === "paperclip_runner" && onlyAfterUnfinishedRun(context) &&
    (context.savedInputFreshContinuation || context.recoveryActionId) && !context.requireSameSession &&
    !context.refusedBackupSourceRunId && !context.taskRetryRequestId && !input.task.freshByServer && !retry.digest;
  const retryCheck = (context.forceFreshSession !== true || retry.digest) &&
    (retry.digest || run.retryOfRunId || typeof context.recoveryActionId === "string" || typeof context.taskRetryRequestId === "string");
  if (taskSession && issueRef && !preTurn.failedStartId && (serverReset || retryCheck)) {
    const { restartInputChangesPerson } = await import("../fresh-continuation-fallback.js");
    let verifiedRetrySourceId: string | undefined;
    if (retry.digest && retry.writerId === taskSession.lastRunId && context.forceFreshSession === true &&
        typeof context.previousRunId === "string" && !explicitResume && !acceptedPlanWakeRoutingDecision && input.config.responsibleUserId) {
      const { personRetryCheckpoint } = await import("../native-runtime/person-retry-checkpoint.fork.js");
      const current = await personRetryCheckpoint(db, { companyId: agent.companyId, agentId: agent.id, issueId: issueRef.id,
        sourceId: context.previousRunId, actor: input.config.responsibleUserId, runId: run.id });
      if (current?.digest === retry.digest) verifiedRetrySourceId = current.firstLossId;
    }
    if (serverReset && taskSession.lastRunId && typeof taskSessionDecodedParams?.sessionId === "string" &&
        !explicitResume && !acceptedPlanWakeRoutingDecision && input.config.responsibleUserId) {
      const { unbegunStartWriter } = await import("../native-runtime/pre-turn-session.js");
      if (await unbegunStartWriter(db, { companyId: agent.companyId, agentId: agent.id, issueId: issueRef.id, runId: run.id },
          context, input.config.responsibleUserId, taskSession.lastRunId, taskSessionDecodedParams.sessionId)) {
        verifiedRetrySourceId = taskSession.lastRunId;
      }
    }
    if (await restartInputChangesPerson(db, { companyId: agent.companyId, agentId: agent.id,
      issueId: issueRef.id, runId: run.id, responsibleUserId: input.config.responsibleUserId ?? null, context, verifiedRetrySourceId })) {
      context.forceFreshSession = true;
      noteRetryFreshReason(context, "another_person");
    } else if (verifiedRetrySourceId) resetContext = { ...context, forceFreshSession: false };
  }
  const earlyResetTaskSession =
    context.workspaceSelectionChanged === true ||
    willForceFreshForToolRefresh || assignedToAnother ||
    shouldResetTaskSessionForWake(resetContext);
  const runContentDeletedPromise =
    !earlyResetTaskSession && taskSession?.lastRunId
      ? runContentDeleted(db, agent.companyId, taskSession.lastRunId)
      : Promise.resolve(false);
  runContentDeletedPromise.catch(() => {});

  const [latestAgentConfigRevision, managedInstructions] = await Promise.all([
    getLatestAgentConfigRevision(agent.companyId, agent.id),
    agentInstructionsService(db).getManagedEntryFingerprint({ ...agent, adapterConfig: runtimeConfig }),
  ]);
  const piSession = agent.adapterType === "paperclip_runner" && runtimeConfig.provider === "pi_rpc";
  const antigravity = agent.adapterType === "paperclip_runner" && runtimeConfig.provider === "acpx"
    && runtimeConfig.acpxAgent === "antigravity" && conversationKeepRuleIsOn();
  const piModelSelection = piSession && agent.adapterConfig.provider === "pi_rpc";
  let sessionConfigMetadataInput = {
      retainPiModel: !piModelSelection,
      agentIdentityKeyId: agentIdentity?.keyId,
      adapterType: agent.adapterType,
      effectiveAdapterConfig: runtimeConfig,
      managedInstructions,
      managedAiHome: managedAiRuntime?.home,
      agentRuntimeConfig: agent.runtimeConfig,
      issueOverrides: issueAssigneeOverrides,
      workspaceConfig: {
        requestedMode: requestedExecutionWorkspaceMode,
        effectiveMode: effectiveExecutionWorkspaceMode,
        issueConfigRevisionAt:
          issueContext?.updatedAt instanceof Date
            ? issueContext.updatedAt.toISOString()
            : (issueContext?.updatedAt ?? null),
        projectConfigRevisionAt:
          workspaceProjectContext?.updatedAt instanceof Date
            ? workspaceProjectContext.updatedAt.toISOString()
            : (workspaceProjectContext?.updatedAt ?? null),
        projectPolicy: projectExecutionWorkspacePolicy,
        issueSettings: issueExecutionWorkspaceSettings,
        reusableExecutionWorkspaceConfig:
          requestedReusableExecutionWorkspaceConfig,
        existingExecutionWorkspace: reusableExistingExecutionWorkspace
          ? {
              id: reusableExistingExecutionWorkspace.id,
              mode: reusableExistingExecutionWorkspace.mode,
              strategyType: reusableExistingExecutionWorkspace.strategyType,
              projectWorkspaceId:
                reusableExistingExecutionWorkspace.projectWorkspaceId,
              repoUrl: reusableExistingExecutionWorkspace.repoUrl,
              baseRef: reusableExistingExecutionWorkspace.baseRef,
              branchName: reusableExistingExecutionWorkspace.branchName,
              config: reusableExistingExecutionWorkspace.config,
            }
          : null,
      },
      environment: {
        selectionSource: environmentResolution.source,
        selectedEnvironmentId,
        selectedEnvironment: selectedEnvironmentForConfig
          ? {
              id: selectedEnvironmentForConfig.id,
              driver: selectedEnvironmentForConfig.driver,
              config: selectedEnvironmentForConfig.config,
              configRevisionAt:
                selectedEnvironmentForConfig.updatedAt instanceof Date
                  ? selectedEnvironmentForConfig.updatedAt.toISOString()
                  : (selectedEnvironmentForConfig.updatedAt ?? null),
            }
          : null,
        executionPolicy,
      },
      environmentEnv: selectedEnvironmentForConfig?.envVars ?? null,
      projectEnv: taskProjectContext?.env ?? null,
      routineEnv: routineEnvContext.env,
      secretManifest,
      runtimeSkills: runtimeSkillEntries,
      agentConfigRevision: latestAgentConfigRevision
        ? {
            id: latestAgentConfigRevision.id,
            changedKeys: latestAgentConfigRevision.changedKeys,
            configRevisionAt:
              latestAgentConfigRevision.createdAt.toISOString(),
          }
        : null,
    };
  const catalog = agent.adapterType === "paperclip_runner" ? sessionRoutingCatalog(runtimeConfig, agent.adapterConfig.model) : null;
  const digest = catalog && sessionCatalogDigest(catalog.models);
  const withoutCatalog = (candidate: SessionMetadataInput) => {
    const config = candidate.effectiveAdapterConfig;
    if (!catalog || config.managedAiRouting !== runtimeConfig.managedAiRouting) return candidate;
    return { ...candidate, effectiveAdapterConfig: { ...config, managedAiRouting: catalog.withoutModels } };
  };
  // Fork: older servers compare the complete catalog. Keep their exact writer;
  // list-free fingerprints are read candidates only.
  const sessionConfigMetadata = await buildEffectiveRunSessionConfigMetadata(sessionConfigMetadataInput);
  // Pi already applies its own account and model rules. For other managed adapters
  // save a second exact comparison without the connection's menus. The selected
  // model, provider, endpoint, credentials and every other setting still matter.
  if (managedAiRuntime && !piSession) {
    const routing = parseObjectValue(runtimeConfig.managedAiRouting);
    if (Array.isArray(routing.models) || Array.isArray(routing.harnesses)) {
      const selected = { ...routing };
      if (Array.isArray(selected.models)) delete selected.models;
      if (Array.isArray(selected.harnesses)) delete selected.harnesses;
      const comparison = await buildEffectiveRunSessionConfigMetadata({
        ...sessionConfigMetadataInput, effectiveAdapterConfig: { ...runtimeConfig, managedAiRouting: selected },
      });
      sessionConfigMetadata.offersExcludedFingerprint = comparison.fingerprint;
    }
  }
  const storedConfig = readConfigFingerprintFromSessionParams(taskSession?.sessionParamsJson);
  const storedModel = readConfiguredModelFromSessionParams(taskSession?.sessionParamsJson);
  // Fork: the switch "only managed sandboxes" decides where an agent may run, before its environment is chosen. The chosen one
  // is compared by its own id, driver and settings, so a turned switch alone ends no conversation: when the saved environment
  // is this one with the switch as it stood before, everything below is compared with that. What is saved keeps its form, so a
  // server from before this change and this one read each other's sessions.
  const environmentSaved = storedConfig && storedConfig.version === sessionConfigMetadata.version ? storedConfig.categoryFingerprints.environment : undefined;
  let comparedMetadata = sessionConfigMetadata;
  if (environmentSaved && environmentSaved !== sessionConfigMetadata.categoryFingerprints.environment) {
    const before = switchBefore(sessionConfigMetadataInput), poolKeys = { retainEnvironmentConfigKeys: ENVIRONMENT_CONFIG_KEYS_HASHED_BEFORE_POOL_EXCLUSION };
    // Also as each earlier writer saved the environment.
    const turned = await Promise.all([{}, { retainPiEnvironmentLifecycle: true }, poolKeys, { ...poolKeys, retainPiEnvironmentLifecycle: true }, { legacyComposition: true }]
      .map(writer => buildEffectiveRunSessionConfigMetadata({ ...before, ...writer })));
    if (turned.some(candidate => candidate.categoryFingerprints.environment === environmentSaved)) {
      sessionConfigMetadataInput = before;
      comparedMetadata = turned[0]!;
    }
  }
  const primary = sessionConfigMetadataInput;
  const settingsDiffer = Boolean(taskSession) && storedConfig?.fingerprint !== comparedMetadata.fingerprint;
  const configuredModel =
    readConfiguredModelFromAdapterConfig(runtimeConfig);
  const piModelMaySwitch = piModelSelection && taskSession?.lastRunId != null && taskSession.lastRunId !== run.id
    && storedConfig?.version === sessionConfigMetadata.version && isQualifiedPiSessionModel(storedModel)
    && canSwitchPiSessionModel(runtimeConfig, issueAssigneeOverrides);
  const taskSessionCredentialCompatible = !managedAiRuntime || (managedAiSession
    ? managedAiSession.compatible
    : managedAiSessionIdentityCompatible(
      taskSession?.sessionParamsJson?.paperclipAiCredentialIdentity,
      managedAiRuntime.sessionIdentity,
      managedAiRuntime.identity,
    ));
  if (context.wakeReason === PRIMARY_AGENT_LINK_MESSAGE_WAKE_REASON && taskSession && !taskSessionCredentialCompatible) {
    // A link-message run is the link person's run. The same person with another account or a new key starts a fresh
    // session below, as everywhere; a session kept by another person's run is refused before any reset is computed.
    const [kept] = taskSession.lastRunId ? await db.select({ responsibleUserId: heartbeatRuns.responsibleUserId }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, agent.companyId), eq(heartbeatRuns.id, taskSession.lastRunId))) : [];
    if (!run.responsibleUserId || kept?.responsibleUserId !== run.responsibleUserId) {
      throw new HttpError(409, "A primary agent link message cannot resume a session kept by another person.", {
        code: "responsible_person_mismatch",
      });
    }
  }
  // Fork: a change of settings starts the process anew, never the conversation (conversation-keep-rule.fork.ts holds the
  // closed list and the reasons). The exact-match replays below are asked only when this rule does not keep the session.
  const account = { managed: managedAiRuntime !== undefined, routing: runtimeConfig.managedAiRouting, env: runtimeConfig.env, manifest: secretManifest };
  if (piSession || antigravity) sessionConfigMetadata.conversationIdentity = conversationIdentityOf({ reasoningLevel: runtimeConfig.piRpcThinkingLevel, runId: run.id, person: input.config.responsibleUserId ?? null, context, ...account });
  const sandboxChange = piSession && conversationKeepRuleIsOn() && taskSession?.lastRunId && issueRef && environmentSaved
    && environmentSaved !== comparedMetadata.categoryFingerprints.environment
    ? await savedSandboxChange(db, { companyId: agent.companyId, issueId: issueRef.id, lastRunId: taskSession.lastRunId,
      selection: sessionConfigMetadataInput.environment, saved: environmentSaved, secretManifest }) : null;
  const keepRule = (piSession || antigravity) && taskSession ? await decideConversationKeep(db, {
    antigravity,
    sandboxChange: sandboxChange !== null,
    companyId: agent.companyId, agentId: agent.id, lastRunId: taskSession.lastRunId, settingsDiffer,
    storedModel: storedModel ?? null, configuredModel: configuredModel ?? null,
    sameModelRule: piModelMaySwitch || (storedModel ?? null) === (configuredModel ?? null),
    // The person and the managed account are decided there, word for word as before. Without its yes this rule keeps nothing.
    credentialCompatible: taskSessionCredentialCompatible,
    savedIdentity: taskSession.sessionParamsJson?.[SESSION_CONVERSATION_IDENTITY_KEY],
    storedManagedIdentity: taskSession.sessionParamsJson?.paperclipAiCredentialIdentity != null,
    movedByServer: piSession && movedByServer(taskSession.sessionParamsJson?.paperclipAiCredentialIdentity, input.config.movedFromGrants, input.config.responsibleUserId ?? null),
    current: sessionConfigMetadata.conversationIdentity!, ...account, agentEnv: parseObjectValue(agent.adapterConfig).env,
  }) : null;
  const changedSettings = settingsDiffer ? knownSessionConfigChanges(storedConfig, comparedMetadata) : [];
  // Both the connection block and the selected versions are hashed inside adapterConfig.
  // Rebuild it with just those old inputs. Never waive a model, mode, tool or other setting
  // merely because its fingerprint shares a category with the text.
  let antigravityRefresh = false;
  if (settingsDiffer && keepRule?.canRefreshAntigravity && keepRule.lastRun && taskSession && changedSettings?.length
      && changedSettings.every(key => key === "adapterConfig" || key === "runtimeSkills" || key === "instructions")) {
    const versions = await previousRunSkillVersionChanges(db, agent.companyId, taskSession.lastRunId, runtimeSkillEntries);
    const replay = await buildEffectiveRunSessionConfigMetadata({
      ...primary,
      effectiveAdapterConfig: { ...runtimeConfig, paperclipConnectionInstructions: keepRule.lastRun.connectionInstructions ?? null },
      previousSkillVersions: versions ? Object.fromEntries(versions.map(v => [v.key, v.from])) : undefined,
    });
    antigravityRefresh = knownSessionConfigChanges(storedConfig, replay)?.every(key => key === "instructions") === true;
  }
  const keptByRule = settingsDiffer && keepRule !== null && conversationKeepRuleIsOn() && changedSettings !== null && changedSettings.length > 0
    && changedSettings.every(category => (keepRule.keptCategories as readonly string[]).includes(category));
  const differsFromPrimary = settingsDiffer && !keptByRule;
  // A change of writer alone is not a change of settings. In particular a
  // failed run can republish an older checkpoint with its own skill versions.
  // On an exact match, authorize against the run that owns the checkpoint.
  // A default selected outside the hints does not mean the catalog changed.
  // Only replay a list-free writer for that default if its omitted list is
  // provably unchanged. The next save includes the full list in that case.
  // Fork: compare a list-free writer only on a same-version miss.
  const alternate = differsFromPrimary && storedConfig?.version === sessionConfigMetadata.version &&
    (catalog?.listed || (digest && taskSession?.sessionParamsJson?.[SESSION_OMITTED_CATALOG_KEY] === digest))
    ? withoutCatalog(primary) : null;
  const priorRouting = alternate ? await buildEffectiveRunSessionConfigMetadata(alternate) : null;
  // Fork: the expanded blank-key writer existed both before and after catalog
  // omission. Replay only the shapes allowed above, never a removed catalog.
  // An exact writer-only match still checks the selected checkpoint's skills.
  const differsFromRouting = differsFromPrimary && (!priorRouting || priorRouting.fingerprint !== storedConfig?.fingerprint);
  const expandedWriters = managedAiRuntime && differsFromRouting && storedConfig?.version === sessionConfigMetadata.version
    ? (alternate ? [primary, alternate] : [primary]).map(candidate => ({ ...candidate, retainExpandedAuthPlaceholders: true }))
    : [];
  const expandedMetadata = await Promise.all(expandedWriters.map(candidate => buildEffectiveRunSessionConfigMetadata(candidate)));
  const storedFingerprintDiffers = differsFromRouting && !expandedMetadata.some(candidate => candidate.fingerprint === storedConfig?.fingerprint);
  const compatibleInputs: SessionMetadataInput[] = [];
  const taskSessionId = readNonEmptyString(taskSessionDecodedParams?.sessionId);
  const binding = { companyId: agent.companyId, agentId: agent.id, responsibleUserId: input.config.responsibleUserId ?? null };
  const priorSources = taskSession?.sessionParamsJson?.__paperclipConnectionSources as Record<string, string> | undefined;
  const legacySourceRunId = taskSession?.sessionParamsJson?.__paperclipConnectionSourceRunId ?? taskSession?.lastRunId;
  const inventory = piSession && issueRef && storedFingerprintDiffers ? await connectionInventory(db, binding) : null;
  const availability = inventory && storedFingerprintDiffers && taskSession?.lastRunId && isNativeSessionId(taskSessionId) && issueRef
    ? await connectionAvailabilityReplay(db, { ...binding, inventory, savedDigests: priorSources, legacySourceRunId, issueId: issueRef.id,
      sessionId: taskSessionId, savedRunId: taskSession.lastRunId, candidate: sessionConfigMetadataInput }) : null;
  const importedManagedInstructions = Boolean(storedFingerprintDiffers && sessionConfigMetadataInput.managedInstructions?.contentHash);
  if (importedManagedInstructions) {
    compatibleInputs.push({ ...sessionConfigMetadataInput, retainManagedInstructionPaths: true });
  }
  if (managedAiRuntime && aiBinding && taskSession && storedFingerprintDiffers) {
    const revisions = requestedAiBinding?.mode === "router"
      ? await db.select().from(agentConfigRevisions).where(and(eq(agentConfigRevisions.companyId, agent.companyId), eq(agentConfigRevisions.agentId, agent.id))).orderBy(desc(agentConfigRevisions.createdAt), desc(agentConfigRevisions.id)).limit(21)
      : [];
    const candidates = aiConnectionSessionCompatibilityInputs({
      effectiveAdapterConfig: runtimeConfig, agentRuntimeConfig: agent.runtimeConfig,
      agentConfigRevision: sessionConfigMetadataInput.agentConfigRevision,
      issueOverrides: issueAssigneeOverrides, originalIssueOverrides: originalAiIssueOverrides,
      binding: aiBinding, router: requestedAiBinding?.mode === "router",
      storedIdentity: taskSession.sessionParamsJson?.paperclipAiCredentialIdentity,
      sessionIdentity: managedAiRuntime.sessionIdentity, credentialIdentity: managedAiRuntime.identity, revisions,
      sharedGrantMigration: managedAiSession?.sharedGrantMigration === true,
    });
    compatibleInputs.push(...candidates.flatMap(candidate => [
      { ...sessionConfigMetadataInput, ...candidate },
      ...(importedManagedInstructions ? [{ ...sessionConfigMetadataInput, ...candidate, retainManagedInstructionPaths: true }] : []),
    ]));
  }
  if (availability) {
    compatibleInputs.push(...[sessionConfigMetadataInput, ...compatibleInputs].map(candidate => previousConnectionSelection(candidate, availability.saved)));
  }
  // Sessions saved while the run's availability notice was part of the standing connection
  // instructions match the same instructions composed that way; their next publication saves the new composition.
  // Only omissions verified to mean the same connections the saved notice named (by connection id; the notice holds names).
  const omissions = storedFingerprintDiffers && input.config.connectionInstructionOmissions?.length
    ? await verifiedLegacyNoticeOmissions(db, { companyId: agent.companyId, omissions: input.config.connectionInstructionOmissions,
      savedRunId: taskSession?.lastRunId }) : [];
  if (omissions.length) {
    compatibleInputs.push(...[sessionConfigMetadataInput, ...compatibleInputs]
      .flatMap(candidate => { const prior = priorConnectionInstructionComposition(candidate, omissions); return prior ? [prior] : []; }));
  }
  // smarty-dev#25608: every Pi launch, a resumed session included, gets a fresh lease of
  // the selected skill versions (--skill), and Pi lists skills at startup. An added skill
  // or a new version reaches the saved session; replay the old selection only for comparison.
  // A warm process holding the old lease has a different digest and must retire.
  const skillVersionChanges = piSession && taskSession && storedFingerprintDiffers && storedConfig?.version === sessionConfigMetadata.version
    ? await previousRunSkillVersionChanges(db, agent.companyId, taskSession.lastRunId, runtimeSkillEntries)
    : null;
  if (skillVersionChanges) {
    const previousSkillVersions = Object.fromEntries(skillVersionChanges.map(change => [change.key, change.from]));
    compatibleInputs.push(...[sessionConfigMetadataInput, ...compatibleInputs].map(candidate => ({ ...candidate, previousSkillVersions })));
  }
  // Fork: a session saved while its project workspace policy still hashed defaultProjectWorkspaceId
  // (0553 folded it into is_primary and removed the key). Only when the stored fingerprint differs,
  // compare the same inputs with the project's primary workspace id as that field. The primary
  // fingerprint is still built and saved as today, so the next run matches directly.
  const projectPolicyProjectId = workspaceProjectContext?.id ?? taskProjectContext?.id ?? issueRef?.projectId ?? null;
  const projectPrimaryWorkspaceId = storedFingerprintDiffers && projectExecutionWorkspacePolicy && projectPolicyProjectId
    ? await readProjectPrimaryWorkspaceId(db, agent.companyId, projectPolicyProjectId)
    : null;
  if (projectPrimaryWorkspaceId && projectExecutionWorkspacePolicy) {
    compatibleInputs.push(...[sessionConfigMetadataInput, ...compatibleInputs].map(candidate => {
      const workspaceConfig = parseObjectValue(candidate.workspaceConfig);
      return {
        ...candidate,
        workspaceConfig: {
          ...workspaceConfig,
          projectPolicy: {
            ...parseObjectValue(workspaceConfig.projectPolicy),
            defaultProjectWorkspaceId: projectPrimaryWorkspaceId,
          },
        },
      };
    }));
  }
  // A Pi session saved while its Runner lifecycle keys were still hashed in the environment
  // category: the same inputs with those keys put back (PI_REATTACH_ENVIRONMENT_CONFIG_KEYS).
  if (piSession && storedFingerprintDiffers) {
    compatibleInputs.push(...[sessionConfigMetadataInput, ...compatibleInputs]
      .map(candidate => ({ ...candidate, retainPiEnvironmentLifecycle: true })));
  }
  // A session saved while the sandbox pool keys (and, for Pi, `from`) were still hashed in the environment
  // category: the same inputs, every earlier candidate included, with those keys put back.
  if (storedFingerprintDiffers) {
    compatibleInputs.push(...[sessionConfigMetadataInput, ...compatibleInputs]
      .map(candidate => ({ ...candidate, retainEnvironmentConfigKeys: ENVIRONMENT_CONFIG_KEYS_HASHED_BEFORE_POOL_EXCLUSION })));
  }
  // Fork: a session saved without a fingerprint for each category does not say whether the switch was turned: try both.
  if (storedFingerprintDiffers && !environmentSaved) compatibleInputs.push(...[sessionConfigMetadataInput, ...compatibleInputs].map(switchBefore));
  const legacyInputs = storedFingerprintDiffers
    ? [sessionConfigMetadataInput, ...compatibleInputs].map(candidate => ({ ...candidate, legacyComposition: true }))
    : [];
  const previousPiInputs = piSession && storedConfig && storedFingerprintDiffers && storedConfig.version === sessionConfigMetadata.version
    ? [sessionConfigMetadataInput, ...compatibleInputs].map(candidate => ({
        ...candidate,
        previousPiFingerprint: {
          fingerprint: storedConfig.fingerprint,
          agentConfig: agent.adapterConfig,
          configuredModel: piModelSelection ? storedModel : null,
        },
      })) : [];
  const compatibleCandidateInputs: SessionMetadataInput[] = [...compatibleInputs, ...legacyInputs, ...previousPiInputs];
  // Fork: a published skill can change at the same time as the writer.
  if (skillVersionChanges && expandedWriters.length) {
    const previousSkillVersions = Object.fromEntries(skillVersionChanges.map(change => [change.key, change.from]));
    compatibleCandidateInputs.push(...expandedWriters.map(candidate => ({ ...candidate, previousSkillVersions })));
  }
  const compatibleConfigMetadata: EffectiveRunSessionConfigMetadata[] = await Promise.all(
    compatibleCandidateInputs.map(candidate => buildEffectiveRunSessionConfigMetadata(candidate)),
  );
  // Fork: keep the candidate and its metadata at the same index. Never publish a replay.
  compatibleCandidateInputs.push(...expandedWriters);
  compatibleConfigMetadata.push(...expandedMetadata);
  if (comparedMetadata !== sessionConfigMetadata) {
    compatibleCandidateInputs.push(primary);
    compatibleConfigMetadata.push(comparedMetadata);
  }
  if (alternate && priorRouting) {
    const replays = compatibleInputs.map(withoutCatalog);
    compatibleCandidateInputs.push(alternate, ...replays);
    compatibleConfigMetadata.push(priorRouting, ...await Promise.all(replays.map(candidate => buildEffectiveRunSessionConfigMetadata(candidate))));
  }
  const keptByExactSkillVersionReplay = Boolean(skillVersionChanges && storedConfig && compatibleCandidateInputs.some((candidate, index) =>
    candidate.previousSkillVersions && compatibleConfigMetadata[index]!.version === storedConfig.version
      && compatibleConfigMetadata[index]!.fingerprint === storedConfig.fingerprint));
  // The saved session matched only under the previous connection-instruction composition (its digest differs from this run's).
  const instructionsDigest = (candidate: SessionMetadataInput) =>
    (candidate.effectiveAdapterConfig.paperclipConnectionInstructions as ConnectionInstructionsSnapshot | null | undefined)?.digest ?? null;
  const keptByExactPriorConnectionComposition = Boolean(omissions.length && storedConfig && compatibleCandidateInputs.some((candidate, index) =>
    instructionsDigest(candidate) !== instructionsDigest(sessionConfigMetadataInput)
      && compatibleConfigMetadata[index]!.version === storedConfig.version
      && compatibleConfigMetadata[index]!.fingerprint === storedConfig.fingerprint));
  if (willForceFreshForToolRefresh) {
    context.forceFreshSession = true;
  }
  const wakeSessionResetReason = describeSessionResetReason(resetContext);
  const sessionConfigFreshness = resolveTaskSessionConfigFreshness({
    hasTaskSession: taskSession != null,
    // The complete fingerprint still gates continuation. Keep the exact model for the writer.
    configuredModel: piModelMaySwitch ? null : configuredModel,
    taskSessionParams:
      taskSession?.sessionParamsJson ?? taskSessionDecodedParams,
    configMetadata: sessionConfigMetadata,
    compatibleConfigMetadata,
    wakeResetReason: wakeSessionResetReason,
    preserveLegacySessionWithoutConfigMetadata:
      acceptedPlanContinuationWake && !acceptedPlanWakeRoutingDecision && !agentIdentity,
    // A Pi launch, a resumed session included, reads the agent's
    // instructions from the run's own launch, so an instructions edit reaches the
    // saved conversation at its next turn. The native layer resumes it cold: a warm
    // process holding the old text is never reattached (its config digest differs).
    // Fork: the same holds for the other settings on the keep rule's list.
    compatibleChangedCategories: antigravityRefresh ? changedSettings! : keepRule?.keptCategories,
    // Every compatible candidate (a skill replay, an earlier hashing, an imported managed bundle, any combination) is also
    // compared with the saved session's categories: one that differs in the allowed category alone keeps it.
    candidateConfigMetadata: compatibleConfigMetadata,
  });
  // What each authorization needs is decided by the candidate that kept the session: the skill versions are nominated when it
  // replays the saved versions, the notice is told when it composes the previous connection instructions. Both can hold at once
  // (and with an instructions edit); neither is nominated by a candidate that did not build it.
  const keptCandidate = sessionConfigFreshness.keptCandidateIndex !== undefined
    ? compatibleCandidateInputs[sessionConfigFreshness.keptCandidateIndex]! : null;
  const keptBySkillVersionReplay = keptByExactSkillVersionReplay || (keptCandidate?.previousSkillVersions !== undefined && keptCandidate !== null);
  const keptByPriorConnectionComposition = keptByExactPriorConnectionComposition
    || (omissions.length > 0 && keptCandidate !== null && instructionsDigest(keptCandidate) !== instructionsDigest(sessionConfigMetadataInput));
  const workspaceSelectionChanged = context.workspaceSelectionChanged === true;
  const resetForWake = shouldResetTaskSessionForWake(resetContext);
  let resetTaskSession = workspaceSelectionChanged || resetForWake || assignedToAnother || sessionConfigFreshness.reset || keepRule?.trustReset === true || keepRule?.providerReset === true;
  const sessionResetReasons = [...sessionConfigFreshness.reasons];
  if (assignedToAnother) sessionResetReasons.push(PERSON_RESET_REASON);
  if (keepRule?.trustReset) sessionResetReasons.push(TRUST_RESET_REASON);
  if (keepRule?.providerReset) sessionResetReasons.push(PROVIDER_RESET_REASON);
  if (workspaceSelectionChanged) sessionResetReasons.push(WORKSPACE_SELECTION_RESET_REASON);
  // The fingerprint check omits wake reasons when there is no saved task session.
  if (resetForWake && wakeSessionResetReason && !sessionResetReasons.includes(wakeSessionResetReason)) {
    sessionResetReasons.push(wakeSessionResetReason);
  }
  // Upstream (run content deletion): a run whose content was deleted never hands its session on, for any provider.
  // The lookup started early (upstream overlap); it reads false when an earlier reset already applies.
  if (!resetTaskSession && await runContentDeletedPromise) {
    resetTaskSession = true;
    sessionResetReasons.push(DELETED_RUN_CONTENT_RESET_REASON);
  }
  // Fork: a message can be bound to a saved conversation that the server has closed to this run. The run would choose a new one, and be refused.
  const boundTo = context.requireSameSession !== true ? parseObjectValue(context.preTurnRetrySession) : {};
  let closedByServer = false;
  if (pinnedBinding && taskSession && !resetTaskSession && boundTo.receivingRunId === run.id && typeof boundTo.sessionId === "string") {
    const { savedSessionClosedTo } = await import("../native-runtime/native-session-resume.js");
    closedByServer = await savedSessionClosedTo(db, { companyId: agent.companyId, agentId: agent.id, issueId: pinnedBinding.issueId,
      normalizedSessionId: boundTo.sessionId, currentRunId: run.id, beforeCreatedAt: run.createdAt, passFallenStarts: true });
    if (closedByServer) {
      resetTaskSession = true;
      sessionResetReasons.push(SERVER_RESET_REASON);
    }
  }
  const sessionResetReason = sessionResetReasons.join("; ") || null;
  // Fork: what the person is told in the "New session" line. Without one the line names no reason, as before.
  const retryReason = retryFreshReason(context, run.retryOfRunId ?? null);
  const personResetReason = closedByServer && taskSessionCredentialCompatible ? SERVER_RESET_REASON : keepRule !== null && conversationKeepRuleIsOn() ? resetReasonForPerson({
    wake: { forceFresh: context.forceFreshSession === true,
      byServer: Boolean(input.task.freshByServer || run.retryOfRunId || context.retryOfRunId || context.recoveryActionId || context.previousRunId), reason: context.wakeReason, workspaceSelectionChanged,
      retry: retryReason }, reset: resetTaskSession,
    credentialCompatible: taskSessionCredentialCompatible, contentDeleted: sessionResetReasons.includes(DELETED_RUN_CONTENT_RESET_REASON), decision: keepRule, changedCategories: sessionConfigFreshness.changedCategories,
    modelChanged: !piModelMaySwitch && (storedModel ?? null) !== (configuredModel ?? null), assignedToAnother,
  }) : assignedToAnother ? PERSON_RESET_REASON : resetTaskSession ? retryReason : null;
  // Fork: a waiting message can be bound to the saved conversation. Whether this run goes on in that one is known only now.
  if (pinnedBinding && (undecidedRecord || context.preTurnRetrySession != null)) {
    const { replacePinnedSession } = await import("../native-runtime/pre-turn-session.js");
    await replacePinnedSession(db, pinnedBinding, run.nativeSessionId ?? null, context,
      taskSession != null && !resetTaskSession && taskSessionCredentialCompatible, undecidedRecord);
  }
  const taskSessionForRun = resetTaskSession ? null : taskSession;
  // Only a candidate here: runtime selection records it once the native checkpoint
  // proves the saved session itself resumed, so a new thread is never reported as kept.
  const skillVersionsReplayed = !resetTaskSession && keptBySkillVersionReplay ? skillVersionChanges ?? [] : [];
  // Only a candidate, as for skills: the native layer must still prove a cold resume.
  // A freshness decision without the fork's kept list (upstream's shape) keeps nothing.
  const owedBefore = !resetTaskSession && piSession && taskSession ? readSessionNoticeOwed(taskSession.sessionParamsJson) : [];
  const instructionsReplayed = !antigravity && !resetTaskSession && ((sessionConfigFreshness.keptChangedCategories ?? []).includes("instructions")
    || owedBefore.includes("instructions"));
  // Only a candidate, as for skills: the native layer resumes only this exact saved session under it.
  const connectionNoticeReplayed = !resetTaskSession && !availability && keptByPriorConnectionComposition ? [...omissions] : [];
  /**
   * Fork: the authorizations for a saved native context that the fingerprint did not account for. A run that was live across an install
   * and finished under a new controller leaves the row republished in the NEW composition while its checkpoint still holds the OLD one
   * (the notice in its connection instructions, or the skill versions it started with): the fingerprints are equal, so the candidates
   * above built nothing, and the native gate refused the saved context. The native layer holds both runtime-context digests; only when
   * they differ does it call this, and only then are the verified omissions and the previous run's skill versions read, so a run whose
   * saved context equals its own costs no statement. It answers with what preparation already built when the fingerprints differed.
   * The native gate still accepts only a saved block that is exactly the standing block with this run's notice, and skill changes only
   * when versions are all that changed.
   */
  const authorizeSavedContext = async (digests: {
    saved: string | null | undefined; current: string | null | undefined;
    /** The run whose checkpoint the native layer selected as the session's source. */
    savedRunId: string | null | undefined;
  }) => {
    if (resetTaskSession || !taskSession || (digests.saved && digests.saved === digests.current)) {
      return { connectionNoticeReplayed, skillVersionsReplayed };
    }
    // Built at preparation against the row's last run; right as it stands only when that run is the selected source. A session id names a
    // conversation, not a run: a failed run can follow the selected source and write the row. When the fingerprint differs, the row's
    // compatibility gate stands (a candidate matched it) but every authorization it built is revalidated against the selected source, which
    // must prove the same omissions, or its own complete skill change to this run's versions (the row's change need not equal it); on disagreement or missing proof it is dropped (fail closed).
    if (!digests.savedRunId) return { connectionNoticeReplayed: [], skillVersionsReplayed: [] };
    if (storedFingerprintDiffers && digests.savedRunId === taskSession.lastRunId) {
      return { connectionNoticeReplayed, skillVersionsReplayed, ...(availability ? { connectionAvailability: availability.authorization } : {}) };
    }
    const sourceOmissions = (storedFingerprintDiffers ? connectionNoticeReplayed.length > 0 : true) && input.config.connectionInstructionOmissions?.length
      ? await verifiedLegacyNoticeOmissions(db, { companyId: agent.companyId, omissions: input.config.connectionInstructionOmissions,
        savedRunId: digests.savedRunId }) : [];
    const sourceSkills = (storedFingerprintDiffers ? skillVersionsReplayed.length > 0 : true)
      && piSession && storedConfig?.version === sessionConfigMetadata.version
      ? await previousRunSkillVersionChanges(db, agent.companyId, digests.savedRunId, runtimeSkillEntries) : null;
    if (!storedFingerprintDiffers) return { connectionNoticeReplayed: [...sourceOmissions], skillVersionsReplayed: sourceSkills ?? [] };
    const sameOmissions = connectionNoticeReplayed.length > 0 && sourceOmissions.length === connectionNoticeReplayed.length
      && connectionNoticeReplayed.every(({ id }) => sourceOmissions.some(source => source.id === id));
    // The row's candidate matched (the replay of the last run's versions), which gates the session as a whole. What is authorized is the selected
    // source's own, complete change to this run's versions, proven against its record: a failed run that resolved another version before the source
    // was selected (A v0, failed B v1, C v2) leaves the row's change (v1 to v2) different from the source's (v0 to v2). Every skill the row's change
    // names must be changed by the source too, to the same version; a source with no record, or one that does not reach them, authorizes nothing.
    const sourceCoversRow = skillVersionsReplayed.length > 0 && (sourceSkills?.length ?? 0) > 0
      && skillVersionsReplayed.every(({ key, to }) => sourceSkills!.some(source => source.key === key && source.to === to));
    return { connectionNoticeReplayed: sameOmissions ? connectionNoticeReplayed : [], skillVersionsReplayed: sourceCoversRow ? [...sourceSkills!] : [] };
  };
  if (managedAiRuntime?.sharedIdentity) {
    // Every save of this run (the native publication, goal checkpoints, completion) carries the continued conversation's
    // audience record forward; an explicitly chosen source's history is unknown, so it counts as reachable.
    sessionConfigMetadata.sharedAudience = {
      continued: (explicitResume !== null || taskSessionForRun != null) && taskSessionCredentialCompatible,
      previous: explicitResume ? null : readSharedAudience(taskSessionForRun?.sessionParamsJson, taskSessionForRun?.lastRunId),
    };
  }
  // A real stored identity change must let stock choose a new native session.
  const credentialIdentityResetRunId = taskSession?.sessionParamsJson?.paperclipAiCredentialIdentity != null &&
    !taskSessionCredentialCompatible ? run.id : null;
  // Names the reset only; it never decides one.
  const credentialIdentityResetReason = credentialIdentityResetRunId !== null && managedAiRuntime
    ? nameCredentialIdentityReset(taskSession?.sessionParamsJson?.paperclipAiCredentialIdentity, managedAiRuntime) : null;
  const taskResumeSessionId = taskSessionCredentialCompatible && taskSessionForRun?.lastRunId &&
    taskSessionForRun.lastRunId !== run.id && isNativeSessionId(taskSessionId) ? taskSessionId : null;
  if (piSession && issueRef) {
    // Replay verifies only the sources entering or leaving this turn. Publishing the entire current
    // inventory would silently accept a different grant or edited guidance for a still-hidden source.
    // This includes a re-entry by the pointer's own run, which has no next-run resume nomination.
    if (taskSessionForRun && taskSessionCredentialCompatible && isNativeSessionId(taskSessionId)) {
      if (priorSources) sessionConfigMetadata.connectionSources = priorSources;
      else if (isNativeSessionId(legacySourceRunId)) sessionConfigMetadata.connectionSourceRunId = legacySourceRunId;
      else sessionConfigMetadata.connectionSources = {}; // No verifiable source; do not enroll hidden apps.
    } else {
      sessionConfigMetadata.connectionSources = inventoryDigests(inventory ?? await connectionInventory(db, binding));
    }
  }
  // Fork: under the keep rule the native layer may take any change of settings for this saved session, also where the sums
  // show none: a run that failed can have saved the row under settings its conversation never saw. Not where only an
  // exact-match comparison kept it: that has its own, narrower authority there.
  const antigravitySourceRunId = antigravityRefresh && taskResumeSessionId && !explicitResume ? taskSession?.lastRunId ?? undefined : undefined;
  const settingsKept = piSession && keepRule !== null && conversationKeepRuleIsOn() && !resetTaskSession && taskSessionCredentialCompatible
    && keepRule.samePerson && (keptByRule || !settingsDiffer)
    && sessionConfigMetadata.conversationIdentity?.trust === "standard";
  const settingsLines = settingsKept && taskSession ? boundedLines([
    ...(sandboxChange === "settings" ? ["Your sandbox was recreated with new settings. Files outside your work and home folders are gone",
      "nothing you started is still running. Check what you installed before relying on it"] : []),
    ...readSettingsNoticeOwed(taskSession.sessionParamsJson),
    ...(settingsDiffer ? settingsChangeLines({ changed: changedSettings ?? [], lastRun: keepRule.lastRun, skills: runtimeSkillEntries,
      connectionInstructions: runtimeConfig.paperclipConnectionInstructions as ConnectionInstructionsSnapshot | null | undefined,
      manifest: secretManifest, agentEnv: parseObjectValue(agent.adapterConfig).env }) : []),
    // The model is not part of the sums: Pi switches it in the saved conversation. Said once, by the same line.
    ...(storedModel && configuredModel && storedModel !== configuredModel ? [`your model is now ${JSON.stringify(configuredModel)}`] : []),
    ...(keepRule.savedReasoningLevel !== undefined && keepRule.savedReasoningLevel !== sessionConfigMetadata.conversationIdentity?.reasoningLevel
      ? [`your reasoning level is now ${JSON.stringify(sessionConfigMetadata.conversationIdentity?.reasoningLevel ?? "default")}`] : [])]) : [];
  if (settingsLines.length > 0) {
    sessionConfigMetadata.settingsNoticeCarried = settingsLines;
    if (isContextCompactionRun(context)) sessionConfigMetadata.settingsNoticeOwed = settingsLines;
  }
  const getFreshSessionHandoff = issueRef ? createNativeSessionHandoffLoader({
    db, companyId: agent.companyId, issueId: issueRef.id, agentId: agent.id, before: run.createdAt, responsibleUserId: run.responsibleUserId,
    person: input.config.responsibleUserId ?? null,
    throughCommentId: readNonEmptyString(context.conversationReplayThroughCommentId) ?? (context.interactionKind ? null : wakeCommentId),
    excludeCommentIds: [...new Set([...queuedCommentIdsFromRunContext(context),
      // A chat has no execution continuation to supply the exclusions.
      ...(input.task.excludedHistoryIds ?? await historyExclusions(db, { companyId: agent.companyId, issueId: issueRef.id,
        agentId: agent.id, runId: run.id, leavesWaitingMessages: context.leavesWaitingMessages === true })),
      ...[wakeCommentId, readNonEmptyString(context.wakeCommentId), readNonEmptyString(context.commentId)]
        .filter((id): id is string => id !== null)])],
    notContinued: personResetReason === SERVER_RESET_REASON, // Fork: the agent reads what the person does
    openingRun: { id: run.id, takenIn: () => continuationOriginCommentIds(context) },
    retryReason: retryReason || typeof context.taskRetryRequestId === "string" ? personResetReason ?? credentialIdentityResetReason : null,
  }) : undefined;
  const previousSessionParams =
    explicitResumeSessionParams ??
    (isCanonicalSessionIdForAdapter(
      agent.adapterType,
      explicitResumeSessionDisplayId,
    )
      ? { sessionId: explicitResumeSessionDisplayId }
      : null) ??
    normalizeResumeParamsForAdapter(
      agent.adapterType,
      stripPaperclipSessionMetadataFromSessionParams(
        sessionCodec.deserialize(
          taskSessionForRun?.sessionParamsJson ?? null,
        ),
      ),
    );
  // Legacy plugins can consume the existing context field on a known-fresh
  // dispatch. Built-ins also load lazily if their resume attempt fails.
  if (agent.adapterType !== "paperclip_runner" && !previousSessionParams && getFreshSessionHandoff) {
    const handoff = await getFreshSessionHandoff();
    if (handoff) context.paperclipFreshSessionHandoffMarkdown = handoff;
  }
  // The carried categories this run's turn is to tell the conversation about. A run that delivers them saves nothing owed. A Compact now run
  // is an empty maintenance turn, and a run may fail before its turn is dispatched: both save the row under the current fingerprints (which
  // describe the checkpoint), so they record the debt on the row instead, and the next task turn tells the conversation. Any save of a run
  // that delivered clears it.
  if (piSession) {
    const carried: SessionNoticeOwedCategory[] = [];
    if (instructionsReplayed) carried.push("instructions");
    if (taskResumeSessionId && (owedBefore.includes("connectionInstructions") ||
      availability?.lost.some(id => !input.config.connectionInstructionOmissions?.some(omission => omission.id === id)))) {
      addUnavailableConnectionNotice(context);
      carried.push("connectionInstructions");
    }
    if (carried.length > 0) sessionConfigMetadata.noticeCarried = carried;
    if (carried.length > 0 && isContextCompactionRun(context)) sessionConfigMetadata.noticeOwed = carried;
  }
  return { sessionConfigMetadata, configuredModel, sessionConfigFreshness, resetTaskSession, sessionResetReason, sessionResetReasons, personResetReason, taskSessionForRun,
    antigravitySourceRunId, settingsKept, settingsChanged: antigravitySourceRunId !== undefined || (settingsKept && settingsDiffer), settingsNotice: settingsChangeNotice(settingsLines),
    skillVersionsReplayed, instructionsReplayed, connectionNoticeReplayed, authorizeSavedContext, taskSessionCredentialCompatible, credentialIdentityResetRunId, credentialIdentityResetReason, taskResumeSessionId, getFreshSessionHandoff, previousSessionParams,
    // Fork: after a change of workspace settings the folder is chosen as for a new conversation. The saved session's own
    // folder would otherwise answer for the changed setting; the native check then compares the two folders.
    folderSessionParams: explicitResume === null && keptByRule && (changedSettings ?? []).includes("workspaceConfig") ? null : previousSessionParams };
}

export interface HeartbeatAdapterSessionInput {
  agent: typeof agents.$inferSelect;
  task: {
    context: Record<string, unknown>;
    taskKey: string | null;
    issueId: string | null;
    continuationSummary: TaskContext["continuationSummary"];
    executionContinuation: TaskContext["executionContinuation"];
  };
  session: {
    runtime: { sessionId: string | null };
    taskSession: TaskSession;
    sessionCodec: SessionCodec;
    explicitResumeSessionDisplayId: string | null;
    runtimeSessionParams: Record<string, unknown> | null;
    managedAiRuntime: ManagedAiRuntime | undefined;
    prepared: Awaited<ReturnType<typeof prepareHeartbeatSession>>;
  };
  workspace: Pick<PreparedWorkspace, "latestWorkspaceConfigMetadata" | "workspaceConfigFreshness" | "reusedExecutionWorkspace" | "resolvedWorkspaceReusePolicy" | "persistedExecutionWorkspace"> & {
    runtimeWorkspaceWarnings: string[];
    requestedShouldReuseExisting: boolean;
    workspaceReuseRequest: WorkspaceInput["reuse"]["workspaceReuseRequest"];
  };
  evaluateSessionCompaction: RunState["evaluateSessionCompaction"];
}

/** Resolves adapter identity after workspace preparation, retaining in-place context and delta updates. */
export async function resolveHeartbeatAdapterSession(input: HeartbeatAdapterSessionInput) {
  const { agent, evaluateSessionCompaction } = input;
  const { context, taskKey, issueId, continuationSummary, executionContinuation } = input.task;
  const { runtime, taskSession, sessionCodec, explicitResumeSessionDisplayId, runtimeSessionParams, managedAiRuntime, prepared } = input.session;
  const { sessionConfigMetadata, sessionConfigFreshness, resetTaskSession, taskSessionForRun, taskSessionCredentialCompatible, previousSessionParams } = prepared;
  const { latestWorkspaceConfigMetadata, workspaceConfigFreshness, reusedExecutionWorkspace, resolvedWorkspaceReusePolicy, persistedExecutionWorkspace, runtimeWorkspaceWarnings, requestedShouldReuseExisting, workspaceReuseRequest } = input.workspace;
  const runtimeSessionFallback =
    taskKey || resetTaskSession
      ? null
      : isCanonicalSessionIdForAdapter(agent.adapterType, runtime.sessionId)
        ? runtime.sessionId
        : null;
  const runtimeSessionDisplayId = truncateDisplayId(
    explicitResumeSessionDisplayId ??
      taskSessionForRun?.sessionDisplayId ??
      (sessionCodec.getDisplayId
        ? sessionCodec.getDisplayId(runtimeSessionParams)
        : null) ??
      readNonEmptyString(runtimeSessionParams?.sessionId) ??
      runtimeSessionFallback,
  );
  let previousSessionDisplayId = requiresCanonicalSessionIds(
    agent.adapterType,
  )
    ? truncateDisplayId(
        readNonEmptyString(previousSessionParams?.sessionId) ??
          (isCanonicalSessionIdForAdapter(
            agent.adapterType,
            runtimeSessionDisplayId,
          )
            ? runtimeSessionDisplayId
            : null) ??
          runtimeSessionFallback,
      )
    : runtimeSessionDisplayId;
  let runtimeSessionIdForAdapter =
    readNonEmptyString(runtimeSessionParams?.sessionId) ??
    runtimeSessionFallback;
  let runtimeSessionParamsForAdapter = normalizeSessionParams(
    stripPaperclipSessionMetadataFromSessionParams(runtimeSessionParams),
  );

  const sessionCompaction = await evaluateSessionCompaction({
    agent,
    sessionId: previousSessionDisplayId ?? runtimeSessionIdForAdapter,
    issueId,
    continuationSummaryBody: continuationSummary?.body ?? null,
  });
  if (sessionCompaction.rotate) {
    context.paperclipSessionHandoffMarkdown =
      sessionCompaction.handoffMarkdown;
    context.paperclipSessionRotationReason = sessionCompaction.reason;
    context.paperclipPreviousSessionId =
      previousSessionDisplayId ?? runtimeSessionIdForAdapter;
    runtimeSessionIdForAdapter = null;
    runtimeSessionParamsForAdapter = null;
    previousSessionDisplayId = null;
    if (sessionCompaction.reason) {
      runtimeWorkspaceWarnings.push(
        `Starting a fresh session because ${sessionCompaction.reason}.`,
      );
    }
  } else {
    delete context.paperclipSessionHandoffMarkdown;
    delete context.paperclipSessionRotationReason;
    delete context.paperclipPreviousSessionId;
  }

  if (managedAiRuntime) {
    sessionConfigMetadata.aiCredentialIdentity = managedAiRuntime.sessionIdentity;
    if (!taskSessionCredentialCompatible) {
      runtimeSessionIdForAdapter = null;
      runtimeSessionParamsForAdapter = null;
      previousSessionDisplayId = null;
      delete executionContinuation?.resumeDelta;
    }
  }
  const runtimeForAdapter = {
    sessionId: runtimeSessionIdForAdapter,
    sessionParams: runtimeSessionParamsForAdapter,
    sessionDisplayId: previousSessionDisplayId,
    taskKey,
  };
  // A delta is safe only when the selected provider session is exactly the
  // task session whose last dispatch supplied the baseline history.
  if (
    executionContinuation?.resumeDelta &&
    (!taskSessionForRun ||
      !taskSession?.sessionDisplayId ||
      runtimeForAdapter.sessionDisplayId !== taskSession.sessionDisplayId ||
      resetTaskSession)
  ) {
    delete executionContinuation.resumeDelta;
  }
  const configFreshnessResultMetadata = {
    version: sessionConfigMetadata.version,
    session: {
      fingerprintVersion: sessionConfigMetadata.version,
      categories: sessionConfigMetadata.categories,
      reset: resetTaskSession,
      // This identity-only reset is independent of configuration freshness.
      // Bind its authority to this run; a matching start receipt is still required.
      credentialIdentityResetRunId: prepared.credentialIdentityResetRunId,
      credentialIdentityResetReason: prepared.credentialIdentityResetReason,
      resetReasons: prepared.sessionResetReasons,
      ...(prepared.personResetReason ? { personResetReason: prepared.personResetReason } : {}),
      changedCategories: sessionConfigFreshness.changedCategories,
      keptChangedCategories: sessionConfigFreshness.keptChangedCategories,
      taskSessionAvailable: taskSession != null,
      taskSessionReused: taskSessionForRun != null,
      storedFingerprintPresent: Boolean(
        sessionConfigFreshness.storedFingerprint,
      ),
      nextFingerprint: sessionConfigFreshness.nextFingerprint,
    },
    workspace: {
      fingerprintVersion: latestWorkspaceConfigMetadata.version,
      categories: latestWorkspaceConfigMetadata.categories,
      action: workspaceConfigFreshness.action,
      changedCategories: workspaceConfigFreshness.changedCategories,
      reasons: workspaceConfigFreshness.reasons,
      reuseRequested: requestedShouldReuseExisting,
      workspaceReused: Boolean(reusedExecutionWorkspace),
      configSnapshotRefreshed:
        resolvedWorkspaceReusePolicy.shouldRefreshWorkspaceConfigSnapshot,
      storedFingerprintPresent:
        workspaceConfigFreshness.storedFingerprintPresent,
      storedFingerprint: workspaceConfigFreshness.storedFingerprint,
      inferredFingerprint: workspaceConfigFreshness.inferredFingerprint,
      nextFingerprint: workspaceConfigFreshness.nextFingerprint,
      previousWorkspaceId:
        workspaceReuseRequest.requestedExecutionWorkspaceId,
      activeWorkspaceId: persistedExecutionWorkspace?.id ?? null,
    },
  };

  return { previousSessionDisplayId, runtimeSessionParamsForAdapter, runtimeForAdapter, configFreshnessResultMetadata, sessionCompaction };
}
