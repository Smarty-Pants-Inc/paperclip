import { isNativeSessionId } from "../native-runtime/index.js";
import { and, desc, eq } from "drizzle-orm";
import { agentConfigRevisions, heartbeatRuns, type Db, type agents, type agentTaskSessions, type issues, type projects } from "@paperclipai/db";
import type { AiConnectionBinding, AiRuntimeConnectionBinding } from "@paperclipai/shared";
import { getServerAdapter } from "../../adapters/index.js";
import type { prepareManagedAiRuntime } from "../ai-connection-runtime.js";
import { aiConnectionSessionCompatibilityInputs, managedAiSessionIdentityCompatible } from "../ai-connection-session.js";
import { createNativeSessionHandoffLoader } from "../native-runtime/native-session-handoff.js";
import { isConnectedTaskRetry, isPersonExplicitStartFresh, NativeSessionResumeBlockedError, refusalTargetForTask } from "../native-runtime/native-session-resume-refusal.js";
import { NativeControllerRecoveryWaitingError } from "../native-runtime/native-controller-recovery.js";
import {
  readConversationGeneration,
  resolveResumeAfterLoss,
  type ResumeAfterLossDecision,
} from "../native-runtime/native-midturn-loss.js";
import { queuedCommentIdsFromRunContext } from "../../lib/queued-comment-context.js";
import { agentInstructionsService } from "../agent-instructions.js";
import {
  describeSessionResetReason, shouldResetTaskSessionForWake, isCanonicalSessionIdForAdapter,
  normalizeResumeParamsForAdapter, normalizeSessionParams, requiresCanonicalSessionIds,
  truncateDisplayId, type createHeartbeatRunState, type getAdapterSessionCodec,
} from "./run-state.js";
import {
  buildEffectiveRunSessionConfigMetadata, readConfigFingerprintFromSessionParams,
  readConfiguredModelFromAdapterConfig, readConfiguredModelFromSessionParams, resolveTaskSessionConfigFreshness,
  stripPaperclipSessionMetadataFromSessionParams, type EffectiveRunSessionConfigMetadata,
} from "./workspaces.js";
import { canSwitchPiSessionModel, isQualifiedPiSessionModel } from "./session-fingerprint-inputs.js";
import type { HeartbeatWorkspacePreparationInput, prepareHeartbeatWorkspace } from "./workspace-preparation.js";
import type { prepareHeartbeatTaskContext } from "./task-context.js";
import { runContentDeleted } from "../tool-access/connections/run-session-reset.js";
import { WORKSPACE_SELECTION_RESET_REASON, DELETED_RUN_CONTENT_RESET_REASON } from "./session-continuity.js";

/** Session categories whose change alone keeps a saved Pi conversation. */
const PI_SESSION_CARRIED_CATEGORIES = ["instructions"] as const;

type RunState = ReturnType<typeof createHeartbeatRunState>;
type WorkspaceInput = HeartbeatWorkspacePreparationInput;
type PreparedWorkspace = Awaited<ReturnType<typeof prepareHeartbeatWorkspace>>;
type TaskContext = Awaited<ReturnType<typeof prepareHeartbeatTaskContext>>;
type SessionMetadataInput = Parameters<typeof buildEffectiveRunSessionConfigMetadata>[0];
type ManagedAiRuntime = Awaited<ReturnType<typeof prepareManagedAiRuntime>>;
type TaskSession = typeof agentTaskSessions.$inferSelect | null;
type SessionCodec = ReturnType<typeof getAdapterSessionCodec>;

export interface HeartbeatSessionPreparationInput {
  run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "createdAt"> & Partial<Pick<typeof heartbeatRuns.$inferSelect, "nativeSessionId">>;
  agent: typeof agents.$inferSelect;
  task: {
    context: Record<string, unknown>;
    issueRef: Pick<typeof issues.$inferSelect, "id"> | null;
    issueContext: Pick<typeof issues.$inferSelect, "updatedAt"> | null;
    taskProjectContext: Pick<typeof projects.$inferSelect, "env"> | null;
    workspaceProjectContext: Pick<typeof projects.$inferSelect, "updatedAt"> | null;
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
  };
  config: {
    runtimeConfig: Record<string, unknown>;
    agentIdentity: { keyId: string } | undefined;
    issueAssigneeOverrides: unknown;
    originalAiIssueOverrides: unknown;
    managedAiRuntime: ManagedAiRuntime | undefined;
    aiBinding: AiConnectionBinding | undefined;
    requestedAiBinding: AiRuntimeConnectionBinding | undefined;
    secretManifest: SessionMetadataInput["secretManifest"];
    runtimeSkillEntries: SessionMetadataInput["runtimeSkills"];
    routineEnvContext: { env: unknown };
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

/** Versions of this run's selected skills that differ from the saved session's last run. */
async function previousRunSkillVersionChanges(db: Db, companyId: string, lastRunId: string | null, runtimeSkillEntries: unknown) {
  if (!lastRunId || !Array.isArray(runtimeSkillEntries)) return null;
  const [previousRun] = await db.select({ contextSnapshot: heartbeatRuns.contextSnapshot }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.id, lastRunId), eq(heartbeatRuns.companyId, companyId)));
  const previous = parseObjectValue(previousRun?.contextSnapshot?.skillVersions);
  const changes: Array<{ key: string; from: string; to: string }> = [];
  for (const entry of runtimeSkillEntries) {
    const skill = parseObjectValue(entry);
    const key = readNonEmptyString(skill.key), to = readNonEmptyString(skill.versionId);
    const from = key && Object.prototype.hasOwnProperty.call(previous, key) ? readNonEmptyString(previous[key]) : null;
    if (key && to && from && from !== to) changes.push({ key, from, to });
  }
  return changes.length > 0 ? changes : null;
}

/** Selects a resumable session before workspace preparation; acquires no runtime resources. */
export async function prepareHeartbeatSession(db: Db, input: HeartbeatSessionPreparationInput) {
  const { run, agent, getLatestAgentConfigRevision } = input;
  const { context, issueRef, issueContext, taskProjectContext, workspaceProjectContext, wakeCommentId, acceptedPlanContinuationWake, acceptedPlanWakeRoutingDecision } = input.task;
  const { taskSession, taskSessionDecodedParams, explicitResumeSessionParams, explicitResumeSessionDisplayId, sessionCodec } = input.session;
  const { runtimeConfig, agentIdentity, issueAssigneeOverrides, originalAiIssueOverrides, managedAiRuntime, aiBinding, requestedAiBinding, secretManifest, runtimeSkillEntries, routineEnvContext } = input.config;
  const { requestedExecutionWorkspaceMode, effectiveExecutionWorkspaceMode, projectExecutionWorkspacePolicy, issueExecutionWorkspaceSettings, executionPolicy, requestedReusableExecutionWorkspaceConfig, reusableExistingExecutionWorkspace } = input.workspace;
  const { environmentResolution, selectedEnvironmentId, selectedEnvironmentForConfig } = input.environment;
  const latestAgentConfigRevision = await getLatestAgentConfigRevision(
    agent.companyId,
    agent.id,
  );
  const piSession = agent.adapterType === "paperclip_runner" && runtimeConfig.provider === "pi_rpc";
  const piModelSelection = piSession && agent.adapterConfig.provider === "pi_rpc";
  const sessionConfigMetadataInput = {
      retainPiModel: !piModelSelection,
      agentIdentityKeyId: agentIdentity?.keyId,
      adapterType: agent.adapterType,
      effectiveAdapterConfig: runtimeConfig,
      managedInstructions: await agentInstructionsService(db).getManagedEntryFingerprint({ ...agent, adapterConfig: runtimeConfig }),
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
  const sessionConfigMetadata = await buildEffectiveRunSessionConfigMetadata(sessionConfigMetadataInput);
  const storedConfig = readConfigFingerprintFromSessionParams(taskSession?.sessionParamsJson);
  const storedModel = readConfiguredModelFromSessionParams(taskSession?.sessionParamsJson);
  const storedFingerprintDiffers = Boolean(taskSession) && storedConfig?.fingerprint !== sessionConfigMetadata.fingerprint;
  const compatibleInputs: SessionMetadataInput[] = [];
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
    });
    compatibleInputs.push(...candidates.flatMap(candidate => [
      { ...sessionConfigMetadataInput, ...candidate },
      ...(importedManagedInstructions ? [{ ...sessionConfigMetadataInput, ...candidate, retainManagedInstructionPaths: true }] : []),
    ]));
  }
  // smarty-dev#25608: every Pi launch, a resumed session included, gets a fresh lease of
  // the selected skill versions (--skill), and Pi lists skills at startup. A new version
  // of the same selected skills therefore reaches the saved session; replaying the saved
  // versions keeps it. A warm process holding the old lease is never reattached: its
  // native config digest differs, so the native layer retires it and resumes cold.
  const skillVersionChanges = piSession && taskSession && storedFingerprintDiffers && storedConfig?.version === sessionConfigMetadata.version
    ? await previousRunSkillVersionChanges(db, agent.companyId, taskSession.lastRunId, runtimeSkillEntries)
    : null;
  if (skillVersionChanges) {
    const previousSkillVersions = Object.fromEntries(skillVersionChanges.map(change => [change.key, change.from]));
    compatibleInputs.push(...[sessionConfigMetadataInput, ...compatibleInputs].map(candidate => ({ ...candidate, previousSkillVersions })));
  }
  // A Pi session saved while its Runner lifecycle keys were still hashed in the environment
  // category: the same inputs with those keys put back (PI_REATTACH_ENVIRONMENT_CONFIG_KEYS).
  if (piSession && storedFingerprintDiffers) {
    compatibleInputs.push(...[sessionConfigMetadataInput, ...compatibleInputs]
      .map(candidate => ({ ...candidate, retainPiEnvironmentLifecycle: true })));
  }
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
  const compatibleConfigMetadata: EffectiveRunSessionConfigMetadata[] = await Promise.all(
    compatibleCandidateInputs.map(candidate => buildEffectiveRunSessionConfigMetadata(candidate)),
  );
  const keptBySkillVersionReplay = Boolean(skillVersionChanges && storedConfig && compatibleCandidateInputs.some((candidate, index) =>
    candidate.previousSkillVersions && compatibleConfigMetadata[index]!.version === storedConfig.version
      && compatibleConfigMetadata[index]!.fingerprint === storedConfig.fingerprint));
  const configuredModel =
    readConfiguredModelFromAdapterConfig(runtimeConfig);
  if (context.refreshTools === true && agent.adapterType !== "paperclip_runner") {
    const capability = getServerAdapter(agent.adapterType).supportsToolRefreshOnResume;
    const canRefresh = typeof capability === "function" ? capability(runtimeConfig) : capability === true;
    if (!canRefresh) context.forceFreshSession = true;
  }
  // Ours: a conversation whose saved history was refused on resume (a restore the store could not serve, a stale or missing
  // checkpoint) is never replaced because of a WAKE: a forced-fresh request, a recovery or retry successor, a reset wake reason.
  // Its newest settled run says so (native-session-resume-refusal.ts), on the control plane, whichever box saw the refusal.
  // A real change of the session's config fingerprint, credential or workspace is not a wake and still resets. A person's own
  // explicit start-fresh, /new and a reset session are not held.
  // Mid-turn sandbox loss recovery §3 + N1(a)/N5: resolve the server-owned mid-turn loss fact once.
  // When a loss fact exists, #1745's refusal fence takes the resolver's recorded outcome as authority:
  // exact/rewind sets resumeRequirement = {S, P_R, B}; recorded history/first lifts the fence for this claim only.
  const resumeAfterLoss: ResumeAfterLossDecision =
    agent.adapterType === "paperclip_runner" && issueRef
      ? await resolveResumeAfterLoss(db, {
          companyId: agent.companyId,
          issueId: issueRef.id,
          agentId: agent.id,
          conversationSessionGeneration: readConversationGeneration(context),
          currentRunId: run.id,
        })
      : { kind: "ordinary" };
  // G1 + K2: pending MUST NOT fall through to ordinary or fail as an ordinary run error;
  // reuse NativeControllerRecoveryWaitingError with a bounded deadline so the run waits cleanly.
  if (resumeAfterLoss.kind === "pending") {
    throw new NativeControllerRecoveryWaitingError(new Date(Date.now() + 15_000));
  }
  const lossRequiresExactResume =
    (resumeAfterLoss.kind === "exact" || resumeAfterLoss.kind === "rewind")
    && (resumeAfterLoss.outcome.kind === "exact" || resumeAfterLoss.outcome.kind === "rewind");
  const lossLiftsRefusalFence =
    (resumeAfterLoss.kind === "history" || resumeAfterLoss.kind === "first")
    && resumeAfterLoss.resumeRequirement.kind === "lift_fence_for_claim";
  const savedSessionId = taskSession ? readNonEmptyString(taskSessionDecodedParams?.sessionId) : null;
  const target = await refusalTargetForTask(db, agent, issueRef?.id, savedSessionId);
  const refusal = target?.refusal ?? null;
  // A person's own explicit start-fresh lifts the hold only if it was aimed at THIS session and THIS refusal (recorded when the request
  // was created) and this run is the one that request created; anything newer or different is held.
  const personFresh = target !== null
    && await isPersonExplicitStartFresh(db, agent.companyId, run.id, context, { sessionId: target.sessionId, refusedRunId: target.refusal.runId });
  // A start-fresh that was aimed at a refusal which no longer stands (the pointer moved, or the conversation repaired) is stale, not
  // permission to reset whatever is saved now: its forced-fresh flag is ignored.
  const intent = context.explicitStartFresh as { refusedRunId?: unknown } | null | undefined;
  const staleStartFresh = !personFresh && typeof intent?.refusedRunId === "string";
  const refusedResume = refusal !== null && !personFresh && !lossLiftsRefusalFence
    && !await isConnectedTaskRetry(db, agent.companyId, issueRef?.id, context);
  const holdWake = refusedResume || staleStartFresh || lossRequiresExactResume;
  const wakeSessionResetReason = holdWake ? null : describeSessionResetReason(context, resumeAfterLoss);
  const piModelMaySwitch = piModelSelection && taskSession?.lastRunId != null && taskSession.lastRunId !== run.id
    && storedConfig?.version === sessionConfigMetadata.version && isQualifiedPiSessionModel(storedModel)
    && canSwitchPiSessionModel(runtimeConfig, issueAssigneeOverrides);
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
    compatibleChangedCategories: piSession ? PI_SESSION_CARRIED_CATEGORIES : undefined,
  });
  const workspaceSelectionChanged = context.workspaceSelectionChanged === true;
  const resetForWake = !holdWake && shouldResetTaskSessionForWake(context, resumeAfterLoss);
  let resetTaskSession = lossLiftsRefusalFence
    || (!lossRequiresExactResume && (workspaceSelectionChanged || resetForWake || sessionConfigFreshness.reset));
  const sessionResetReasons = [...sessionConfigFreshness.reasons];
  if (workspaceSelectionChanged) sessionResetReasons.push(WORKSPACE_SELECTION_RESET_REASON);
  // The fingerprint check omits wake reasons when there is no saved task session.
  if (resetForWake && wakeSessionResetReason && !sessionResetReasons.includes(wakeSessionResetReason)) {
    sessionResetReasons.push(wakeSessionResetReason);
  }
  // Upstream (run content deletion): a run whose content was deleted never hands its session on, for any provider.
  if (!resetTaskSession && await runContentDeleted(db, agent.companyId, taskSession?.lastRunId)) {
    resetTaskSession = true;
    sessionResetReasons.push(DELETED_RUN_CONTENT_RESET_REASON);
  }
  const sessionResetReason = sessionResetReasons.join("; ") || null;
  const taskSessionForRun = resetTaskSession ? null : taskSession;
  // Only a candidate here: runtime selection records it once the native checkpoint
  // proves the saved session itself resumed, so a new thread is never reported as kept.
  const skillVersionsReplayed = !resetTaskSession && keptBySkillVersionReplay ? skillVersionChanges ?? [] : [];
  // Only a candidate, as for skills: the native layer must still prove a cold resume.
  const instructionsReplayed = !resetTaskSession && sessionConfigFreshness.keptChangedCategories.includes("instructions");
  const taskSessionCredentialCompatible = !managedAiRuntime || managedAiSessionIdentityCompatible(
    taskSession?.sessionParamsJson?.paperclipAiCredentialIdentity,
    managedAiRuntime.sessionIdentity,
    managedAiRuntime.identity,
  );
  // A refused conversation that cannot be resumed as it is (a real workspace, configuration, credential or content change) stops by
  // name; it never becomes a new conversation. The checks themselves are kept, not relaxed.
  if (refusal && refusedResume && (resetTaskSession || !taskSessionCredentialCompatible)) {
    throw new NativeSessionResumeBlockedError(refusal, sessionResetReasons.join("; ") || "credential identity changed");
  }
  // A real stored identity change must let stock choose a new native session.
  const credentialIdentityResetRunId = taskSession?.sessionParamsJson?.paperclipAiCredentialIdentity != null &&
    !taskSessionCredentialCompatible ? run.id : null;
  const taskSessionId = readNonEmptyString(taskSessionDecodedParams?.sessionId);
  const lossBoundSessionId =
    lossRequiresExactResume
      && (resumeAfterLoss.outcome.kind === "exact" || resumeAfterLoss.outcome.kind === "rewind")
      && isNativeSessionId(resumeAfterLoss.outcome.sessionId)
      ? resumeAfterLoss.outcome.sessionId
      : null;
  const taskResumeSessionId = lossLiftsRefusalFence
    ? null
    : lossBoundSessionId
      ?? (taskSessionCredentialCompatible && taskSessionForRun?.lastRunId &&
        taskSessionForRun.lastRunId !== run.id && isNativeSessionId(taskSessionId) ? taskSessionId : null);
  // N1(a)+N5+#1745 aab18411: exact/rewind drives #1745's resumeRequirement directly (explicit null for unknown boundProviderSessionId).
  const resumeRequirement =
    lossRequiresExactResume && resumeAfterLoss.resumeRequirement.kind === "require_exact_session"
      ? {
          normalizedSessionId: resumeAfterLoss.resumeRequirement.normalizedSessionId,
          providerSessionId: resumeAfterLoss.resumeRequirement.boundProviderSessionId,
          refusedRunId: resumeAfterLoss.resumeRequirement.refusedRunId,
        }
      : target && refusedResume
        ? {
            normalizedSessionId: target.sessionId,
            providerSessionId: target.refusal.providerSessionId ?? null,
            refusedRunId: target.refusal.runId,
          }
        : undefined;
  // The id handed to selection must be the refused conversation's, by the same precedence selection uses (a persisted run id first, else the
  // saved pointer's): a pointer row that exists but cannot name it (no session id, a legacy one, no last run), or a persisted run id of another
  // session, would otherwise open a different conversation unseen. A same-run persisted id equal to the target proves it with no pointer at all.
  // When a loss fact selects an exact/rewind target R, R's bound session id is the authoritative requirement (N1a).
  if (target && refusedResume && !lossRequiresExactResume && (run.nativeSessionId ?? taskResumeSessionId) !== target.sessionId) {
    throw new NativeSessionResumeBlockedError(target.refusal, "the session this run would continue is not the refused one");
  }
  const getFreshSessionHandoff = issueRef ? createNativeSessionHandoffLoader({
    db, companyId: agent.companyId, issueId: issueRef.id, agentId: agent.id, before: run.createdAt,
    throughCommentId: readNonEmptyString(context.conversationReplayThroughCommentId) ?? (context.interactionKind ? null : wakeCommentId),
    excludeCommentIds: [...new Set([...queuedCommentIdsFromRunContext(context),
      ...[wakeCommentId, readNonEmptyString(context.wakeCommentId), readNonEmptyString(context.commentId)]
        .filter((id): id is string => id !== null)])],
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
  return { sessionConfigMetadata, configuredModel, sessionConfigFreshness, resetTaskSession, sessionResetReason, sessionResetReasons, taskSessionForRun,
    skillVersionsReplayed, instructionsReplayed, taskSessionCredentialCompatible, credentialIdentityResetRunId, taskResumeSessionId, getFreshSessionHandoff, previousSessionParams, resumeAfterLoss, resumeRequirement };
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
      resetReasons: prepared.sessionResetReasons,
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
