// Read-only inputs to the same Pi settings comparison used at launch. This is a warning,
// not a resume authorization. Do not resolve secrets, select an account or prepare a run here.
import { and, eq, inArray, sql } from "drizzle-orm";
import { agentIdentityKeys, agents, companySecrets, companySecretVersions, connectionGrants, heartbeatRuns, issues, projects, toolConnections, type Db } from "@paperclipai/db";
import { envBindingSchema, isUuidLike } from "@paperclipai/shared";
import { normalizePiIssueModelSelection } from "../../adapters/pi-model-selection.js";
import { parseObject } from "../../adapters/utils.js";
import { createEffectiveRunConfigSubcategoryFingerprints, EFFECTIVE_RUN_CONFIG_FINGERPRINT_VERSION, type EffectiveRunConfigSecretManifestEntry } from "../effective-run-config-fingerprints.js";
import { environmentService } from "../environments.js";
import { mergeExecutionEnv, readRoutineExecutionEnvironment } from "../execution-environment-bindings.js";
import { isExecutionForcedToKubernetes } from "../execution-allowlist.js";
import { lowTrustIssueEnvironmentIdForResolution, parseIssueAssigneeAdapterOverrides } from "../execution-workspace-policy.js";
import { instanceSettingsService } from "../instance-settings.js";
import { managedAiTaskSessionCompatible, readsAreCounted, runsAsPortableTask } from "../managed-ai-session-personal-use.js";
import { managedSandboxRequired } from "../managed-sandbox-host-floor.js";
import { NATIVE_PROVIDER_STATE_UNSAVED_KEY, savedPiRunIsRefused } from "../native-runtime/native-session-resume.js";
import { PI_TASK_LEVEL_KEYS } from "../native-runtime/provider-profile.js";
import { resolveCoreTrustPreset } from "../trust-preset-resolver.js";
import { RUN_CONTENT_DELETED_MARKER } from "../tool-access/connections/run-session-reset.js";
import { assignedToAnotherPerson, conversationIdentityOf, conversationKeepRuleIsOn, decideConversationKeep, isAccountKey, PROGRAM_RESET_REASON, resetReasonForPerson, type StrictSettingsCategory } from "./conversation-keep-rule.fork.js";
import { resolveFreshHeartbeatEnvironmentId } from "./environment-selection.js";
import { isSavedEnvironment, savedSandboxChange } from "./sandbox-settings.fork.js";
import { canSwitchPiSessionModel, isQualifiedPiSessionModel, paperclipRunnerSessionAdapterConfig, sessionPiTurnSettings } from "./session-fingerprint-inputs.js";
import { readConfigFingerprintFromSessionParams, readConfiguredModelFromAdapterConfig, readConfiguredModelFromSessionParams, SESSION_CONVERSATION_IDENTITY_KEY } from "./workspaces.js";
import { CREDENTIAL_CHANGED_RESET_REASON, nameCredentialIdentityReset } from "./session-continuity.js";

async function accountInputs(db: Db, companyId: string, bindings: Record<string, unknown>) {
  const env: Record<string, string> = {};
  const refs: { envKey: string; secretId: string; version?: number | "latest" }[] = [];
  for (const [envKey, value] of Object.entries(bindings)) {
    if (!isAccountKey(envKey)) continue;
    const parsed = envBindingSchema.safeParse(value);
    if (!parsed.success) return null;
    const binding = parsed.data;
    if (typeof binding === "string") env[envKey] = binding;
    else if (binding.type === "plain") env[envKey] = binding.value;
    else if (binding.type === "secret_ref") refs.push({ envKey, ...binding });
    else return null; // Individual credentials can only be resolved for a real launch.
  }
  const manifest: { secretId: string; envKey: string; configPath: string; version: number; provider: string; providerVersionRef: string | null }[] = [];
  if (refs.length) {
    const s = companySecrets, v = companySecretVersions;
    const versions = await db.select({ secretId: s.id, provider: s.provider, latest: s.latestVersion,
      version: v.version, providerVersionRef: v.providerVersionRef }).from(s).innerJoin(v, eq(s.id, v.secretId))
      .where(and(eq(s.companyId, companyId), inArray(s.id, refs.map(ref => ref.secretId)),
        sql`(${v.version} = ${s.latestVersion} or ${inArray(v.version, refs.flatMap(ref => typeof ref.version === "number" ? [ref.version] : []))})`));
    for (const ref of refs) {
      const version = versions.find(row => row.secretId === ref.secretId &&
        row.version === (typeof ref.version === "number" ? ref.version : row.latest));
      if (!version) return null;
      manifest.push({ ...version, envKey: ref.envKey, configPath: `env.${ref.envKey}` });
    }
  }
  return { env, manifest };
}

type Task = { companyId: string; issueId: string; agentId: string; runId: string; person?: string | null };
type Saved = { lastRunId: string | null; params: Record<string, unknown> };

/** Null means no warning. An empty string warns without guessing a cause. Silence is a promise: what this can't compare, it warns of. */
export async function retrySettingsWarning(db: Db, task: Task, saved: Saved) {
  const stored = saved.params.paperclipAiCredentialIdentity, sums = readConfigFingerprintFromSessionParams(saved.params);
  if (!saved.lastRunId || !conversationKeepRuleIsOn() || sums?.version !== EFFECTIVE_RUN_CONFIG_FINGERPRINT_VERSION) return "";
  const { companyId, issueId, agentId } = task, { lastRunId } = saved;
  const [row] = await db.select({
    permissions: agents.permissions, agentEnv: sql<unknown>`${agents.adapterConfig}->'env'`,
    config: sql<Record<string, unknown>>`(select coalesce(jsonb_object_agg(picked.key, picked.value), '{}'::jsonb)
      from jsonb_each(${agents.adapterConfig}) picked where picked.key in ('provider', 'model', ${sql.join(PI_TASK_LEVEL_KEYS.map(key => sql`${key}`), sql`, `)}))`,
    routing: sql<unknown>`${agents.adapterConfig}->'managedAiRouting'`, adapterType: agents.adapterType, signingKey: agentIdentityKeys.keyId,
    binding: sql<unknown>`${agents.runtimeConfig}->'aiConnection'`, defaultEnvironmentId: agents.defaultEnvironmentId,
    assignee: issues.assigneeAgentId, overrides: issues.assigneeAdapterOverrides, settings: issues.executionWorkspaceSettings, policy: issues.executionPolicy,
    originKind: issues.originKind, originId: issues.originId, originRunId: issues.originRunId,
    projectEnv: projects.env, projectPolicy: projects.executionWorkspacePolicy,
    person: heartbeatRuns.responsibleUserId, program: heartbeatRuns.driverKind,
    nextMode: issues.workMode, savedRun: {
      errorCode: heartbeatRuns.errorCode, workMode: sql<string | null>`${heartbeatRuns.runnerProfileJson} #>> '{nativeExecutionInput,task,workMode}'`,
      tools: sql<unknown>`${heartbeatRuns.runnerProfileJson} -> 'nativeToolContractFingerprint'`,
      unsaved: sql<unknown>`${heartbeatRuns.runnerProfileJson} -> ${NATIVE_PROVIDER_STATE_UNSAVED_KEY}::text`,
    },
    deleted: sql<string | null>`${heartbeatRuns.resultJson}->>${RUN_CONTENT_DELETED_MARKER}`,
    manifest: sql<EffectiveRunConfigSecretManifestEntry[] | null>`${heartbeatRuns.contextSnapshot} #> '{paperclipSecrets,manifest}'`,
    local: sql<string | null>`${heartbeatRuns.contextSnapshot} #>> '{paperclipHeldConfiguration,selection,localEnvironmentId}'`,
  }).from(issues).innerJoin(agents, and(eq(agents.companyId, companyId), eq(agents.id, agentId)))
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.id, lastRunId)))
    .leftJoin(agentIdentityKeys, and(eq(agentIdentityKeys.companyId, companyId), eq(agentIdentityKeys.agentId, agentId)))
    .leftJoin(projects, and(eq(projects.companyId, companyId), eq(projects.id, issues.projectId)))
    .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
  const settings = await instanceSettingsService(db).getReadOnly();
  if (!row || !settings) return "";
  const trust = resolveCoreTrustPreset({ companyId, agent: { companyId, permissions: row.permissions },
    issue: { companyId, executionPolicy: row.policy }, project: { companyId, executionWorkspacePolicy: row.projectPolicy } });
  if (trust.kind === "denied") return "";
  const person = task.person ?? row.person, program = row.config.provider;
  const overrides = row.assignee === agentId
    ? parseIssueAssigneeAdapterOverrides(normalizePiIssueModelSelection({ adapterType: row.adapterType, adapterConfig: row.config }, row.overrides)) : null;
  const config = { ...row.config, ...overrides?.adapterConfig }, ownEnv = parseObject(overrides?.adapterConfig?.env);
  // Only Pi keeps a conversation through a change of settings. For another program nothing here can promise it.
  if (config.provider !== "pi_rpc") return row.program === "pi_rpc" ? PROGRAM_RESET_REASON : "";
  if (savedPiRunIsRefused(row.savedRun, row.nextMode)) return "";
  const storedModel = readConfiguredModelFromSessionParams(saved.params);
  const configuredModel = readConfiguredModelFromAdapterConfig(config);
  const sameModelRule = storedModel === configuredModel || (isQualifiedPiSessionModel(storedModel) && canSwitchPiSessionModel(config, overrides));

  // The same environment that selectHeartbeatEnvironment chooses for the run.
  const environmentsSvc = environmentService(db), managedSandboxOnly = managedSandboxRequired(settings.experimental);
  const environmentId = resolveFreshHeartbeatEnvironmentId({
    lowTrustIssueEnvironmentId: lowTrustIssueEnvironmentIdForResolution(trust.kind, row.settings),
    agentDefaultEnvironmentId: row.defaultEnvironmentId, instanceDefaultEnvironmentId: settings.defaultEnvironmentId ?? null,
    localDefaultEnvironmentId: row.local ?? "", managedSandboxOnly,
    managedSandboxEnvironmentId: managedSandboxOnly ? (await environmentsSvc.findManagedSandboxEnvironment(companyId))?.id ?? null : null,
    executionMode: settings.general.executionMode ?? "any",
    kubernetesEnvironmentId: isExecutionForcedToKubernetes(settings.general) ? (await environmentsSvc.findKubernetesEnvironment(companyId))?.id ?? null : null,
  });
  const environment = environmentId && isUuidLike(environmentId) ? await environmentsSvc.getById(environmentId) : null;
  if (!environment) return "";

  const routine = await readRoutineExecutionEnvironment(db, companyId, row);
  const managed = row.binding != null;
  const account = await accountInputs(db, companyId, managed ? {} : mergeExecutionEnv({
    environment: environment.envVars ?? {}, agent: parseObject(overrides?.adapterConfig?.env ?? row.agentEnv), project: row.projectEnv ?? {}, routine: routine.env ?? {},
  }));
  if (!account) return "";
  let credentialReason: string | null = null, routing = row.routing;
  if (managed && typeof stored === "string") {
    const binding = parseObject(row.binding);
    if (typeof binding.grantId !== "string" || !isUuidLike(binding.grantId)) return "";
    const [grant] = await db.select({ refs: connectionGrants.credentialSecretRefs, kind: connectionGrants.kind,
      routing: sql<unknown>`${toolConnections.config} #> '{ai,routing}'` }).from(connectionGrants)
      .innerJoin(toolConnections, and(eq(toolConnections.companyId, companyId), eq(toolConnections.id, connectionGrants.connectionId)))
      .where(and(eq(connectionGrants.companyId, companyId), eq(connectionGrants.id, binding.grantId)));
    routing = grant?.routing;
    const credential = grant?.refs.find(ref => ref.configPath === "ai.credential");
    if (!grant || !credential) return "";
    const [secret] = await db.select({ epoch: companySecrets.aiSessionEpoch }).from(companySecrets)
      .where(and(eq(companySecrets.companyId, companyId), eq(companySecrets.id, credential.secretId)));
    if (!secret) return CREDENTIAL_CHANGED_RESET_REASON;
    // An older token-based identity cannot be compared without resolving a secret.
    const runtime = { identity: "", sessionIdentity: `${binding.grantId}:${person ?? "shared"}:${credential.secretId}:${secret.epoch}`,
      ...(grant.kind === "organization" ? { sharedIdentity: true as const } : {}) };
    if (stored !== runtime.sessionIdentity && stored.split(":").length < 4) return "";
    // Who else the conversation ran for, a colleague who wrote into a running turn included, is asked as at the start.
    const { compatible } = await managedAiTaskSessionCompatible(db, { companyId, agentId, responsibleUserId: person ?? null,
      sessionParams: saved.params, lastRunId, managedAiRuntime: runtime, readsCounted: readsAreCounted(row.adapterType),
      portableTask: runsAsPortableTask(row.adapterType, environment.driver),
      nativeSessionId: typeof saved.params.sessionId === "string" ? saved.params.sessionId : null });
    if (!compatible) credentialReason = nameCredentialIdentityReset(stored, runtime);
  }

  // The settings whose change ends a conversation, each in the form in which the last run saved it.
  const secretManifest = Array.isArray(row.manifest) ? row.manifest : [];
  const selection = { selectedEnvironmentId: environmentId,
    selectedEnvironment: { id: environment.id, driver: environment.driver, config: environment.config },
    executionPolicy: { executionMode: settings.general.executionMode, managedSandboxOnly } };
  const strict = { adapter: { adapterType: row.adapterType, ...(row.signingKey ? { agentIdentityKeyId: row.signingKey } : {}) },
    issueOverrides: sessionPiTurnSettings(paperclipRunnerSessionAdapterConfig(config), overrides, program !== "pi_rpc").issueOverrides,
    environment: selection } satisfies Record<StrictSettingsCategory, unknown>;
  const now = createEffectiveRunConfigSubcategoryFingerprints<StrictSettingsCategory>({ category: "session", value: strict,
    subcategories: ["adapter", "issueOverrides", "environment"], secretManifest });
  const before = sums.categoryFingerprints;
  if (!before.adapter || !before.issueOverrides || !before.environment) return "";
  // A turned switch "only managed sandboxes" alone ends nothing (session-preparation.ts).
  const sameEnvironment = [managedSandboxOnly, !managedSandboxOnly].some(only =>
    isSavedEnvironment({ ...selection, executionPolicy: { ...selection.executionPolicy, managedSandboxOnly: only } }, before.environment!, secretManifest));
  const sandboxChange = sameEnvironment ? null
    : await savedSandboxChange(db, { companyId, issueId, lastRunId, selection, saved: before.environment, secretManifest });

  const current = conversationIdentityOf({ runId: task.runId, person: person ?? null, managed, routing, ...account,
    context: { executionPolicy: { trustPreset: trust.preset } }, reasoningLevel: null });
  const decision = await decideConversationKeep(db, {
    // The other settings aren't compared here. Each of them may differ, so the answer must hold for that.
    companyId, agentId, lastRunId, settingsDiffer: true, sandboxChange: sandboxChange !== null, sameModelRule, storedModel, configuredModel,
    credentialCompatible: !credentialReason, savedIdentity: saved.params[SESSION_CONVERSATION_IDENTITY_KEY], storedManagedIdentity: stored != null,
    current, managed, ...account, agentEnv: row.agentEnv,
  });
  const changedCategories: string[] = (["adapter", "issueOverrides"] as const).filter(category => now[category] !== before[category]);
  if (row.program !== "pi_rpc") changedCategories.push("adapter");
  if (!sameEnvironment && !(decision.keptCategories as readonly string[]).includes("environment")) changedCategories.push("environment");
  const assignedToAnother = !decision.samePerson && await assignedToAnotherPerson(db, {
    companyId, agentId, lastRunId, person: person ?? null, wakeReason: "task_retry", repeats: task.runId,
  });
  const reset = Boolean(assignedToAnother || credentialReason || row.deleted || changedCategories.length || decision.providerReset || decision.trustReset ||
    !decision.samePerson || !sameModelRule || !decision.sameProvider || decision.sameAccount === false);
  // A new version of a secret in the task's own variables shows only in the run that reads it.
  const ownSecrets = Object.values(ownEnv).some(value => typeof value !== "string" && parseObject(value).type !== "plain");
  if (!reset) return decision.lowTrust || decision.sameAccount === null || managed !== (stored != null) || ownSecrets ? "" : null;
  return resetReasonForPerson({ wake: { forceFresh: false, reason: "task_retry", byServer: false, workspaceSelectionChanged: false },
    contentDeleted: Boolean(row.deleted), reset, decision, changedCategories, modelChanged: !sameModelRule,
    assignedToAnother, credentialCompatible: !credentialReason }) ?? credentialReason;
}
