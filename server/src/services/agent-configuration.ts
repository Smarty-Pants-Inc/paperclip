import { isDeepStrictEqual } from "node:util";
import { heldNativeAgentConfigurationInputs, isQualifiedPiSessionModel } from "./heartbeat/session-fingerprint-inputs.js";
import { requestHeldNativeConfigurationEnd } from "./native-runtime/held-native-turn.js";
import { currentPluginInteractionOrigin } from "./plugin-interaction-context.js";
import { assertAgentInteraction } from "./agent-interaction-policy.js";
import { preserveAgentInteractionPermissions } from "../lib/agent-interaction-permissions.js";
import { notifyMuseContactVerification } from "../modules/external-agents/index.js";
import { assertEphemeralAgentInstructions } from "./agent-instructions.js";
import { notifyStrandedAgentStatus } from "./live-run-recovery-notifications.js";
import { notifyDeferredExecutionEligibility } from "./deferred-execution-notifications.js";
import { notifyAgentConfigurationDispatch } from "./run-dispatch-notifications.js";
import { isHeartbeatWakeOnDemandEnabled } from "./heartbeat-policy.js";
import { notifyIssueRecovery, notifyStallGateRelease } from "./issue-recovery-notifications.js";
import { listInvalidOrgChainDescendantIds } from "./agent-invokability.js";
import { notifyAttentionRetentionWork } from "./retention-work-notifications.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { notifyExternalConversationSettlement } from "./external-conversation-settlement-notifications.js";
import { and, eq, sql } from "drizzle-orm";
import { agents, assets, agentConfigRevisions, agentTaskSessions, agentSessionGoalActions, agentRuntimeState, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { primaryAgentLinkActOriginFor, primaryAgentLinkActSessionMode } from "./primary-agent-link-act-origin.js";
import { projectionFits, shownModel } from "./primary-agent-link-act-projection.js";
import { normalizeAgentUrlKey, extractAgentMentionIds, PRIMARY_AGENT_LINK_ACT_REFUSAL_CODES, appearanceForRole, resolveAgentAppearance } from "@paperclipai/shared";
import { normalizePaperclipRunnerAdapterConfig } from "@paperclipai/adapter-utils/server-utils";
import { conflict, forbidden, notFound, unprocessable } from "../errors.js";
import { agentRecordQueries, type UpdateAgentOptions, type AgentConfigurationPatch, type AgentConfigurationRecord, isPlainRecord, buildConfigSnapshot,
  hasConfigPatchFields, changedPendingApprovalConfigFields, diffConfigSnapshot, jsonEqual } from "../lib/agent-records.js";
import { CEO_HIRING_DENIAL_KEY, ceoHiringDenial, normalizeAgentPermissions } from "../lib/agent-permissions.js";
import type { ActivityPublication } from "../types/activity-publication.js";
import { logActivity } from "./activity-log.js";
import { retireInboxReadWhenRestrictionLifted } from "./inbox-read-grant-scope.js";
import { secretService, assertClaudeOAuthBindingInvariant } from "./secrets.js";
import { agentCredentialService } from "./agent-credentials.js";
import { clearPrimaryAgent } from "./primary-agent.js";
import { budgetServiceInTransaction } from "./budgets.js";
import { releaseProviderLimitWaits } from "./heartbeat/provider-limit-wait.js";
import { lockAgentWork } from "./hiring-manager.js";

export async function lockAgentConfigurationInteractions(tx: Db, id: string, data: AgentConfigurationPatch, options?: UpdateAgentOptions) {
  // A new manager only: a write that keeps reportsTo (a rollback, for example) adds no report.
  if (data.reportsTo) {
    const [current] = await tx.select({ companyId: agents.companyId, reportsTo: agents.reportsTo }).from(agents).where(eq(agents.id, id));
    if (current && current.reportsTo !== data.reportsTo) await lockAgentWork(tx, current.companyId, data.reportsTo);
  }
  const pluginOrigin = currentPluginInteractionOrigin();
  if (pluginOrigin) options = { ...options, recordRevision: { ...options?.recordRevision,
    createdByAgentId: pluginOrigin.agentId, createdByUserId: null, source: options?.recordRevision?.source ?? "plugin_agent" } };
  const interactionActorId = pluginOrigin?.agentId ?? options?.recordRevision?.createdByAgentId;
  if (interactionActorId) {
    const [target] = await tx.select({ companyId: agents.companyId }).from(agents).where(eq(agents.id, id));
    if (!target) return options;
    await assertAgentInteraction(tx, { companyId: target.companyId, actorAgentId: interactionActorId,
      operation: "configure", targetAgentId: id, lockAgentIds: configurationText(data).flatMap(extractAgentMentionIds), lock: "update" });
  }
  return options;
}

/** The configuration writer already holds the agent lock and has checked the revision.
 * Lock the two FK parents before looking for goal actions. A concurrent insert must
 * finish first (visible to the next statement) or wait for this transaction. */
async function guardLinkModelChange(tx: Db, { id, companyId }: AgentConfigurationRecord) {
  await tx.select({ id: agents.id }).from(agents)
    .where(and(eq(agents.companyId, companyId), eq(agents.id, id))).for("update");
  const sessions = and(eq(agentTaskSessions.companyId, companyId), eq(agentTaskSessions.agentId, id));
  const locked = await tx.select({
    hasGoal: sql<boolean>`${agentTaskSessions.goalJson} is not null or ${agentTaskSessions.goalStatus} is not null`,
  }).from(agentTaskSessions).where(sessions).for("update");
  const [action] = await tx.select({ id: agentSessionGoalActions.id }).from(agentTaskSessions)
    .innerJoin(agentSessionGoalActions, eq(agentSessionGoalActions.sessionId, agentTaskSessions.id))
    .where(and(sessions, eq(agentSessionGoalActions.companyId, companyId))).limit(1);
  if (action || locked.some((session) => session.hasGoal)) {
    throw conflict("This model change would discard a session goal or its history.", {
      code: PRIMARY_AGENT_LINK_ACT_REFUSAL_CODES.goalHistoryPresent,
    });
  }
  const [running] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, id), eq(heartbeatRuns.status, "running"),
  )).limit(1);
  if (running) {
    throw conflict("The agent has a running turn. Try again after it finishes.", {
      code: PRIMARY_AGENT_LINK_ACT_REFUSAL_CODES.targetRunning,
    });
  }
}

export async function prepareAgentConfiguration(db: Db, existing: AgentConfigurationRecord, data: AgentConfigurationPatch, options?: UpdateAgentOptions): Promise<AgentConfigurationPatch> {
  const actorId = options?.recordRevision?.createdByAgentId;
  if (actorId && primaryAgentLinkActOriginFor({ actorType: "agent", actorId })) {
    await guardLinkModelChange(db, existing);
  }
  await assertAgentInteraction(db, { companyId: existing.companyId, actorAgentId: options?.recordRevision?.createdByAgentId,
    operation: "mention", texts: changedConfigurationText(data, existing) });
  if (data.permissions !== undefined) data = { ...data, permissions: preserveAgentInteractionPermissions(existing.permissions, data.permissions) };
  if (options?.recordRevision?.createdByAgentId && data.budgetMonthlyCents !== undefined && data.budgetMonthlyCents !== existing.budgetMonthlyCents) {
    throw forbidden("Only users can change agent budgets");
  }
  await notifyAttentionRetentionWork(db, { companyId: existing.companyId });
  const id = existing.id;
  const { ensureManager, assertNoCycle, assertCompanyShortnameAvailable, assertBuiltInAgentMetadataMutationAllowed } = agentRecordQueries(db);
  if (existing.status === "pending_approval" && !options?.allowPendingApprovalConfigUpdate) {
    const changedFields = changedPendingApprovalConfigFields(agentRecordQueries(db).normalizeAgentRow(existing), data);
    if (changedFields.length > 0) {
      throw conflict("Pending approval agent configuration cannot be changed before approval", {
        code: "pending_approval_agent_config_frozen",
        agentId: id,
        fields: changedFields,
      });
    }
  }

  if (data.reportsTo !== undefined) {
    if (data.reportsTo) {
      await ensureManager(existing.companyId, data.reportsTo);
    }
    await assertNoCycle(id, data.reportsTo);
    // A new manager can make this agent's reports invokable again (or not)
    // without writing any of their tasks, so recovery re-checks every task:
    // a chat message held for a broken reporting chain is then delivered.
    if (data.reportsTo !== existing.reportsTo) {
      await notifyIssueRecovery(db, { companyId: existing.companyId, everyTask: true });
      // Signal the repaired agent and its reports as a stall gate release, so
      // a saved refusal backoff does not keep their waiters asleep.
      const companyAgents = await db.select({ id: agents.id, companyId: agents.companyId, name: agents.name,
        status: agents.status, reportsTo: agents.reportsTo }).from(agents).where(eq(agents.companyId, existing.companyId));
      const affected = [existing.id, ...listInvalidOrgChainDescendantIds(existing.id, companyAgents)];
      for (const agentId of new Set(affected)) {
        await notifyStallGateRelease(db, existing.companyId, { agentId });
      }
    }
  }

  if (data.name !== undefined) {
    const previousShortname = normalizeAgentUrlKey(existing.name);
    const nextShortname = normalizeAgentUrlKey(data.name);
    if (previousShortname !== nextShortname) {
      await assertCompanyShortnameAvailable(existing.companyId, data.name, { excludeAgentId: id });
    }
  }

  if (Object.prototype.hasOwnProperty.call(data, "metadata")) {
    assertBuiltInAgentMetadataMutationAllowed(existing.metadata, data.metadata, options);
  }

  if (data.appearance?.customAvatarAssetId) {
    const [asset] = await db.select().from(assets).where(and(
      eq(assets.id, data.appearance.customAvatarAssetId), eq(assets.companyId, existing.companyId),
      eq(assets.createdByAgentId, id),
    ));
    if (!asset || asset.contentType !== "image/png" || !asset.objectKey.startsWith(`${existing.companyId}/agent-avatars/${id}/`)) {
      throw unprocessable("Use the avatar upload endpoint to set this agent's image");
    }
  }
  const normalizedPatch = { ...data } as AgentConfigurationPatch;
  if (options?.recordRevision?.createdByAgentId) delete normalizedPatch.budgetMonthlyCents;
  // A missing set reads as cap-v1, but a role change must not save that fallback.
  const appearance = data.appearance ?? existing.appearance;
  if (existing.status !== "pending_approval" && (data.role !== undefined || data.appearance)
    && (appearance == null || appearance.characterVersion === "cap-v1")) {
    const chosen = resolveAgentAppearance(appearance, id);
    const worn = appearanceForRole(chosen, data.role ?? existing.role);
    if (worn !== chosen) normalizedPatch.appearance = worn;
  }
  if (data.permissions !== undefined) {
    // Only the permissions control records a CEO hiring restriction. Keep an
    // existing one unless this write turns hiring on, and never take one from input.
    const incoming = data.permissions && typeof data.permissions === "object" && !Array.isArray(data.permissions)
      ? Object.fromEntries(Object.entries(data.permissions).filter(([key]) => key !== CEO_HIRING_DENIAL_KEY)) : data.permissions;
    const denial = ceoHiringDenial(existing.permissions);
    normalizedPatch.permissions = normalizeAgentPermissions(
      denial && (incoming as Record<string, unknown> | null)?.canCreateAgents !== true
        ? { ...(incoming as Record<string, unknown>), [CEO_HIRING_DENIAL_KEY]: denial } : incoming,
    );
  }
  if (
    Object.prototype.hasOwnProperty.call(normalizedPatch, "adapterConfig") &&
    isPlainRecord(normalizedPatch.adapterConfig)
  ) {
    const normalizedAdapterConfig = await secretService(db).normalizeAdapterConfigForPersistence(
      existing.companyId,
      normalizedPatch.adapterConfig,
      { adapterType: (normalizedPatch.adapterType ?? existing.adapterType) as string },
    );
    normalizedPatch.adapterConfig = normalizePaperclipRunnerAdapterConfig(
      (normalizedPatch.adapterType ?? existing.adapterType) as string,
      normalizedAdapterConfig,
    );
  } else if (
    Object.prototype.hasOwnProperty.call(normalizedPatch, "adapterType")
    && isPlainRecord(existing.adapterConfig)
  ) {
    normalizedPatch.adapterConfig = normalizePaperclipRunnerAdapterConfig(
      normalizedPatch.adapterType as string,
      existing.adapterConfig,
    );
  }
  if(normalizedPatch.adapterType!==undefined&&normalizedPatch.adapterType!==existing.adapterType
    ||normalizedPatch.adapterConfig!==undefined&&!jsonEqual(normalizedPatch.adapterConfig,existing.adapterConfig))
    await notifyMuseContactVerification(db,{companyId:existing.companyId,agentId:existing.id});
  if (normalizedPatch.runtimeConfig !== undefined || normalizedPatch.adapterConfig !== undefined || normalizedPatch.adapterType !== undefined) {
    const fallback = normalizedPatch.runtimeConfig?.quotaFallbackAgentId;
    if (fallback != null) {
      const { quotaFallbackAgent } = await import("./quota-fallback.js");
      await quotaFallbackAgent(db, existing.companyId, fallback);
    }
    await notifyDeliveryWork(db, DELIVERY_QUEUES.connection, existing.companyId);
  }
  await notifyStrandedAgentStatus(db, { companyId: existing.companyId, agentId: existing.id });
  const wakesEnabled = normalizedPatch.runtimeConfig !== undefined && !isHeartbeatWakeOnDemandEnabled(existing) &&
    isHeartbeatWakeOnDemandEnabled({ runtimeConfig: normalizedPatch.runtimeConfig });
  await notifyAgentConfigurationDispatch(db, { companyId: existing.companyId, agentId: wakesEnabled ? existing.id : undefined });
  await notifyDeferredExecutionEligibility(db, { companyId: existing.companyId });
  if (normalizedPatch.runtimeConfig !== undefined || normalizedPatch.reportsTo !== undefined) {
    await notifyDeliveryWork(db, DELIVERY_QUEUES.agentTimers);
  }
  assertEphemeralAgentInstructions({ ...existing, ...normalizedPatch });
  return normalizedPatch;
}

export async function completeAgentConfiguration(txDb: Db, existing: AgentConfigurationRecord, updated: AgentConfigurationRecord, normalizedPatch: AgentConfigurationPatch, options: UpdateAgentOptions | undefined, publications: ActivityPublication[]) {
  const id = updated.id;
  // Fork: every configuration writer (package import with Replace, the managed reset, a rollback, the
  // generic update) passes here; one that lifts the agent's restriction retires its inbox:read grant.
  await retireInboxReadWhenRestrictionLifted(txDb, {
    companyId: updated.companyId, agentId: id, before: existing.permissions, after: updated.permissions, source: "agent_configuration",
  });
  if (existing.name !== updated.name) {
    const renamed = await txDb.update(issues).set({ title: `Chat with ${updated.name}`, updatedAt: updated.updatedAt }).where(and(
      eq(issues.companyId, updated.companyId), eq(issues.conversationAgentId, id),
      eq(issues.title, `Chat with ${existing.name}`),
    )).returning({ id: issues.id, title: issues.title, identifier: issues.identifier });
    for (const chat of renamed) {
      const actorAgentId = options?.recordRevision?.createdByAgentId;
      const actorUserId = options?.recordRevision?.createdByUserId;
      await logActivity(txDb, { companyId: updated.companyId,
        actorType: actorAgentId ? "agent" : actorUserId ? "user" : "system",
        actorId: actorAgentId ?? actorUserId ?? id, agentId: actorAgentId,
        action: "issue.updated", entityType: "issue", entityId: chat.id,
        details: { title: chat.title, identifier: chat.identifier, source: "agent_rename", _previous: { title: `Chat with ${existing.name}` } },
      }, publications);
    }
  }
  const shouldRecordRevision = Boolean(options?.recordRevision) && hasConfigPatchFields(normalizedPatch);
  const beforeConfig = shouldRecordRevision
    ? buildConfigSnapshot(agentRecordQueries(txDb).normalizeAgentRow(existing))
    : null;
  if (updated.status === "terminated") {
    await clearPrimaryAgent(txDb, updated.companyId, id);
  }

  const priorAdapterConfig = isPlainRecord(existing.adapterConfig) ? existing.adapterConfig : {};
  const afterConfig = isPlainRecord(updated.adapterConfig) ? updated.adapterConfig : {};
  // A Pi session applies another qualified model when it opens the saved conversation, so a
  // model-only change of the same pi_rpc provider keeps the agent's task sessions.
  const piModelOnlyChange = existing.adapterType === "paperclip_runner"
    && updated.adapterType === "paperclip_runner"
    && priorAdapterConfig.provider === "pi_rpc"
    && afterConfig.provider === "pi_rpc"
    && priorAdapterConfig.acpxAgent === afterConfig.acpxAgent
    && priorAdapterConfig.model !== afterConfig.model
    && isQualifiedPiSessionModel(priorAdapterConfig.model)
    && isQualifiedPiSessionModel(afterConfig.model);
  const changedExecution = updated.adapterType !== existing.adapterType
    || (updated.adapterType === "paperclip_runner" && !piModelOnlyChange && ["provider", "acpxAgent", "model"].some(
      (key) => priorAdapterConfig[key] !== afterConfig[key],
    ));
  const actorId = options?.recordRevision?.createdByAgentId;
  const act = actorId && primaryAgentLinkActOriginFor({ actorType: "agent", actorId });
  // Only after the route's permission and revision checks, with the actual configs under lock. Reserve the
  // full revision, timestamp and longest booleans. A refusal rolls the edit back before any session reset.
  if (act && !projectionFits(act.actId, "agent.model.update", 200, {
    agentId: id, model: shownModel(afterConfig), previousModel: shownModel(priorAdapterConfig),
    unchanged: { provider: false, harness: false, binding: false },
    configurationRevision: "0".repeat(64), revisionAt: new Date().toISOString(),
  })) {
    throw unprocessable("The model change cannot fit in an act answer.", {
      code: PRIMARY_AGENT_LINK_ACT_REFUSAL_CODES.projectionTooLarge,
    });
  }
  if (changedExecution) {
    if (act && primaryAgentLinkActSessionMode() === "refuse") {
      const [session] = await txDb.select({ id: agentTaskSessions.id }).from(agentTaskSessions)
        .where(and(eq(agentTaskSessions.companyId, existing.companyId), eq(agentTaskSessions.agentId, id))).limit(1);
      if (session) {
        throw conflict("This model change would discard a task session.", {
          code: PRIMARY_AGENT_LINK_ACT_REFUSAL_CODES.sessionPresent,
        });
      }
    }
    await notifyExternalConversationSettlement(txDb, { companyId: existing.companyId });
    await txDb.delete(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, existing.companyId), eq(agentTaskSessions.agentId, id)));
    await txDb.update(agentRuntimeState).set({ adapterType: updated.adapterType, sessionId: null, stateJson: {}, updatedAt: new Date() })
      .where(and(eq(agentRuntimeState.companyId, existing.companyId), eq(agentRuntimeState.agentId, id)));
  }

  if (Object.prototype.hasOwnProperty.call(normalizedPatch, "adapterConfig")) {
    await agentCredentialService(txDb).enforceClaudeOAuthBindingClaim(txDb, {
      companyId: existing.companyId, consume: false, environmentId: null,
      childAdapterConfig: updated.adapterConfig, claudeLogin: options?.claudeLogin,
      decision: assertClaudeOAuthBindingInvariant({ adapterType: updated.adapterType,
        nextConfig: updated.adapterConfig, priorConfig: existing.adapterConfig }),
    });
    await agentCredentialService(txDb).syncAgentSecretBindings(
      updated, txDb,
      existing.adapterConfig,
      options?.recordRevision,
      publications,
    );
  }

  const priorRuntime = isPlainRecord(existing.runtimeConfig) ? existing.runtimeConfig : {};
  const nextRuntime = isPlainRecord(updated.runtimeConfig) ? updated.runtimeConfig : {};
  if (!isDeepStrictEqual(priorRuntime.aiConnection, nextRuntime.aiConnection)) {
    // A usage limit belongs to the account it was reported on. Work held for
    // it rechecks now, against the account the agent uses from here on.
    const actorAgentId = options?.recordRevision?.createdByAgentId;
    const actorUserId = options?.recordRevision?.createdByUserId;
    await releaseProviderLimitWaits(txDb, {
      companyId: existing.companyId, agentId: id, reason: "ai_connection_changed", publications,
      actor: actorAgentId ? { actorType: "agent", actorId: actorAgentId } : actorUserId ? { actorType: "user", actorId: actorUserId } : undefined,
    });
  }

  if (normalizedPatch.budgetMonthlyCents !== undefined) {
    await budgetServiceInTransaction(txDb, publications).upsertPolicy(existing.companyId, {
      scopeType: "agent", scopeId: id, amount: normalizedPatch.budgetMonthlyCents,
      isActive: normalizedPatch.budgetMonthlyCents > 0, windowKind: "calendar_month_utc",
    }, options?.recordRevision?.createdByUserId ?? null);
  }
  const normalizedUpdated = await agentRecordQueries(txDb).getById(updated.id);
  if (!normalizedUpdated) {
    throw notFound("Agent not found");
  }

  if (shouldRecordRevision && beforeConfig) {
    const afterConfig = buildConfigSnapshot(normalizedUpdated);
    const changedKeys = diffConfigSnapshot(beforeConfig, afterConfig);
    if (changedKeys.length > 0) {
      await txDb.insert(agentConfigRevisions).values({
        companyId: normalizedUpdated.companyId,
        agentId: normalizedUpdated.id,
        createdByAgentId: options?.recordRevision?.createdByAgentId ?? null,
        createdByUserId: options?.recordRevision?.createdByUserId ?? null,
        source: options?.recordRevision?.source ?? "patch",
        rolledBackFromRevisionId: options?.recordRevision?.rolledBackFromRevisionId ?? null,
        changedKeys,
        beforeConfig: beforeConfig as unknown as Record<string, unknown>,
        afterConfig: afterConfig as unknown as Record<string, unknown>,
      });
    }
  }
  // The producer locks affected issues before runs; provider commands follow commit.
  // An act never edits a run, even when a new turn started during the change.
  if (!act && !options?.instructionEntryBindingOnly && !isDeepStrictEqual(heldNativeAgentConfigurationInputs(existing), heldNativeAgentConfigurationInputs(normalizedUpdated))) {
    await requestHeldNativeConfigurationEnd(txDb, { companyId: updated.companyId, agentId: id });
  }
}

function configurationText(value: unknown): string[] {
  if (typeof value === "string") return [value];
  if (Array.isArray(value)) return value.flatMap(configurationText);
  if (value && typeof value === "object") return Object.values(value).flatMap(configurationText);
  return [];
}

function changedConfigurationText(next: unknown, previous: unknown): string[] {
  if (isDeepStrictEqual(next, previous)) return [];
  if (typeof next === "string") return [next];
  if (next && typeof next === "object") {
    const prior = previous && typeof previous === "object" ? previous as Record<string, unknown> : {};
    return Object.entries(next).flatMap(([key, value]) => changedConfigurationText(value, prior[key]));
  }
  return [];
}
