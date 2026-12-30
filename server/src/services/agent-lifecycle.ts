import { notifyMuseContactVerification } from "../modules/external-agents/index.js";
import { notifyBudgetResumeAgentReady } from "./budget-resume-continuation.js";
import { readmitAgentContinuations } from "./recovery/continuation-delivery-attempt.js";
import { currentControllerProcessStamp } from "./controller-process-identity.js";
import { notifyStrandedAgentStatus } from "./live-run-recovery-notifications.js";
import { notifyDeferredExecutionEligibility } from "./deferred-execution-notifications.js";
import { notifyAgentStatusDispatch } from "./run-dispatch-notifications.js";
import { notifyAttentionRetentionWork } from "./retention-work-notifications.js";
import { notifyNativeReviewResponse } from "./native-review-response-notifications.js";
import { isAgentStatusInvokable } from "@paperclipai/shared";
import { notifyNativeResponsePresentation } from "./native-response-presentation-notifications.js";
import { notifyChatInboundWakeNotices } from "./chat-inbound-wake-notice-notifications.js";
import { logger } from "../middleware/logger.js";
import { afterTransactionCommit, agents, companies, type Db } from "@paperclipai/db";
import { and, eq } from "drizzle-orm";
import { logActivity, persistActivity, type ActivityPublication } from "./activity-log.js";
import { publishLiveEvent } from "./live-events.js";
import * as lifecycle from "../modules/agent-lifecycle/index.js";
import { withAccountingTransaction } from "./accounting-transaction.js";
import { retryDeadlockedTransactionOnce } from "./transient-lock-contention.js";
import { budgetServiceInTransaction, policyBlocks, type BudgetServiceHooks } from "./budgets.js";
import { recordAgentStatusEvent, recordResourceCreationEvent } from "./resource-lifecycle-events.js";
import { clearPrimaryAgent } from "./primary-agent.js";
import { deleteAgentDependencies } from "./agent-deletion.js";
import { retireInboxReadWhenRestrictionLifted } from "./inbox-read-grant-scope.js";
import { lockAgentConfigurationInteractions, prepareAgentConfiguration, completeAgentConfiguration } from "./agent-configuration.js";
import { prepareAgentHire, initializeAgentHire, prepareAgentHireApproval, completeAgentHireApproval } from "./agent-hiring.js";
import { resolveApprovedHireRunner } from "./hire-proposal.js";
import { initializeDurableAgentFiles } from "./agent-file-durability.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { fenceActiveCompanyAgentStopsInTransaction as fenceActiveCompanyStops } from "../modules/agent-lifecycle/index.js";
import { applyAgentPolicyHoldsInTransaction } from "../modules/agent-lifecycle/index.js";
import { trackIdleWork } from "./task-admission.js";
import { environmentService } from "./environments.js";
import { instanceSettingsService } from "./instance-settings.js";
import { environmentChangeRequiresAgentSetup, pluginEnvironmentRequiresAgent } from "./plugin-environment-driver.js";
import { isProviderApiSetupDraft } from "./native-runtime/provider-api-placement.js";

export { scheduleAgentLifecycle, processAgentLifecycle } from "../modules/agent-lifecycle/index.js";
export type { LifecycleDriver, LifecycleAgent } from "../modules/agent-lifecycle/index.js";

export function createAgentLifecycleEffects(_hooks: BudgetServiceHooks = {}): lifecycle.LifecycleEffects {
  return {
    async setupRequiresPreparation(db, companyId, environmentId, profile) {
      if (isProviderApiSetupDraft(profile)) return false;
      const id = environmentId ?? (await instanceSettingsService(db).get()).defaultEnvironmentId;
      const environment = id ? await environmentService(db).getById(id) : null;
      if (!environment || !await pluginEnvironmentRequiresAgent(db, environment)) return false;
      const [company] = await db.select({ requiresApproval: companies.requireBoardApprovalForNewAgents }).from(companies).where(eq(companies.id, companyId));
      if (!company || company.requiresApproval) return false;
      const bound = await environmentService(db).listBoundCompanyIds(environment.id);
      if (bound.length && !bound.includes(companyId)) throw new lifecycle.AgentLifecycleConflict("The environment belongs to another company");
      return true;
    },
    async environmentChangeRequiresSetup(db, beforeEnvironmentId, afterEnvironmentId, selectedPluginIds) {
      const instanceDefault = async () => (await instanceSettingsService(db).get()).defaultEnvironmentId;
      const resolve = async (id: string | null | undefined) => {
        const resolved = id ?? await instanceDefault();
        return resolved ? await environmentService(db).getById(resolved) : null;
      };
      return environmentChangeRequiresAgentSetup(db, await resolve(beforeEnvironmentId), await resolve(afterEnvironmentId), selectedPluginIds);
    },
    notifyWork: tx => notifyDeliveryWork(tx, DELIVERY_QUEUES.agentLifecycle),
    leaseHolder: () => currentControllerProcessStamp(),
    beforeConnectionEligibilityRestore: async (tx, companyId, agentId) => {
      await notifyMuseContactVerification(tx, { companyId, agentId });
    },
    async beforeStatusChange(tx, companyId, agentId, before, after) {
      await notifyAttentionRetentionWork(tx, { companyId });
      const becameInvokable = !isAgentStatusInvokable(before) && isAgentStatusInvokable(after);
      if (before !== after) {
        afterTransactionCommit(() => publishLiveEvent({ companyId, type: "agent.status", payload: { agentId, status: after } }));
        await notifyStrandedAgentStatus(tx, { companyId, agentId });
        await notifyAgentStatusDispatch(tx, { companyId, agentId, becameInvokable });
        await notifyDeferredExecutionEligibility(tx, { companyId });
        await notifyDeliveryWork(tx, DELIVERY_QUEUES.agentTimers);
      }
      if (becameInvokable) {
        await notifyNativeResponsePresentation(tx, { companyId, agentId });
        await notifyNativeReviewResponse(tx, { companyId, agentId });
        await notifyChatInboundWakeNotices(tx, { companyId });
        await notifyBudgetResumeAgentReady(tx, agentId);
        await readmitAgentContinuations(tx, { companyId, agentId });
        // Checks held while the agent was paused become due again.
        await notifyDeliveryWork(tx, DELIVERY_QUEUES.issueMonitors);
        await notifyDeliveryWork(
          tx,
          DELIVERY_QUEUES.managedChannelPools,
          JSON.stringify({ companyId, agentId }),
        );
      }
    },
    reportFailure(context, error) {
      const code = lifecycle.lifecycleFailureCode(error);
      const failureReason = lifecycle.lifecycleFailureReason(error);
      logger.warn({ ...context, failureCode: code ?? "unclassified", ...(failureReason ? { failureReason } : {}) }, "Agent lifecycle operation failed");
    },
    // Fork: agent.lifecycle_verification_failed activity row (failure code, model, connection).
    async recordLifecycleFailure(db, agent, context, error) {
      const failureCode = lifecycle.lifecycleFailureCode(error) ?? null;
      const adapterConfig = agent.adapterConfig && typeof agent.adapterConfig === "object" && !Array.isArray(agent.adapterConfig)
        ? agent.adapterConfig as Record<string, unknown> : null;
      const runtimeConfig = agent.runtimeConfig && typeof agent.runtimeConfig === "object" && !Array.isArray(agent.runtimeConfig)
        ? agent.runtimeConfig as Record<string, unknown> : null;
      const binding = runtimeConfig?.aiConnection && typeof runtimeConfig.aiConnection === "object" && !Array.isArray(runtimeConfig.aiConnection)
        ? runtimeConfig.aiConnection as Record<string, unknown> : null;
      const model = typeof adapterConfig?.model === "string" ? adapterConfig.model : null;
      const connectionId = typeof binding?.connectionId === "string" ? binding.connectionId : null;
      await logActivity(db, { companyId: agent.companyId, actorType: "system", actorId: "agent-lifecycle",
        action: "agent.lifecycle_verification_failed", entityType: "agent", entityId: agent.id, agentId: agent.id,
        details: { failureCode, model, connectionId, phase: context.phase ?? null, stage: context.stage } });
    },
    transaction: withAccountingTransaction,
    deleteDependencies: deleteAgentDependencies,
    policyBlocks,
    setAgentBudget: (db, publications, companyId, agentId, amount, userId, isActive) =>
      budgetServiceInTransaction(db, publications).upsertPolicy(companyId, {
        scopeType: "agent", scopeId: agentId, amount, isActive, windowKind: "calendar_month_utc",
      }, userId),
    recordCreation: (db, companyId, agentId) => recordResourceCreationEvent(db, companyId, "agent", agentId),
    recordStatus: recordAgentStatusEvent,
    clearPrimary: clearPrimaryAgent,
    lockConfigurationInteractions: lockAgentConfigurationInteractions,
    prepareConfiguration: prepareAgentConfiguration,
    completeConfiguration: completeAgentConfiguration,
    resolveApprovedHireRunner,
    prepareHire: prepareAgentHire,
    initializeHire: initializeAgentHire,
    initializeHeadless: initializeDurableAgentFiles,
    prepareHireApproval: prepareAgentHireApproval,
    completeHireApproval: completeAgentHireApproval,
    afterHirePermissionsChange: async (tx, change) => { await retireInboxReadWhenRestrictionLifted(tx, change); },
  };
}

export function createAgentLifecycle(db: Db, hooks: BudgetServiceHooks = {}) {
  const service = lifecycle.createAgentLifecycle(db, createAgentLifecycleEffects(hooks));
  return {
    ...service,
    // A status-carrying PATCH is one configuration + lifecycle transaction.
    // Retry the complete operation, with a fresh post-commit list per attempt.
    updateAndTransition: (...args: Parameters<typeof service.updateAndTransition>) =>
      retryDeadlockedTransactionOnce(() => service.updateAndTransition(...args)),
  };
}

export function initializeImportedAgentConfigurationInTransaction(tx: Db, publications: ActivityPublication[],
  id: string, data: Parameters<typeof lifecycle.initializeImportedAgentConfigurationInTransaction>[4]) {
  return lifecycle.initializeImportedAgentConfigurationInTransaction(tx, createAgentLifecycleEffects(), publications, id, data);
}

export function requestAgentHireInTransaction(tx: Db, publications: ActivityPublication[],
  ...args: Parameters<ReturnType<typeof createAgentLifecycle>["requestHire"]>) {
  return lifecycle.requestAgentHireInTransaction(tx, createAgentLifecycleEffects(), publications, ...args);
}

export function createHeadlessAgentInTransaction(
  tx: Db,
  input: Parameters<typeof lifecycle.createHeadlessAgentInTransaction>[2],
) {
  return lifecycle.createHeadlessAgentInTransaction(tx, createAgentLifecycleEffects(), input);
}

function trackedDriver(driver: lifecycle.LifecycleDriver): lifecycle.LifecycleDriver {
  return { ...driver, runHost: agent => trackIdleWork(driver.runHost(agent)),
    runPlugin: (agent, pluginId) => trackIdleWork(driver.runPlugin(agent, pluginId)) };
}

export function configureAgentLifecycle(db: Db, driver: lifecycle.LifecycleDriver, canRun = () => true) {
  return lifecycle.configureAgentLifecycle(db, createAgentLifecycleEffects(), trackedDriver(driver), canRun);
}

export function startAgentLifecycle(db: Db, driver: lifecycle.LifecycleDriver, canRun: () => boolean) {
  return lifecycle.startAgentLifecycle(db, createAgentLifecycleEffects(), trackedDriver(driver), canRun);
}

/** Budget evaluation owns the transaction and supplies the aggregate agent decision. */
/** Pass the transaction's post-commit `publications` so the entry reaches live
 * subscribers after commit; without them it publishes nothing until reload. */
export async function applyAgentBudgetHoldInTransaction(tx: Db, companyId: string, agentId: string, blocked: boolean,
  publications?: ActivityPublication[]) {
  const [before] = await tx.select({ holds: agents.lifecycleHolds }).from(agents)
    .where(and(eq(agents.id, agentId), eq(agents.companyId, companyId)));
  const updated = await applyAgentPolicyHoldsInTransaction(tx, createAgentLifecycleEffects(), companyId, agentId, { budget: blocked });
  // A budget pause is a governance stop: record it, and its release, with the
  // reason, in the transaction that applies it.
  const had = before?.holds?.includes("budget") ?? false;
  const has = updated?.lifecycleHolds?.includes("budget") ?? had;
  if (updated && had !== has) {
    const { publication } = await persistActivity(tx, { companyId, actorType: "system", actorId: "budget",
      // Releasing the budget hold resumes the agent only when no other hold
      // (a manual or company pause) still keeps it paused.
      agentId, action: has ? "agent.paused" : updated.lifecycleHolds.length === 0 ? "agent.resumed" : "agent.budget_hold_released",
      entityType: "agent", entityId: agentId,
      details: { reason: "budget", lifecycleState: updated.lifecycleState, holds: updated.lifecycleHolds } });
    if (publication) publications?.push(publication);
  }
  return updated;
}

export function fenceActiveCompanyAgentStopsInTransaction(tx: Db, companyId: string, status: "paused" | "archived") {
  return fenceActiveCompanyStops(tx, createAgentLifecycleEffects(), companyId, status);
}
