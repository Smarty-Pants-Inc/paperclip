import { preserveAgentInteractionPermissions } from "../../../lib/agent-interaction-permissions.js";
import type { LifecycleEffects } from "./effects.js";
import { randomUUID } from "node:crypto";
import { and, eq, notInArray, sql } from "drizzle-orm";
import { agents, agentApiKeys, companies, type Db } from "@paperclipai/db";
import { conflict, notFound } from "../../../errors.js";
import { agentRecordQueries, isPlainRecord, withSavedReservedRuns, type CreateAgentOptions, type CreateAgentData } from "../../../lib/agent-records.js";
import { withNoPaidCallsMark } from "../../../lib/no-paid-calls-mark.js";
import { isAgentSetupDraft, canConfigureAgentConnection } from "../domain/policy.js";

export function agentRecords(db: Db, effects: LifecycleEffects) {
  const { getById } = agentRecordQueries(db);

  return {
    getById,
    create: async (companyId: string, data: CreateAgentData, options?: CreateAgentOptions) => {
      if (Object.keys(data).some(key => key.startsWith("lifecycle"))) throw conflict("Lifecycle fields belong to the lifecycle module");
      return effects.transaction(db, companyId, async (txDb, publications) => {
        const tx = txDb;
        // The hire's membership and grant inserts fire the connector-runtime trigger, which locks every live agent
        // of the company in id order (paperclip_invalidate_connector_company). Take those locks first, in that
        // order: locking our own setup row before them deadlocked two concurrent hires in one company (40P01, 500).
        await tx.select({ id: agents.id }).from(agents)
          .where(and(eq(agents.companyId, companyId), notInArray(agents.status, ["pending_approval", "terminated"])))
          .orderBy(agents.id).for("no key update");
        const setupId = options?.setupAgentId ?? (options?.setupOnly ? data.id : undefined);
        const [setup] = setupId ? await tx.select().from(agents).where(eq(agents.id, setupId)).for("update") : [];
        if (setup && setup.companyId !== companyId) {
          throw conflict("Agent setup is no longer available");
        }
        if (options?.setupOnly && setup) {
          if (setup.createdByUserId !== (options.createdByUserId ?? null)) throw notFound("Agent setup not found");
          const existing = await agentRecordQueries(txDb).getById(setup.id);
          if (!existing) throw notFound("Agent setup not found");
          return existing;
        }
        if (setup && (!isAgentSetupDraft(setup) || setup.lifecycleState === "pausing" || !setup.lifecycleHolds.includes("setup"))) {
          throw conflict("Agent setup is no longer available");
        }
        if (options?.setupAgentId && !setup) throw notFound("Agent setup not found");
        const prepared = await effects.prepareHire(txDb, companyId, data, options);
        const status = options?.setupOnly ? "paused" : data.status;
        const pauseReason = options?.setupOnly ? "setup" : data.pauseReason;
        const [company] = await tx.select({ status: companies.status }).from(companies).where(eq(companies.id, companyId));
        const companyHolds = company?.status === "paused" ? ["company_paused"] : company?.status === "archived" ? ["company_archived"] : [];
        const holds = [...(status === "paused" ? [pauseReason ?? "manual"] : []), ...companyHolds];
        const prepareSetup = options?.setupOnly && !companyHolds.length && await effects.setupRequiresPreparation(txDb, companyId, prepared.defaultEnvironmentId, prepared);
        const keepsPreparation = setup !== undefined && status !== "pending_approval" && status !== "terminated" && !holds.length
          && (setup.lifecycleState === "preparing" || setup.lifecycleState === "verifying")
          && !await effects.environmentChangeRequiresSetup(txDb, setup.defaultEnvironmentId,
            prepared.defaultEnvironmentId === undefined ? setup.defaultEnvironmentId : prepared.defaultEnvironmentId, setup.lifecycleRequiredPluginIds);
        const joinsPreparation = keepsPreparation && setup.lifecycleState === "preparing" && setup.lifecycleOperation !== null;
        const lifecycleState = status === "pending_approval" ? "pending_approval" : status === "terminated" ? "terminated"
          : prepareSetup ? "preparing" : status === "paused" ? "paused" : companyHolds.length ? "pausing"
            : keepsPreparation && setup.lifecycleState === "verifying" ? "verifying" : "preparing";
        if (lifecycleState === "preparing" || lifecycleState === "verifying" || lifecycleState === "pausing") await effects.notifyWork(tx);
        const createdStatus=status === "pending_approval" ? "pending_approval" : status === "terminated" ? "terminated" : "paused";
        const responsibleUserId = options?.responsibleUserId ?? options?.createdByUserId;
        const values: typeof agents.$inferInsert = {
          ...prepared,
          ...(prepared.adapterConfig ? { adapterConfig: withNoPaidCallsMark(prepared.adapterType ?? setup?.adapterType ?? "process",
            prepared.adapterConfig, setup?.adapterType === "process" ? setup.adapterConfig : null) } : {}),
          // Fork: finishing a setup draft that does not mention permissions keeps the draft's: an omission is
          // never read as "standard" (it would lift a trust restriction the draft was saved with).
          ...(setup ? { permissions: data.permissions === undefined ? setup.permissions
            : preserveAgentInteractionPermissions(setup.permissions, prepared.permissions) } : {}),
          // Fork: nor does it take away the reserved places that an admin of the server gave the draft. Only such an admin
          // brings another number.
          ...(setup && !(options?.maySetReservedRuns && isPlainRecord(data.runtimeConfig?.heartbeat) && data.runtimeConfig.heartbeat.reservedRuns !== undefined)
            ? { runtimeConfig: withSavedReservedRuns(prepared.runtimeConfig ?? {}, setup.runtimeConfig) } : {}),
          createdByUserId: setup?.createdByUserId ?? options?.createdByUserId ?? null,
          lifecycleState,
          lifecycleVersion: !setup ? 1 : joinsPreparation ? setup.lifecycleVersion : setup.lifecycleVersion + 1,
          lifecycleHolds: holds,
          lifecycleError: null,
          pauseReason: holds[0] ?? null,
          pausedAt: holds.length ? new Date() : null,
          lifecycleOperation: joinsPreparation
            ? { ...setup.lifecycleOperation!, retryAt: undefined, responsibleUserId }
            : { id: randomUUID(), hostComplete: false, completedPluginIds: [], attempts: 0, resumeState: "preparing" as const, responsibleUserId },
          status: createdStatus,
          companyId,
        };
        if(setup&&!canConfigureAgentConnection(setup)&&canConfigureAgentConnection({lifecycleState,status:createdStatus}))await effects.beforeConnectionEligibilityRestore?.(txDb,companyId,setup.id);
        const created = await (options?.setupAgentId
          ? tx.update(agents).set({ ...values, updatedAt: new Date() }).where(eq(agents.id, options.setupAgentId))
          : tx.insert(agents).values(values))
          .returning()
          .then((rows) => rows[0]);
        if (setup) await effects.afterHirePermissionsChange?.(txDb, {
          companyId, agentId: created.id, before: setup.permissions, after: created.permissions, source: "hire_completion",
        });
        await effects.initializeHire(txDb, created, options);
        if (!options?.setupOnly && status !== "pending_approval" && status !== "terminated"
          && created.budgetMonthlyCents > 0 && options?.initialBudgetPolicyUserId) {
          await effects.setAgentBudget(txDb, publications, companyId, created.id, created.budgetMonthlyCents, options.initialBudgetPolicyUserId);
        }
        if (!options?.setupOnly && created.status !== "pending_approval" && created.status !== "terminated") {
          await effects.recordCreation(txDb, companyId, created.id);
        }
        const normalizedCreated = await agentRecordQueries(txDb).getById(created.id);
        if (!normalizedCreated) {
          throw notFound("Agent not found");
        }
        return normalizedCreated;
      });
    },

    clearError: async (id: string) => {
      const existing = await getById(id);
      if (!existing) return null;
      if (existing.status === "terminated") throw conflict("Cannot clear error on terminated agent");
      if (existing.status === "pending_approval") {
        throw conflict("Pending approval agents cannot have errors cleared");
      }
      if (existing.status !== "error") {
        throw conflict("Only agents in error status can have their error cleared");
      }

      const updated = await effects.transaction(db, existing.companyId, async tx => {
        const [current] = await tx.select({ status: agents.status, lifecycleState: agents.lifecycleState })
          .from(agents).where(and(eq(agents.id, id), eq(agents.companyId, existing.companyId))).for("no key update");
        if (current?.status !== "error" || current.lifecycleState !== "ready") {
          throw conflict("Only agents in error status can have their error cleared");
        }
        await effects.beforeStatusChange(tx, existing.companyId, id, "error", "idle");
        const [saved] = await tx.update(agents).set({
          status: "idle", pauseReason: null, pausedAt: null, errorReason: null, updatedAt: new Date(),
        }).where(and(eq(agents.id, id), eq(agents.status, "error"), eq(agents.lifecycleState, "ready"))).returning();
        if (!saved) throw conflict("Only agents in error status can have their error cleared");
        return saved;
      });

      return getById(updated.id);
    },

    rejectPendingHire: async (id: string, expectedCompanyId?: string) => {
      const pendingCondition = expectedCompanyId
        ? and(eq(agents.id, id), eq(agents.companyId, expectedCompanyId), eq(agents.lifecycleState, "pending_approval"))
        : and(eq(agents.id, id), eq(agents.lifecycleState, "pending_approval"));
      const [pending] = await db.select({ companyId: agents.companyId, status: agents.status }).from(agents)
        .where(pendingCondition).for("update");
      if (!pending) return [];
      await effects.beforeStatusChange(db, pending.companyId, id, pending.status, "terminated");
      const rows = await db.update(agents).set({ status: "terminated", lifecycleState: "rejected",
        lifecycleVersion: sql`${agents.lifecycleVersion} + 1`, lifecycleOperation: null,
        updatedAt: new Date() }).where(pendingCondition).returning();
      for (const row of rows) {
        await effects.clearPrimary(db, row.companyId, id);
        await db.update(agentApiKeys).set({ revokedAt: new Date() }).where(eq(agentApiKeys.agentId, id));
        await effects.recordStatus(db, row.companyId, id, "pending_approval", "terminated");
      }
      return rows;
    },

    activatePendingApproval: async (
      id: string,
      approvedPayload?: Record<string, unknown> | null,
      requestedByUserId?: string | null,
      expectedCompanyId?: string,
    ) => {
      const activatedAgent = await db.transaction(async (tx) => {
        const txDb = tx as unknown as Db;
        const existing = await agentRecordQueries(txDb).getById(id);
        if (!existing || existing.status !== "pending_approval") return null;
        if (expectedCompanyId && existing.companyId !== expectedCompanyId) return null;
        const patch = await effects.prepareHireApproval(txDb, existing, approvedPayload);
        if (patch.adapterConfig) {
          // Fork: an approved proposal can be a revised copy. It keeps the waiting agent's mark for the same script, and says none itself.
          const [stored] = await tx.select({ adapterType: agents.adapterType, adapterConfig: agents.adapterConfig }).from(agents).where(eq(agents.id, id)).for("no key update");
          const saved = stored?.adapterType === "process" ? stored.adapterConfig : null;
          patch.adapterConfig = withNoPaidCallsMark(patch.adapterType ?? stored?.adapterType ?? "process",
            patch.adapterConfig.callsNoModel === true ? { ...patch.adapterConfig, callsNoModel: saved?.callsNoModel } : patch.adapterConfig, saved);
        }
        const [company] = await tx.select({ status: companies.status }).from(companies).where(eq(companies.id, existing.companyId));
        const holds = existing.lifecycleHolds.filter(hold => hold !== "company_paused" && hold !== "company_archived");
        if (company?.status === "paused") holds.push("company_paused");
        if (company?.status === "archived") holds.push("company_archived");
        if(!holds.length)await effects.beforeConnectionEligibilityRestore?.(txDb,existing.companyId,existing.id);
        await effects.notifyWork(txDb);
        const updated = await tx
          .update(agents)
          .set({ ...patch, status: "paused", lifecycleState: holds.length ? "pausing" : "preparing", lifecycleHolds: holds, pauseReason: holds[0] ?? null, lifecycleVersion: existing.lifecycleVersion + 1, lifecycleError: null, lifecycleOperation: sql`jsonb_build_object('id', ${randomUUID()}::text, 'hostComplete', false, 'completedPluginIds', '[]'::jsonb, 'attempts', 0, 'responsibleUserId', coalesce(nullif(${agents.lifecycleOperation}->'responsibleUserId', 'null'::jsonb), to_jsonb(${requestedByUserId ?? null}::text)))`, updatedAt: new Date() })
          .where(
            expectedCompanyId
              ? and(eq(agents.id, id), eq(agents.companyId, expectedCompanyId), eq(agents.status, "pending_approval"))
              : and(eq(agents.id, id), eq(agents.status, "pending_approval")),
          )
          .returning()
          .then((rows) => rows[0] ?? null);
        if (!updated) return null;
        await effects.afterHirePermissionsChange?.(txDb, {
          companyId: existing.companyId, agentId: updated.id, before: existing.permissions, after: updated.permissions, source: "hire_approval",
        });
        await effects.completeHireApproval(txDb, updated, existing);
        await effects.recordCreation(txDb, existing.companyId, updated.id);
        const agent = await agentRecordQueries(txDb).getById(updated.id);
        if (!agent) {
          throw notFound("Agent not found");
        }
        return agent;
      });

      if (activatedAgent) {
        return { agent: activatedAgent, activated: true };
      }

      const existing = await getById(id);
      return existing ? { agent: existing, activated: false } : null;
    },

  };
}
