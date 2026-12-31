import type { ActivityPublication } from "../../types/activity-publication.js";
import { lockAgentChange } from "../../lib/agent-start-gate.js";
import { AgentLifecycleConflict } from "./domain/policy.js";
import { hireApprovalService as approvalRecords, type HireDecisionTarget } from "./adapters/approvals.js";
import { agents, companies } from "@paperclipai/db";
import { and, asc, desc, eq, gt, inArray, lte, sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import type { LifecycleEffects } from "./adapters/effects.js";
export type { LifecycleEffects } from "./adapters/effects.js";
import { updateAgentConfiguration } from "./adapters/configuration.js";
import type { AgentConfigurationPatch, UpdateAgentOptions } from "../../lib/agent-records.js";
import { purgeAgent } from "./adapters/deletion.js";
import { agentRecords } from "./adapters/records.js";
import { assertRootDatabase, createLifecycleStore, pendingLifecycleWork, pauseRetry, lifecycleSignalWait, requestAgentLifecycleRecheckInTransaction } from "./adapters/postgres.js";
import { hasCompanyHoldMismatch, projectCompanyHolds } from "./adapters/company-policy.js";
import { createLifecycleWorker } from "./application/worker.js";
import type { LifecycleDriver } from "./application/ports.js";

export { applyAgentPolicyHoldsInTransaction, releaseAgentLifecycleLeaseOfHolderInTransaction, requestAgentLifecycleRecheckInTransaction, wakeStoppingAgentLifecycleInTransaction } from "./adapters/postgres.js";
export { companyHoldMismatch, fenceActiveCompanyAgentStopsInTransaction } from "./adapters/company-policy.js";

export { AgentLifecycleConflict, canConfigureAgentConnection, isAgentAwaitingSetup, isAgentSetupDraft } from "./domain/policy.js";

export type { HireDecisionTarget } from "./adapters/approvals.js";
export type { LifecycleDriver, LifecycleAgent, LifecycleFailure } from "./application/ports.js";

const wakes = new WeakMap<Db, () => void>();

const workers = new WeakMap<Db, ReturnType<typeof createLifecycleWorker>>();
export function configureAgentLifecycle(db: Db, effects: LifecycleEffects, driver: LifecycleDriver, canRun = () => true, onSettled?: () => void) {
  assertRootDatabase(db);
  const worker = createLifecycleWorker(createLifecycleStore(db, effects), driver, effects.reportFailure, canRun, onSettled);
  workers.set(db, worker);
  return worker;
}
export function scheduleAgentLifecycle(db: Db, id: string) {
  const wake = wakes.get(db);
  if (wake) { wake(); return; }
  // Standalone/test owners may explicitly configure a worker without a coordinator.
  return workers.get(db)?.process(id).catch(() => {});
}

/** Destructive deletion must establish this agent's completed cleanup before
 * purging dependent records. Ordinary producers only schedule asynchronous work. */
export function processAgentLifecycle(db: Db, id: string): Promise<void> {
  return workers.get(db)?.process(id) ?? Promise.resolve();
}

export function initializeImportedAgentConfigurationInTransaction(tx: Db, effects: LifecycleEffects, publications: ActivityPublication[],
  id: string, data: Pick<AgentConfigurationPatch, "adapterConfig" | "reportsTo">) {
  if (!("nestedIndex" in tx)) throw new AgentLifecycleConflict("Imported configuration requires a database transaction");
  if (Object.keys(data).some(key => key !== "adapterConfig" && key !== "reportsTo")) throw new AgentLifecycleConflict("Only initial imported instructions and reporting links can be initialized");
  return updateAgentConfiguration(tx, effects, id, data, undefined, publications);
}

export async function requestAgentHireInTransaction(tx: Db, effects: LifecycleEffects, publications: ActivityPublication[],
  ...args: Parameters<ReturnType<typeof agentRecords>["create"]>) {
  if (!("nestedIndex" in tx)) throw new AgentLifecycleConflict("Imported hires require a database transaction");
  const records = agentRecords(tx, { ...effects, transaction: async (database, companyId, work) => {
    const [company] = await database.select({ id: companies.id }).from(companies).where(eq(companies.id, companyId)).for("no key update");
    if (!company) throw new AgentLifecycleConflict("Import company is unavailable");
    return work(database, publications);
  } });
  return records.create(...args);
}

export async function createHeadlessAgentInTransaction(
  tx: Db,
  effects: LifecycleEffects,
  input: {
    companyId: string;
    name: string;
    role: string;
    createdByUserId: string | null;
  },
) {
  if (!("nestedIndex" in tx)) {
    throw new AgentLifecycleConflict("Headless agent creation requires a database transaction");
  }
  const [inserted] = await tx
    .insert(agents)
    .values({
      companyId: input.companyId,
      name: input.name,
      role: input.role,
      adapterType: "headless",
      status: "active",
      lifecycleState: "ready",
      lifecycleVersion: 1,
      lifecycleHolds: [],
      runtimeConfig: {
        heartbeat: {
          enabled: false,
          wakeOnAssignment: false,
          wakeOnOnDemand: false,
          wakeOnAutomation: false,
        },
      },
      createdByUserId: input.createdByUserId,
    })
    .returning();
  await effects.initializeHeadless(tx, inserted!);
  await effects.recordCreation(tx, input.companyId, inserted!.id);
  return inserted!;
}

export function createAgentLifecycle(db: Db, effects: LifecycleEffects) {
  assertRootDatabase(db);
  const records = agentRecords(db, effects);
  const store = createLifecycleStore(db, effects);
  async function change(id: string, command: "pause" | "resume" | "terminate" | "retry", reason?: string, responsibleUserId?: string | null) {
    const result = await store.change(id, command, { reason, responsibleUserId });
    if (result) scheduleAgentLifecycle(db, id);
    return result ? records.getById(id) : null;
  }
  async function decideHire(target: HireDecisionTarget, decision: "approved" | "rejected", userId: string, note?: string | null) {
    const result = await approvalRecords(db, effects).decide(target, decision, userId, note);
    if (result?.hireApprovedAgentId) scheduleAgentLifecycle(db, result.hireApprovedAgentId);
    return result;
  }
  return {
    async get(id: string) {
      const agent = await store.get(id);
      return agent ? {
        id: agent.id, companyId: agent.companyId, lifecycleState: agent.lifecycleState,
        lifecycleVersion: agent.lifecycleVersion, lifecycleError: agent.lifecycleError,
      } : null;
    },
    async requestHire(...args: Parameters<typeof records.create>) {
      const agent = await records.create(...args);
      scheduleAgentLifecycle(db, agent.id);
      return agent;
    },
    approveHire: (target: HireDecisionTarget, userId = "board", note?: string | null) => decideHire(target, "approved", userId, note),
    rejectHire: (target: HireDecisionTarget, userId = "board", note?: string | null) => decideHire(target, "rejected", userId, note),
    async updateConfiguration(id: string, data: AgentConfigurationPatch, options?: UpdateAgentOptions) {
      const existing = await records.getById(id);
      if (!existing) return null;
      const agent = await effects.transaction(db, existing.companyId, async (tx, publications) => {
        await lockAgentChange(tx, id);
        return updateAgentConfiguration(tx, effects, id, data, options, publications);
      });
      scheduleAgentLifecycle(db, id);
      return agent;
    },
    /** Several agents of ONE company configured in ONE transaction, in a stable order (agent id): all are written or
     * none, and a refusal for any of them changes nothing. */
    async updateConfigurations(items: Array<{ id: string; data: AgentConfigurationPatch }>, options?: UpdateAgentOptions) {
      const ordered = [...items].sort((a, b) => a.id < b.id ? -1 : a.id > b.id ? 1 : 0);
      const first = ordered[0] ? await records.getById(ordered[0].id) : null;
      if (!first) return [];
      const updated = await effects.transaction(db, first.companyId, async (tx, publications) => {
        await lockAgentChange(tx, ordered.map(item => item.id));
        const done: Array<Awaited<ReturnType<typeof updateAgentConfiguration>>> = [];
        for (const item of ordered) done.push(await updateAgentConfiguration(tx, effects, item.id, item.data, options, publications));
        return done;
      });
      for (const item of ordered) scheduleAgentLifecycle(db, item.id);
      return updated;
    },
    /** `beforeLock` runs first in the transaction, before any agent row lock; it may throw to refuse. `reason` names the
     * hold a pause adds (default "manual"): a refused write leaves no hold behind. */
    async updateAndTransition(id: string, command: "pause" | "resume" | "terminate", data: AgentConfigurationPatch, options?: UpdateAgentOptions,
      beforeLock?: (tx: Db) => Promise<void>, reason?: string) {
      const existing = await records.getById(id);
      if (!existing) return null;
      const agent = await effects.transaction(db, existing.companyId, async (tx, publications) => {
        // A manager's retirement can already take the target row in beforeLock.
        await lockAgentChange(tx, id);
        await beforeLock?.(tx);
        await updateAgentConfiguration(tx, effects, id, data, options, publications);
        await createLifecycleStore(tx, effects).change(id, command, { reason: reason ?? (command === "resume" ? "user" : "manual") });
        return agentRecords(tx, effects).getById(id);
      });
      scheduleAgentLifecycle(db, id);
      return agent;
    },
    pauseAgent: (id: string, reason = "manual") => change(id, "pause", reason),
    resumeAgent: (id: string, reason = "user") => change(id, "resume", reason),
    terminateAgent: (id: string) => change(id, "terminate"),
    retry: (id: string, responsibleUserId?: string | null) => change(id, "retry", undefined, responsibleUserId),
    clearError: records.clearError,
    purgeAgent: (id: string) => purgeAgent(db, effects, id),
  };
}

/** The server's delivery registration of the agent lifecycle queue. Its pass starts agents' work without waiting
 * for it, so one agent's slow step does not hold every other agent's lifecycle work. */
export function agentLifecycleDeliveryTask(lifecycle: Pick<ReturnType<typeof startAgentLifecycle>, "dispatch" | "hasPending" | "nextRunAt">) {
  return {
    retryMs: 1_000,
    run: () => lifecycle.dispatch(),
    hasPending: () => lifecycle.hasPending(),
    nextRunAt: () => lifecycle.nextRunAt(),
  };
}

export function startAgentLifecycle(db: Db, effects: LifecycleEffects, driver: LifecycleDriver, canRun: () => boolean) {
  // Work a dispatch started wakes the coordinator when it ends, to pick up what is due next.
  const worker = configureAgentLifecycle(db, effects, driver, canRun, () => wakes.get(db)?.());
  let running: Promise<void> | undefined;
  let dispatching: Promise<void> | undefined;
  let stopped = false;
  let nextDeadline: number | null = null;
  const recoveryStartedAt = new Date();
  let recoveryInitialized = false, recoveryDone = false;
  let recoveryThrough: string | undefined, recoveryAfter: string | undefined;
  let recoveryInitialization: Promise<void> | undefined;
  const recoveryCondition = and(lifecycleSignalWait, lte(agents.createdAt, recoveryStartedAt));
  async function initializeRecovery() {
    if (recoveryInitialized) return;
    return recoveryInitialization ??= (async () => {
      const [last] = await db.select({ id: agents.id }).from(agents).where(recoveryCondition)
        .orderBy(desc(agents.id)).limit(1);
      recoveryThrough = last?.id; recoveryDone = !last; recoveryInitialized = true;
    })().catch(error => { recoveryInitialization = undefined; throw error; });
  }
  async function recoverPage() {
    await initializeRecovery();
    if (recoveryDone || !recoveryThrough) return;
    const page = await db.select({ id: agents.id, companyId: agents.companyId, version: agents.lifecycleVersion })
      .from(agents).innerJoin(companies, eq(companies.id, agents.companyId))
      .where(and(recoveryCondition, eq(companies.status, "active"), lte(agents.id, recoveryThrough),
        recoveryAfter ? gt(agents.id, recoveryAfter) : undefined)).orderBy(asc(agents.id)).limit(100);
    for (const agent of page) {
      if (stopped || !canRun()) return;
      await effects.transaction(db, agent.companyId, tx => requestAgentLifecycleRecheckInTransaction(tx,
        { companyId: agent.companyId, agentId: agent.id, expectedVersion: agent.version, onlyIfWaiting: true },
        () => effects.notifyWork(tx)));
      recoveryAfter = agent.id;
    }
    if (page.length < 100) recoveryDone = true;
  }
  // The coordinator supplies the wake after construction. No direct work escapes it.
  wakes.set(db, () => {});
  return {
    setWake(wake: () => void) { wakes.set(db, wake); },
    nextRunAt: () => nextDeadline,
    async hasPending() {
      if (stopped) { nextDeadline = null; return false; }
      if (canRun()) {
        await initializeRecovery();
        if (!recoveryDone) return true;
      }
      const [pending] = await db.select({ due: sql<number | null>`min(greatest(
        coalesce(extract(epoch from (${agents.lifecycleOperation}->>'leaseUntil')::timestamptz) * 1000, 0),
        coalesce(extract(epoch from (${agents.lifecycleOperation}->>'retryAt')::timestamptz) * 1000
          + case when ${pauseRetry} then ${Date.now()}::double precision - extract(epoch from statement_timestamp()) * 1000 else 0 end, 0)))::double precision` })
        .from(agents).where(pendingLifecycleWork);
      const due = pending?.due == null ? null : Number(pending.due);
      const now = Date.now();
      // Already-due work uses the coordinator's bounded retry. A zero-delay
      // deadline would spin if plugins are not ready to process it yet.
      nextDeadline = due !== null && due > now ? due : null;
      return (due !== null && due <= now) || await hasCompanyHoldMismatch(db);
    },
    sweep() {
      if (stopped || !canRun()) return Promise.resolve();
      return running ??= (async () => {
        try { await projectCompanyHolds(db, effects); }
        catch (error) { effects.reportFailure({ stage: "policy_scan" }, error); throw error; }
        try { await recoverPage(); }
        catch (error) { effects.reportFailure({ stage: "scan" }, error); throw error; }
        await worker.sweep();
      })().finally(() => { running = undefined; });
    },
    /** The coordinator's pass: as `sweep`, but it starts the due agents' work and does not wait for it. */
    dispatch() {
      if (stopped || !canRun()) return Promise.resolve();
      return dispatching ??= (async () => {
        try { await projectCompanyHolds(db, effects); }
        catch (error) { effects.reportFailure({ stage: "policy_scan" }, error); throw error; }
        try { await recoverPage(); }
        catch (error) { effects.reportFailure({ stage: "scan" }, error); throw error; }
        await worker.dispatch();
      })().finally(() => { dispatching = undefined; });
    },
    async stop() {
      stopped = true;
      wakes.delete(db);
      workers.delete(db);
      try { await running; await dispatching; } finally { await worker.stop(); }
    },
  };
}

export { lifecycleFailureCode, lifecycleFailureReason, lifecycleSetupFailure } from "./application/failure.js";
export { detachDeletedSecretFromAgentConfig } from "./adapters/configuration.js";
