import { randomUUID } from "node:crypto";
import type { LifecycleDriver, LifecycleStore, LifecycleFailure, LifecycleAgent } from "./ports.js";
import { isLifecycleWorkPending } from "../domain/policy.js";
import { lifecycleEnvironmentCheck, lifecycleFailureCode, lifecycleFailureMessage, lifecycleFailureReason, lifecycleVerificationNeedsRetry } from "./failure.js";

/** Database leases protect each attempt across server processes. */
/** Agents whose lifecycle work runs at once in this process, however it was started. */
const LIFECYCLE_CONCURRENCY = 4;

export function createLifecycleWorker(store: LifecycleStore, driver: LifecycleDriver, reportFailure: (context: LifecycleFailure, error: unknown) => void, canRun = () => true,
  /** Called when work that `dispatch` started ends, so its owner looks for due work again. */
  onSettled?: () => void,
  /** Write the durable failure record after a failed verification or a retryRequired deferral commits. */
  recordFailure?: (agent: LifecycleAgent, context: LifecycleFailure, error: unknown) => Promise<void>) {
  let stopped = false;
  const active = new Map<string, Promise<void>>();
  let running: Promise<void> | undefined;

  async function attempt<T>(context: LifecycleFailure, work: () => Promise<T>): Promise<T> {
    try { return await work(); }
    catch (error) { reportFailure(context, error); throw error; }
  }

  async function process(id: string) {
    phase: for (let step = 0; !stopped && canRun() && step < 8; step++) {
      const owner = randomUUID();
      const agent = await attempt({ stage: "claim", agentId: id }, () => store.claim(id, owner, new Date()));
      if (!agent || !isLifecycleWorkPending(agent.lifecycleState)) return;
      const context = { agentId: agent.id, companyId: agent.companyId, phase: agent.lifecycleState,
        operationId: agent.lifecycleOperation?.id, version: agent.lifecycleVersion,
        attempts: agent.lifecycleOperation?.attempts };
      let failureContext: LifecycleFailure = { ...context, stage: "host" };
      const runStep = <T>(stage: LifecycleFailure["stage"], work: () => Promise<T>, pluginId?: string) => {
        const stepContext = { ...context, stage, ...(pluginId ? { pluginId } : {}) };
        return attempt(stepContext, work).catch(error => { failureContext = stepContext; throw error; });
      };
      const renewal = setInterval(() => {
        void attempt({ ...context, stage: "renew" }, () => store.renew(agent, owner, new Date())).catch(() => {});
      }, 30_000);
      renewal.unref?.();
      try {
        const operation = agent.lifecycleOperation!;
        const saved = agent.lifecycleRequiredPluginIds;
        const selecting = saved === null || (["preparing", "resuming"].includes(agent.lifecycleState)
          && !operation.hostComplete && operation.completedPluginIds.length === 0);
        const pluginIds = !selecting ? saved
          : [...new Set([...(saved ?? []), ...await runStep("select_plugins", () => driver.requiredPluginIds(agent))])];
        if ((saved === null || pluginIds.length !== saved.length) && !await runStep("save_plugins", () => store.setRequiredPlugins(agent, owner, pluginIds))) continue;
        if (!canRun()) {
          await runStep("defer", () => store.defer(agent, owner, null, new Date()));
          return;
        }
        if (!operation.hostComplete) {
          if (!await runStep("renew", () => store.renew(agent, owner, new Date()))) continue;
          const host = await runStep("host", () => driver.runHost(agent));
          if (host === "waiting") {
            if (agent.lifecycleState !== "verifying") throw new Error("Only host verification may await an external event");
            if (!await runStep("defer", () => store.defer(agent, owner, null, new Date(), { waitForSignal: true }))) continue;
            return;
          }
          if (host === "pending" || typeof host === "object") {
            const pendingReason = typeof host === "object" ? host.pending : "host_step_pending";
            const problem = typeof host === "object" && host.problem
              ? lifecycleFailureMessage({ ...context, stage: "host" }, { code: host.problem }) : null;
            if (!await runStep("defer", () => store.defer(agent, owner, problem, new Date(), { pendingReason }))) continue;
            return;
          }
          if (!await runStep("complete_host", () => store.completeHost(agent, owner))) continue;
        }
        for (const pluginId of pluginIds) {
          if (operation.completedPluginIds.includes(pluginId)) continue;
          if (!canRun()) {
            await runStep("defer", () => store.defer(agent, owner, null, new Date()));
            return;
          }
          if (!await runStep("renew", () => store.renew(agent, owner, new Date()))) continue phase;
          if (await runStep("plugin", () => driver.runPlugin(agent, pluginId), pluginId) === "pending") {
            if (!await runStep("defer", () => store.defer(agent, owner, null, new Date(), { pendingReason: "plugin_step_pending" }))) continue phase;
            return;
          }
          if (!await runStep("complete_plugin", () => store.completePlugin(agent, owner, pluginId), pluginId)) continue phase;
        }
        const changed = await runStep("transition", () => store.change(id, "complete", { version: agent.lifecycleVersion, owner }));
        if (changed?.lifecycleState === "ready" && !stopped && canRun()) {
          // Accepted messages may already be waiting for verification. Do not
          // leave them until the periodic queue sweep. Readiness is committed;
          // a dispatch failure must not replay setup or defer the old phase.
          await attempt({ ...context, stage: "ready", phase: changed.lifecycleState,
            version: changed.lifecycleVersion, operationId: changed.lifecycleOperation?.id },
          async () => { await driver.onReady?.(changed); }).catch(() => {});
        }
        if (changed && !isLifecycleWorkPending(changed.lifecycleState)) return;
      } catch (error) {
        // Claims can defer before runHost. Only a failed host test spends this budget.
        const failureCode = lifecycleFailureCode(error);
        const verificationFailures = failureContext.stage === "host" && agent.lifecycleState === "verifying"
          && failureCode === "harness_test_failed"
          ? (agent.lifecycleOperation?.verificationFailures ?? 0) + 1 : undefined;
        failureContext = { ...failureContext, verificationFailures };
        const message = lifecycleFailureMessage(failureContext, error);
        const retryRequired = lifecycleVerificationNeedsRetry(failureContext, error);
        const failureReason = lifecycleFailureReason(error);
        const environmentUnavailable = failureCode === "test_environment_unavailable";
        const environmentCheck = lifecycleEnvironmentCheck(error);
        // A deferral with options keeps its failure code (and the refusing environment check), with or
        // without retryRequired, so the reason survives automatic retries.
        const deferred = await runStep("defer", () => retryRequired || verificationFailures !== undefined || failureReason || environmentUnavailable
          ? store.defer(agent, owner, message, new Date(), { retryRequired, ...(failureCode ? { failureCode } : {}), ...(failureReason ? { failureReason } : {}), ...(verificationFailures !== undefined ? { verificationFailures } : {}), ...(environmentUnavailable ? { environmentUnavailable } : {}), ...(environmentCheck ? { environmentCheck } : {}) })
          : store.defer(agent, owner, message, new Date()));
        if (!deferred) continue;
        // Fork: record the failure durably once the deferral has committed.
        if (recordFailure && (retryRequired || (failureContext.stage === "host" && failureContext.phase === "verifying"))) {
          await recordFailure(agent, failureContext, error).catch(() => undefined);
        }
        return;
      } finally {
        clearInterval(renewal);
      }
    }
  }

  async function sweep() {
    const pending = await attempt({ stage: "scan" }, () => store.pending(100, new Date()));
    const entries = pending.values();
    await Promise.all(Array.from({ length: Math.min(4, pending.length) }, async () => {
      for (const id of entries) await start(id);
    }));
  }

  /**
   * Starts due agents' work, up to the shared limit, and returns without waiting for it. One agent's slow step (a
   * harness verification boots a test sandbox) then holds only that agent: a later wake starts another agent's work
   * at once. An agent whose work is running is not started again.
   */
  async function dispatch() {
    if (stopped || !canRun()) return;
    const pending = await attempt({ stage: "scan" }, () => store.pending(100, new Date()));
    for (const id of pending) {
      if (active.size >= LIFECYCLE_CONCURRENCY) break;
      if (active.has(id)) continue;
      // process reports its own failures; the owner's next pass retries from durable state.
      void start(id).catch(() => undefined).finally(() => { if (!stopped) onSettled?.(); });
    }
  }

  function start(id: string): Promise<void> {
    if (stopped || !canRun()) return Promise.resolve();
    const existing = active.get(id);
    if (existing) return existing;
    const work = process(id).finally(() => { active.delete(id); });
    active.set(id, work);
    return work;
  }

  return {
    process: start,
    dispatch,
    async stop() {
      stopped = true;
      await Promise.allSettled([...active.values()]);
    },
    sweep() {
      return running ??= sweep().finally(() => { running = undefined; });
    },
  };
}
