import { randomUUID } from "node:crypto";
import type { LifecycleDriver, LifecycleStore, LifecycleFailure } from "./ports.js";
import { isLifecycleWorkPending } from "../domain/policy.js";
import { lifecycleCheckCouldNotFinish, lifecycleEnvironmentCheck, lifecycleFailureCode, lifecycleFailureMessage, lifecycleFailureReason, lifecycleVerificationNeedsRetry, MAX_UNAVAILABLE_PASSES } from "./failure.js";

/** Database leases protect each attempt across server processes. */
/** Agents whose lifecycle work runs at once in this process, however it was started. */
const LIFECYCLE_CONCURRENCY = 4;

export function createLifecycleWorker(store: LifecycleStore, driver: LifecycleDriver, reportFailure: (context: LifecycleFailure, error: unknown) => void, canRun = () => true,
  /** Called when work that `dispatch` started ends, so its owner looks for due work again. */
  onSettled?: () => void) {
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
        if (operation.retryRequired === true && operation.verificationPauseNoticePending === true) {
          // Retry only the unfinished paused-verification notice; never rerun host/plugin verification.
          if (!driver.onVerificationPaused) {
            await attempt({ ...context, stage: "verification_paused" }, () =>
              store.clearVerificationPauseNotice?.(agent, owner) ?? Promise.resolve(true)).catch(() => {});
            return;
          }
          try {
            await attempt({ ...context, stage: "verification_paused" }, () => driver.onVerificationPaused!(agent));
            await attempt({ ...context, stage: "verification_paused" }, () =>
              store.clearVerificationPauseNotice?.(agent, owner) ?? Promise.resolve(true));
          } catch {
            await runStep("defer", () => store.defer(agent, owner, agent.lifecycleError, new Date(), {
              retryRequired: true,
              verificationPauseNoticePending: true,
              failureCode: operation.failureCode,
              failureReason: operation.failureReason,
              environmentCheck: operation.environmentCheck,
            })).catch(() => {});
          }
          return;
        }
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
          const host = await runStep("host", () => {
            // Older servers tried on without a limit: a check that has used up its tries stops before it opens another sandbox.
            if (agent.lifecycleState === "verifying" && (operation.unavailablePasses ?? 0) >= MAX_UNAVAILABLE_PASSES) {
              throw Object.assign(new Error("The test environment stayed unavailable"),
                { code: "test_environment_unavailable", environmentCheck: operation.environmentCheck });
            }
            return driver.runHost(agent);
          });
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
        const unavailablePasses = lifecycleCheckCouldNotFinish(failureContext, error)
          ? (agent.lifecycleOperation?.unavailablePasses ?? 0) + 1 : undefined;
        failureContext = { ...failureContext, verificationFailures, unavailablePasses };
        const message = lifecycleFailureMessage(failureContext, error);
        const retryRequired = lifecycleVerificationNeedsRetry(failureContext, error);
        const verificationPauseNoticePending = retryRequired && Boolean(driver.onVerificationPaused);
        const failureReason = lifecycleFailureReason(error);
        const environmentCheck = lifecycleEnvironmentCheck(error);
        // A deferral with options keeps its failure code (and the refusing environment check), with or
        // without retryRequired, so the reason survives automatic retries.
        if (!await runStep("defer", () => retryRequired || verificationFailures !== undefined || failureReason || unavailablePasses !== undefined
          ? store.defer(agent, owner, message, new Date(), {
              retryRequired,
              ...(failureCode || unavailablePasses !== undefined ? { failureCode: failureCode ?? "unclassified" } : {}),
              ...(failureReason ? { failureReason } : {}),
              ...(unavailablePasses !== undefined ? { unavailablePasses } : {}),
              ...(environmentCheck ? { environmentCheck } : {}),
              ...(verificationPauseNoticePending ? { verificationPauseNoticePending: true } : {}),
              ...(verificationFailures !== undefined ? { verificationFailures } : {}),
            })
          : store.defer(agent, owner, message, new Date()))) continue;
        if (verificationPauseNoticePending && !stopped && canRun() && driver.onVerificationPaused) {
          // Only notify after retryRequired actually committed (a concurrent
          // repair or recheck clears retryRequired inside store.defer).
          const paused = await attempt({ ...context, stage: "verification_paused" }, () => store.get(id)).catch(() => null);
          if (paused && paused.lifecycleVersion === agent.lifecycleVersion
            && paused.lifecycleOperation?.retryRequired === true
            && !stopped && canRun()) {
            const notified = await attempt({ ...context, stage: "verification_paused", phase: paused.lifecycleState,
              version: paused.lifecycleVersion, operationId: paused.lifecycleOperation?.id },
            async () => { await driver.onVerificationPaused?.(paused); return true; }).catch(() => false);
            if (notified) {
              await attempt({ ...context, stage: "verification_paused", phase: paused.lifecycleState,
                version: paused.lifecycleVersion, operationId: paused.lifecycleOperation?.id },
              () => store.clearVerificationPauseNotice?.(paused) ?? Promise.resolve(true)).catch(() => {});
            }
          }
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
