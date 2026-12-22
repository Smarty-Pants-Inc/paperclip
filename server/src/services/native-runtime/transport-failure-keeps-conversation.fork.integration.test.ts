// Fork: a start that never launched a Runner, because our own transport failed, says nothing about the saved conversation. The
// next run the server starts by itself goes on in it. Real queue, executor, Runner, journal, saves and recovery; the provider is
// a stand-in at its plug-in's RPC edge that refuses an upload or a download, or
// gives no address for the Runner.
import { and, eq, gt } from "drizzle-orm";
import { afterAll, beforeAll, expect } from "vitest";
import { heartbeatRunEvents, nativeRunFinalizations } from "@paperclipai/db";
import { environmentRunnerIngressErrorData, JsonRpcCallError, PluginEnvironmentRunnerIngressError } from "@paperclipai/plugin-sdk";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { deliverReconciledExecutions } from "../execution-recovery-resolution.js";
import { ensureFreshContinuation } from "../fresh-continuation-fallback.js";
import { launchTransferRepeat } from "./launch-transport.fork.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";
import { runLaunchedNoRunner } from "./no-runner-launched.fork.js";

type Failure = "upload" | "download" | "address";

describeEmbeddedPostgres("a start whose transport failed before a Runner was launched", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const delaysMs = launchTransferRepeat.delaysMs;
  beforeAll(() => { launchTransferRepeat.delaysMs = [5, 5, 5]; });
  afterAll(() => { launchTransferRepeat.delaysMs = delaysMs; });
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;

  boxIt.each<[string, Failure[]]>([
    ["every upload refused", ["upload", "upload", "upload"]],
    ["the read of the saved state refused, which ends the run at its first try", ["download"]],
    ["no address for the Runner", ["address", "address", "address"]],
    ["first no address, then refused uploads", ["address", "upload", "upload"]],
    ["first no address, then a refused read", ["address", "download", "download"]],
  ])("%s: the run ends, and the server's next run goes on in the same conversation", async (_name, plan) => {
    const t = await refusingSandboxTask(fixture);
    let failing = false;
    const refused: string[] = [];
    /** What fails now: the plan has one failure for each try of the run. */
    const fails = async (failure: Failure) => {
      if (!failing) return false;
      const [owner] = await t.db.select({ attempt: nativeRunFinalizations.attempt }).from(nativeRunFinalizations)
        .where(eq(nativeRunFinalizations.runId, (await t.runs()).at(-1)!.id));
      if (!owner || plan[owner.attempt - 1] !== failure) return false;
      refused.push(`${owner.attempt}:${failure}`);
      return true;
    };
    const call = t.pluginWorkerManager.call.bind(t.pluginWorkerManager);
    t.pluginWorkerManager.call = (async (plugin: string, method: string, params: never, ...rest: never[]) => {
      if (method === "environmentRunnerIngressEndpoint" && await fails("address")) {
        const error = new PluginEnvironmentRunnerIngressError({ phase: "private_preview", httpStatus: 502 });
        throw new JsonRpcCallError({ code: -32000, message: error.message, data: environmentRunnerIngressErrorData(error) });
      }
      return (call as (...args: unknown[]) => Promise<unknown>)(plugin, method, params, ...rest);
    }) as never;
    t.provider.refuse = async ({ direction, from, to }) => direction === "in" && to.endsWith("/runtime-context.json") ? fails("upload")
      : direction === "out" && from.endsWith("/codex-provider-state.json") && fails("download");
    try {
      const [first] = await t.wake();
      expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
      // Put away and saved, as after its idle time: what the next start transfers is its own.
      await closeWarmNativeSessionsForEnvironment({ environmentId: t.environmentId, reason: "warm native session idle timeout" });
      failing = true;
      await t.say("Check April too.");
      // Not drained: that would take the run's own next tries away.
      await t.heartbeat.resumeQueuedRuns();
      const settled = async () => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, (await t.runs())[1]!.id)))[0];
      // Between its tries it waits for the server's own pass, which gives it the next one when that is due.
      // The server's half minute between two tries is not waited out here.
      await expect.poll(async () => {
        await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date() }).where(and(eq(nativeRunFinalizations.companyId, t.companyId),
          eq(nativeRunFinalizations.phase, "retryable_failure"), gt(nativeRunFinalizations.nextAttemptAt, new Date())));
        await t.heartbeat.reapOrphanedRuns();
        return (await settled())?.phase;
      }, { timeout: 150_000, interval: 1_000 }).toBe("terminal_failure");
      const failed = (await t.runs())[1]!, owner = await settled();
      const seen = JSON.stringify({ refused, code: failed.errorCode, error: failed.error, attempt: owner!.attempt, detail: owner!.failureDetail });
      expect.soft([...new Set(refused)], seen).toEqual(plan.map((failure, index) => `${index + 1}:${failure}`));
      expect.soft(await t.opens(), "the model was never asked").toHaveLength(1);
      failing = false;
      // A run whose folder has to be saved first is decided on when that is done.
      let decided: Awaited<ReturnType<typeof ensureFreshContinuation>> | undefined;
      await expect.poll(async () => (decided = await ensureFreshContinuation(t.db, { companyId: t.companyId, runId: failed.id,
        trigger: "recovery_refused", now: new Date(Date.now() + 20 * 60_000) })).kind, { timeout: 60_000, interval: 1_000 })
        .not.toBe("exact_recovery_pending").catch(() => undefined);
      expect(decided, `${JSON.stringify(decided)} ${seen}`).toMatchObject({ kind: "continued", delivery: "recorded" });
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.drain();
      await expect.poll(async () => (await t.runs()).at(-1)!.status, { timeout: 60_000 }).toBe("succeeded").catch(() => undefined);
      const next = (await t.runs()).at(-1)!;
      expect(next.id, seen).not.toBe(failed.id);
      expect.soft(next.contextSnapshot?.forceFreshSession, seen).not.toBe(true);
      expect.soft(next.nativeSessionId).toBe(first!.nativeSessionId);
      expect.soft([next.status, next.error], seen).toEqual(["succeeded", null]);
      const [opened, ...later] = await t.opens();
      expect.soft(later, seen).toEqual([{ event: "resume", thread: opened!.thread }]);
      expect((await t.turns()).map(turn => turn.before), "the second turn knew the first").toEqual([0, 1]);
      expect(await t.heard("Check April too.")).toBe(1);
      const breaks = await t.db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, next.id));
      expect(breaks.some(event => event.payload?.span === "provider.session.continuity_break")).toBe(false);
    } finally { failing = false; await t.close(); }
  }, 300_000);

  // The refusal passes, as it does with a provider that answers 429 for a moment. The person waits seconds, not for another run.
  boxIt.each<["upload" | "download"]>([["upload"], ["download"]])("one refused %s is repeated, and the same run answers", async failure => {
    const t = await refusingSandboxTask(fixture);
    try {
      const [first] = await t.wake();
      expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
      await closeWarmNativeSessionsForEnvironment({ environmentId: t.environmentId, reason: "warm native session idle timeout" });
      let refusals = 0;
      t.provider.refuse = ({ direction, from, to }) => (failure === "upload" ? direction === "in" && to.endsWith("/runtime-context.json")
        : direction === "out" && from.endsWith("/codex-provider-state.json")) && refusals++ === 0;
      await t.say("Check April too.");
      const runs = await t.drain();
      expect(refusals, "refused once, then let through").toBeGreaterThan(1);
      expect(runs.map(run => [run.status, run.error])).toEqual([["succeeded", null], ["succeeded", null]]);
      const [owner] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runs[1]!.id));
      expect(owner!.attempt, "in its first try").toBe(1);
      const [opened, ...later] = await t.opens();
      expect(later).toEqual([{ event: "resume", thread: opened!.thread }]);
      expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1]);
      expect(await t.heard("Check April too.")).toBe(1);
    } finally { await t.close(); }
  }, 120_000);

  // The control: this Runner may have done anything, so what comes after it cannot speak for the whole run.
  boxIt("a Runner that was launched and stayed silent takes the force from the record, also when the tries around it launched none", async () => {
    const t = await refusingSandboxTask(fixture);
    let failing = false;
    const attempt = async () => (await t.db.select({ attempt: nativeRunFinalizations.attempt }).from(nativeRunFinalizations)
      .where(eq(nativeRunFinalizations.runId, (await t.runs()).at(-1)!.id)))[0]?.attempt;
    const call = t.pluginWorkerManager.call.bind(t.pluginWorkerManager);
    t.pluginWorkerManager.call = (async (plugin: string, method: string, params: never, ...rest: never[]) => {
      if (failing && method === "environmentRunnerIngressEndpoint" && await attempt() === 1) {
        const error = new PluginEnvironmentRunnerIngressError({ phase: "private_preview", httpStatus: 502 });
        throw new JsonRpcCallError({ code: -32000, message: error.message, data: environmentRunnerIngressErrorData(error) });
      }
      return (call as (...args: unknown[]) => Promise<unknown>)(plugin, method, params, ...rest);
    }) as never;
    try {
      const [first] = await t.wake();
      expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
      await closeWarmNativeSessionsForEnvironment({ environmentId: t.environmentId, reason: "warm native session idle timeout" });
      failing = true;
      await t.say("Check April too.");
      await t.heartbeat.resumeQueuedRuns();
      const run = async () => (await t.runs())[1]!;
      const owner = async () => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, (await run()).id)))[0];
      await expect.poll(async () => (await owner())?.failureDetail?.noRunnerLaunched, { timeout: 60_000 }).toMatchObject({ causes: ["address"] });
      t.provider.answers = () => false;
      await expect.poll(async () => {
        await t.heartbeat.reapOrphanedRuns();
        const now = await owner();
        return now!.attempt > 1 && (now!.phase === "retryable_failure" || now!.phase === "terminal_failure");
      }, { timeout: 200_000, interval: 1_000 }).toBe(true);
      expect((await owner())?.failureDetail?.noRunnerLaunched).toBeUndefined();
      expect(await runLaunchedNoRunner(t.db, { companyId: t.companyId, runId: (await run()).id })).toBe(false);
    } finally { t.provider.answers = () => true; failing = false; await t.close(); }
  }, 300_000);
});
