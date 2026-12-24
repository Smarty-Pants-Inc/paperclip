// Fork: the sandbox was put away and answers too late while the server lays the GitHub launchers into it. No turn has begun, so nothing happened to
// the conversation: the next start, which the server makes by itself, goes on in it. Real queue, PostgreSQL, executor, Runner and sandbox files; the
// sandbox provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { expect } from "vitest";
import { nativeRunFinalizations, toolApplications, toolConnectionInstalls, toolConnections } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;

describeEmbeddedPostgres("a sandbox that answers late before a turn", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;

  /** With GitHub connected, the server writes its launchers into the sandbox at each start. */
  async function connectGitHub(t: Task) {
    if ((await t.db.select().from(toolApplications).where(eq(toolApplications.companyId, t.companyId))).length) return;
    const [application] = await t.db.insert(toolApplications).values({ companyId: t.companyId, name: "GitHub", type: "mcp_http" }).returning();
    const [connection] = await t.db.insert(toolConnections).values({ companyId: t.companyId, applicationId: application!.id, name: "GitHub", uid: randomUUID(),
      transport: "mcp_remote", authKind: "none", enabled: false, status: "disabled", config: { sourceTemplateKey: "github" } }).returning();
    await t.db.insert(toolConnectionInstalls).values({ companyId: t.companyId, connectionId: connection!.id, targetType: "company", targetId: t.companyId });
  }

  /** That step is carried out, but its answer comes late: by so many milliseconds, or after the server's limit, whatever the limit is. */
  function answerLate(t: Task, times: number, after?: number) {
    const call = t.pluginWorkerManager.call.bind(t.pluginWorkerManager), late = { steps: 0 };
    t.pluginWorkerManager.call = (async (plugin: string, method: string, params: Record<string, any>, ...rest: never[]) => {
      const isStep = method === "environmentExecute" && params.command === "sh" && params.args?.[1] === "exec sh -s" && String(params.stdin ?? "").includes("github");
      if (isStep && late.steps < times) {
        late.steps++;
        await new Promise(resolve => setTimeout(resolve, after ?? params.timeoutMs + 5_000));
      }
      return (call as (...args: unknown[]) => Promise<unknown>)(plugin, method, params, ...rest);
    }) as never;
    return late;
  }

  boxIt("needs no second start when the sandbox answers after 20 seconds", async () => {
    const t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    try {
      await connectGitHub(t);
      const [first] = await t.wake();
      expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
      await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" } as never);
      const late = answerLate(t, 1, 20_000);
      await t.say("Check April too.");
      await t.drain();
      const runs = await t.runs(), turns = await t.turns();
      expect(late.steps).toBe(1);
      expect(runs.map(run => run.error ?? run.status)).toEqual(["succeeded", "succeeded"]);
      expect(new Set(turns.map(turn => turn.thread)).size).toBe(1);
      expect(turns.map(turn => turn.before)).toEqual([0, 1]);
      expect(await t.heard("Check April too.")).toBe(1);
    } finally { await t.close(); }
  }, 400_000);

  boxIt.each([["the same server makes the next start", 1], ["another server makes the next start", 1], ["the person writes before the next start", 1],
    ["the next start comes too late as well", 2]] as const)("goes on in the same conversation: %s", async (how, times) => {
    const t = await refusingSandboxTask(fixture);
    // As a real provider does: the sandbox opens the folder that it was asked for.
    t.provider.reopenRecordedFolder = true;
    try {
      await connectGitHub(t);
      const [first] = await t.wake();
      expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
      const other = how.startsWith("another") ? await t.otherServer() : null, wakeup = (other?.wakeup ?? t.heartbeat.wakeup) as typeof t.heartbeat.wakeup;
      await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" } as never);
      const late = answerLate(t, times);
      await t.say("Check April too.");
      await t.drain();
      const failed = (await t.runs()).at(-1)!;
      expect(failed.error).toContain("control command timed out");
      const failure = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, failed.id)).then(rows => rows[0]!.failureDetail);
      expect(failure).toMatchObject({ beforeFirstTurn: true, providerEventsExist: false });
      if (how.startsWith("the person")) await t.say("And May.");

      // The server's periodic work, on a clock that moves on, until the message is answered.
      const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
      for (const minute of [1, 2, 5, 12, 18, 32, 65]) {
        const now = new Date(Date.now() + minute * 60_000);
        await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
          .where(sql`${nativeRunFinalizations.runId} in (select id from heartbeat_runs where agent_id = ${t.agentId}) and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
        await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
        await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
        await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
        await Promise.all(await reconcileRetainedWorkspaces(t.db, runtime, async run => { if (!other) await t.heartbeat.resumeRemoteStopComments(run); }, true) ?? []);
        await settleUnrecoverableExecutions(t.db, now);
        await deliverReconciledExecutions(t.db, wakeup);
        if (!other) { await t.heartbeat.promoteDueScheduledRetries(now); await t.drain(); }
        if ((await t.runs()).at(-1)!.status === "succeeded") break;
      }
      const runs = await t.runs(), last = runs.at(-1)!, turns = await t.turns(), told = JSON.stringify(runs.map(run => [run.status, run.errorCode, run.contextSnapshot?.wakeReason]));
      expect(late.steps).toBe(times);
      expect(last.status, told).toBe("succeeded");
      const [taker] = await t.db.select({ pid: nativeRunFinalizations.controllerPid }).from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, last.id));
      expect(taker!.pid === process.pid, "who made the next start").toBe(!other);
      expect(new Set(runs.map(run => run.nativeSessionId)).size, told).toBe(1);
      expect(new Set(turns.map(turn => turn.thread)).size, told).toBe(1);
      expect(turns[1]!.before, "the model knows the turn before").toBe(1);
      expect(await t.heard("Check April too."), told).toBe(1);
      if (how.startsWith("the person")) expect(await t.heard("And May."), told).toBe(1);
    } finally { await t.close(); }
  }, 400_000);
});
