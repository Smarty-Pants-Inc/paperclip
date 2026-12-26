// Fork: the same person uses the same environment after its sandbox settings changed. The queue, Retry route, Runner,
// conversation and stored save are real; the provider and model use the sandbox fixture.
import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { and, eq, ne, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, expect } from "vitest";
import { agents, agentWakeupRequests, environmentLeases, environments, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const message = "Please check April too.";
const notice = "Your sandbox was recreated with new settings. Files outside your work and home folders are gone; "
  + "nothing you started is still running. Check what you installed before relying on it.";
const failures = ["opening", "acquisition"] as const;
type Failure = typeof failures[number];

describeEmbeddedPostgres("a saved conversation after sandbox settings change", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  afterEach(async () => { await t?.close(); });
  const fixture = nativeRestartFixture();
  const store = objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  const change = (values: Record<string, unknown>) => t.db.update(environments).set({
    config: sql`${environments.config} || ${JSON.stringify(values)}::jsonb`, updatedAt: new Date(),
  }).where(eq(environments.id, t.environmentId));
  beforeEach(async () => {
    t = await refusingSandboxTask(fixture, { ownProcesses: true });
    t.provider.reopenRecordedFolder = true;
    await t.db.update(agents).set({ status: "paused" }).where(and(eq(agents.companyId, t.companyId), ne(agents.id, t.agentId)));
    await t.db.update(issues).set({ status: "cancelled" }).where(and(eq(issues.companyId, t.companyId), ne(issues.id, t.issueId)));
    await change({ type: "small", from: "first" });
  });

  function board() {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId] };
      next();
    });
    const storage = createStorageService(createLocalDiskStorageProvider(join(fixture.current.runtimeRoot, "board")));
    app.use("/api", issueRoutes(t.db, storage, { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    return request(app);
  }
  async function firstTurn() {
    await t.say("Please check March.");
    const [first] = await t.drain();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select({ status: nativeHarnessBackups.status }).from(nativeHarnessBackups)
      .where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status), { timeout: 60_000 }).toContain("current");
    return first!;
  }
  async function closeSession() {
    await expect.poll(async () => (await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" })).closed,
      { timeout: 60_000 }).toBe(1);
  }
  async function failBeforeTurn(how: Failure) {
    await closeSession();
    if (how === "opening") await t.crashNextResume();
    else {
      t.provider.resume = () => "refused";
      t.provider.refuseAcquire = true;
    }
    await t.say(message);
    const failed = (await t.drain())[1]!;
    t.provider.resume = undefined;
    t.provider.refuseAcquire = false;
    expect(failed.status, failed.error ?? how).toBe("failed");
    if (how === "opening") expect(failed.errorCode).toBe("native_provider_process_crashed");
    if (how === "acquisition") expect(failed.error).toMatch(/resume refused|No replacement box available/);
    expect(await t.heard(message)).toBe(0);
    return failed.id;
  }
  async function retry(observedRunId: string) {
    const response = await board().post(`/api/issues/${t.issueId}/retry`).send({ observedRunId, idempotencyKey: randomUUID() });
    expect(response.status, response.body.error).toBeLessThan(300);
    // Retry may be waiting for the failed start's workspace to be put away. Run the server's own recovery passes.
    const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
    for (const minutes of [2, 5, 12, 32]) {
      if ((await t.drain()).at(-1)!.id !== observedRunId) return;
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date() }).where(and(
        eq(nativeRunFinalizations.runId, observedRunId), eq(nativeRunFinalizations.phase, "retryable_failure")));
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      await Promise.all(await reconcileRetainedWorkspaces(t.db, runtime, t.heartbeat.resumeRemoteStopComments, true) ?? []);
      const later = new Date(Date.now() + minutes * 60_000);
      await settleUnrecoverableExecutions(t.db, later);
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.db.update(agentWakeupRequests).set({ updatedAt: new Date(Date.now() - 120_000) }).where(and(
        eq(agentWakeupRequests.agentId, t.agentId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
      await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
      await t.heartbeat.promoteDueScheduledRetries(later);
    }
    expect((await t.drain()).at(-1)!.id).not.toBe(observedRunId);
  }
  async function continued(first: Awaited<ReturnType<typeof firstTurn>>, resized: boolean) {
    const runs = await t.drain(), last = runs.at(-1)!;
    const trace = JSON.stringify({ runs: runs.map(run => [run.id, run.status, run.errorCode, run.nativeSessionId]), opens: await t.opens() });
    expect(last.status, last.error ?? trace).toBe("succeeded");
    expect(last.nativeSessionId, trace).toBe(first.nativeSessionId);
    const turns = await t.turns();
    expect(turns.map(turn => turn.before), trace).toEqual([0, 1]);
    expect(turns[1]!.thread).toBe(turns[0]!.thread);
    if (resized) expect(turns[1]!.text).toContain(notice);
    else expect(turns[1]!.text).not.toContain("Your sandbox was recreated");
    await t.say("And May, please.");
    await t.drain();
    const third = (await t.turns())[2]!;
    expect(third.before).toBe(2);
    expect(third.text).not.toContain("Your sandbox was recreated");
  }

  for (const setting of ["size", "image"]) {
    boxIt.each(failures)(`${setting} changes before Retry after a failed %s`, async how => {
      const first = await firstTurn();
      const failed = await failBeforeTurn(how);
      await change(setting === "size" ? { type: "large" } : { from: "second" });
      const say = (text: string) => process.stdout.write(`SETTINGS ${setting} changed after a failed ${how}: ${text}\n`);
      const seen = async () => { const runs = await t.runs(); return `runs ${runs.map(run => `${run.status}${run.errorCode ? `(${run.errorCode})` : ""}${run.nativeSessionId === first.nativeSessionId ? " same" : run.nativeSessionId ? " other" : ""}`).join(", ")}; last error ${(runs.at(-1)!.error ?? "none").slice(0, 200)}; heard ${await t.heard(message)}; earlier turns known ${(await t.turns()).map(turn => turn.before).join(",")}; held ${(await t.holds()).map(hold => `${hold.cause}/${hold.status}`).join(", ") || "nothing"}`; };
      const pressed = await retry(failed).then(() => "taken", error => `NOT CARRIED OUT: ${String(error?.message ?? error).slice(0, 160).replaceAll("\n", " ")}`);
      await t.drain();
      say(`Retry ${pressed}; ${await seen()}`);
      for (let press = 2; press < 4 && !await t.heard(message); press++) { const again = await retry((await t.runs()).at(-1)!.id).then(() => "taken", error => `NOT CARRIED OUT: ${String(error?.message ?? error).slice(0, 160).replaceAll("\n", " ")}`); await t.drain(); say(`Retry no. ${press} ${again}; ${await seen()}`); }
      await t.say("And May, please.");
      await t.drain();
      say(`her next message: heard ${await t.heard("And May, please.")}; ${await seen()}`);
    }, 360_000);
  }
  boxIt("still tells the conversation about a new setup script when the first start fell before its turn", async () => {
    const first = await firstTurn();
    await change({ setupScript: "echo ready" });
    const failed = await failBeforeTurn("opening");
    await retry(failed);
    await continued(first, true);
  }, 360_000);

  boxIt("starts over when the history store changes along with the size", async () => {
    const first = await firstTurn();
    await change({ type: "large", piHistoryConfig: randomUUID() });
    await t.say(message);
    const last = (await t.drain()).at(-1)!;
    expect(last.status, last.error ?? "new session").toBe("succeeded");
    expect(last.nativeSessionId).not.toBe(first.nativeSessionId);
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 0]);
  }, 360_000);

  boxIt.each(["a message", "Retry"])("keeps the old sandbox if the stored save is damaged before %s", async how => {
    await firstTurn();
    const [box] = t.boxes.keys();
    const failed = how === "Retry" ? await failBeforeTurn("opening") : await closeSession();
    const saves = await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId));
    expect(saves.some(row => row.status === "current")).toBe(true);
    const keys = saves.map(row => String(row.reference.objectKey));
    for (const key of keys) {
      const object = store().objects.find(item => item.key.endsWith(key))!;
      const url = new URL(`/maintenance-test/${object.key}`, process.env.PAPERCLIP_STORAGE_S3_ENDPOINT);
      expect((await fetch(url, { method: "PUT", body: "damaged" })).status).toBe(200);
    }
    const from = store().requests.length;
    await change({ type: "large" });
    if (failed) await retry(failed);
    else await t.say(message);
    await t.drain();
    expect(store().requests.slice(from).some(r => r.method === "GET" && keys.some(key => r.path.includes(key)))).toBe(true);
    await t.db.update(environmentLeases).set({ lastUsedAt: new Date(Date.now() - 72 * 60 * 60_000) }).where(eq(environmentLeases.providerLeaseId, box!));
    await expect.poll(async () => {
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      return t.running.has(box!);
    }, { timeout: 60_000, interval: 500 }).toBe(false);
    expect(t.boxes.has(box!)).toBe(true);
  }, 360_000);

  boxIt.each(["a message", "a move to Todo"])("size changes before %s", async how => {
    const first = await firstTurn();
    await change({ type: "large" });
    if (how === "a message") await t.say(message);
    else {
      await t.db.update(issues).set({ status: "blocked", completedAt: null }).where(eq(issues.id, t.issueId));
      const response = await board().patch(`/api/issues/${t.issueId}`).send({ status: "todo" });
      expect(response.status, response.body.error).toBe(200);
      await expect.poll(async () => (await t.runs()).length, { timeout: 30_000 }).toBeGreaterThan(1);
    }
    await continued(first, true);
  }, 360_000);
});
