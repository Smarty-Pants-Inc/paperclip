// Fork: a start wakes the task's stopped sandbox, and then it fails, or goes on in another one. From then on that sandbox costs
// money, and nobody works in it. No page calls it stopped, the next try still finds it, and otherwise the server stops it by its own
// clock, with its disk, and never under somebody's work. Real queue, worker, PostgreSQL, object store, executor, Runner, cleanup and
// company routes, and a second server process; only the provider and the model are stand-ins.
// test-budget:allow-standalone-db: a whole task whose sandbox is woken and refused, and the cleanup's own claims on its lease.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, afterEach, beforeEach, expect } from "vitest";
import { environmentResumeErrorData, JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { environmentLeases, executionWorkspaces, heartbeatRuns, issueComments, issues, nativeHarnessBackups, sandboxCreationOperations } from "@paperclipai/db";
import { advanceStoredTimeBesideWork } from "../../__tests__/helpers/advance-stored-time-beside-work.fork.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { companyRoutes } from "../../routes/companies.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../delivery-work-notifications.js";
import { nextEnvironmentCleanupAt } from "../environment-cleanup-state.js";
import { registerEnvironmentCleanupWork } from "../environment-cleanup-work.js";
import { remoteTerminationReceipt } from "../remote-execution-termination.js";
import { releaseAbandonedWorkspaceFiles } from "../remote-workspace-abandoned-files-hold.js";
import { REMOTE_WORKSPACE_ABANDONED_EPOCH_SCHEMA } from "../remote-workspace-epoch-abandonment.js";
import { onlyCopyWait } from "../reusable-sandbox-resume-replacement.js";
import { WARM_CLOSE_HOLD_MS } from "../warm-close-owed.js";
import { closeWarmNativeSessionsForEnvironment, warmIdleCloseRetryTiming, warmRetirementSaveWait } from "./native-session-executor.js";

const WORDS = "Check April too.", MINUTE = 60_000, NOTE = "sandboxOpenInDoubt";
const error = (message: string, says?: object): JsonRpcCallError => new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message,
  ...(says ? { data: environmentResumeErrorData(Object.assign(new Error(message), says)) } : {}) });
/** What the provider can say once it has started the sandbox. */
const denied = (): JsonRpcCallError => error("creator_logins_box_refused: sandbox access is forbidden; it will not be resumed or entered.");
const tooMany = (): JsonRpcCallError => error("Boat request failed: 429", { status: 429, unavailableUntil: new Date(Date.now() + 20 * MINUTE) });

describeEmbeddedPostgres("a sandbox that a failed start has woken", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, paused = false, offDuty: undefined | (() => Promise<void>);
  const { delaysMs } = warmRetirementSaveWait, { retryMs } = warmIdleCloseRetryTiming, wait = { ...onlyCopyWait };
  // All cases share one company and one model: nothing of a case that failed may go on in the next one. Before the fixture's own hook, which ends the database.
  afterEach(async () => {
    warmIdleCloseRetryTiming.retryMs = retryMs;
    if (!t) return;
    t.provider.before = t.provider.resume = t.provider.create = t.provider.stop = undefined;
    t.provider.cannotStop = t.provider.refuseStop = t.provider.handsBack = false;
    await offDuty?.();
    await t.db.execute(sql.raw("drop trigger if exists no_new_lease on environment_leases"));
    for (const run of await t.runs()) if (run.status === "scheduled_retry") await t.heartbeat.cancelRun(run.id, "Stopped", { expectedStatus: "scheduled_retry" });
    if (paused) await page().resume();
    // An unanswered message starts once more when its retry is cancelled.
    await t.drain();
    // The next stop is asked for the whole server: a sandbox of this case, or one that never came, may not answer for one of the next.
    await t.db.update(sandboxCreationOperations).set({ state: "resolved" });
    await t.db.update(environmentLeases).set({ status: "expired" }).where(eq(environmentLeases.companyId, t.companyId));
    await t.close();
  }, 180_000);
  const fixture = nativeRestartFixture();
  const store = objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  warmRetirementSaveWait.delaysMs = [100];
  // While the newest turn is only in that sandbox, a start waits for it for minutes. Here for seconds.
  Object.assign(onlyCopyWait, { ms: 3_000, everyMs: 1_000 });
  afterAll(() => { warmRetirementSaveWait.delaysMs = delaysMs; Object.assign(onlyCopyWait, wait); });
  beforeEach(async () => { if (boxSupported) t = await refusingSandboxTask(fixture); });

  /** The server's own cleanup, registered as index.ts does it. From here on nobody calls it: it sets its own clock. */
  async function onDuty() {
    const work = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: () => undefined });
    await registerEnvironmentCleanupWork(t.db, work, { canRun: () => true, minimumSpacingMs: 1_000,
      sweepPending: async backoffMs => { await t.heartbeat.sweepPendingCleanupLeases({ backoffMs }); } }).ready;
    offDuty = async () => { offDuty = undefined; await work.stop(); };
  }
  /** The cleanup at this moment, with every pause of an earlier try over. Only to get to where a case begins. */
  const cleanUp = async () => { for (let pass = 0; pass < 3; pass++) {
    await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
  } };
  const leasesOf = async (box: string) => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.providerLeaseId, box)))
    .sort((a, b) => a.createdAt.getTime() - b.createdAt.getTime());
  const lastLease = async (box: string) => (await leasesOf(box)).at(-1)!;
  const write = (id: string, path: string, value: unknown) => t.db.update(environmentLeases)
    .set({ metadata: sql`jsonb_set(${environmentLeases.metadata}, ${path}::text[], ${JSON.stringify(value)}::jsonb)` }).where(eq(environmentLeases.id, id));
  /** So much time goes by at once, and the server sets its clock again. */
  async function minutesLater(minutes: number) {
    await advanceStoredTimeBesideWork(t.db, minutes * MINUTE);
    await t.db.transaction(tx => notifyDeliveryWork(tx, DELIVERY_QUEUES.environmentCleanup));
  }
  const finished = (runs: Awaited<ReturnType<typeof t.runs>>) => runs.filter(run => run.status !== "scheduled_retry").at(-1)!;
  /** The last run, once none is still to be done: where servers share their work, a run can be waiting to be taken when the others are done. */
  const ended = async () => {
    await expect.poll(async () => (await t.drain()).filter(run => ["queued", "running"].includes(run.status)).length, { timeout: 180_000 }).toBe(0);
    return finished(await t.runs());
  };
  const say = async (words: string) => { await t.say(words); return ended(); };
  const nextTry = async () => {
    // A scheduled run can still be waiting on cleanup when the first dispatch pass reads it.
    // Wait for that very run to leave the queue, never promote its successor in its place.
    const pending = (await t.runs()).find(run => run.status === "scheduled_retry");
    if (pending) await expect.poll(async () => {
      if ((await t.runs()).find(run => run.id === pending.id)?.status !== "scheduled_retry") return true;
      const pass = await t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 60 * MINUTE));
      return pass.runIds.includes(pending.id);
    }, { timeout: 30_000, message: "the scheduled start is dispatched" }).toBe(true);
    return ended();
  };
  /** Set the real retry's due time, independently of the cleanup clock. */
  async function retryIn(ms: number) {
    const retry = (await t.runs()).find(run => run.status === "scheduled_retry");
    expect(retry, "a retry is waiting").toBeDefined();
    await t.db.update(heartbeatRuns).set({ scheduledRetryAt: new Date(Date.now() + ms) }).where(eq(heartbeatRuns.id, retry!.id));
  }
  /** The replies that are saved on the task, each with its run. */
  const replies = async () => (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))).filter(row => row.authorType === "agent")
    .sort((a, b) => a.createdAt.getTime() - b.createdAt.getTime()).map(row => row.createdByRunId);
  const calls = (box: string) => t.cleanup.filter(call => call.providerLeaseId === box).map(call => call.method);
  const gone = (box: string, message: string, timeout = 60_000) => expect.poll(() => t.running.has(box), { timeout, message }).toBe(false);

  /** The company's own page, as its owner has it open. */
  function page() {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId],
      memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }] } as never; next(); });
    app.use("/api/companies", companyRoutes(t.db));
    app.use(errorHandler);
    const path = `/api/companies/${t.companyId}`;
    const answer = async (sent: request.Test) => { const { status, body } = await sent; expect(status, JSON.stringify(body)).toBe(200); return body as { verifiedStopped: boolean }; };
    return { emergencyStop: async () => { paused = true; return (await answer(request(app).post(`${path}/emergency-stop`).send({ reason: "Stop everything" }))).verifiedStopped; },
      verified: async () => (await answer(request(app).get(`${path}/stop-status`))).verifiedStopped,
      resume: async () => { paused = false; await answer(request(app).post(`${path}/emergency-resume`).send({})); } };
  }

  async function answered(words: string) {
    const run = await say(words);
    expect(run.status, run.error ?? words).toBe("succeeded");
    return run;
  }
  const saved = () => expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status), { timeout: 20_000 }).toContain("current");
  /** One answered and saved turn. Its warm time is over and the server has stopped the sandbox, with the provider's word for it. */
  async function asleep() {
    const first = await answered("Check March.");
    await saved();
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    const box = [...t.boxes.keys()][0]!;
    await t.db.update(environmentLeases).set({ lastUsedAt: new Date(Date.now() - 30 * 60 * MINUTE) }).where(eq(environmentLeases.providerLeaseId, box));
    await cleanUp();
    expect([...t.running]).toEqual([]);
    expect(await lastLease(box)).toMatchObject({ status: "released", metadata: { remoteExecutionTermination: { state: "stopped" } } });
    t.cleanup.length = 0;
    await onDuty();
    return { first, box };
  }

  const stoppedAndThere = async (box: string) => {
    await expect.poll(async () => (await lastLease(box)).status, { timeout: 10_000 }).toBe("released");
    expect(t.boxes.has(box), "with its disk").toBe(true);
    expect(new Set(calls(box)), "nobody asks for its end").toEqual(new Set(["environmentStopLease"]));
    expect(await lastLease(box)).toMatchObject({ status: "released", metadata: { remoteExecutionTermination: { state: "stopped" } } });
    expect((await lastLease(box)).metadata).not.toHaveProperty(NOTE);
  };

  boxIt.each([
    ["the provider lets nobody in", "started", () => { t.provider.resume = denied; }],
    ["the provider's own look at it is refused with 429", "started", () => { t.provider.resume = tooMany; }],
    ["it comes, and the start can't write that down", "started", () => t.db.execute(sql.raw(`create or replace function no_new_lease() returns trigger language plpgsql as $$ begin raise exception 'no new lease'; end $$;
      create trigger no_new_lease before insert on environment_leases for each row when (new.status = 'active') execute function no_new_lease()`))],
    ["the provider refuses before it has started it", "asleep", () => { t.provider.resume = () => "refused"; t.provider.create = () => true; }],
  ] as const)("is not called stopped by an Emergency Stop before it is, and is stopped soon after: %s", async (_how, is, wakes) => {
    const { box } = await asleep();
    await wakes();
    expect((await say(WORDS)).status).toBe("failed");
    expect([...t.running], "it runs, and nobody works in it").toEqual(is === "started" ? [box] : []);
    const company = page(), verified = await company.emergencyStop();
    if (is === "started") expect.soft(verified, "while it runs").toBe(false);
    // Nobody calls the cleanup.
    await expect.poll(async () => [t.running.size, await company.verified()], { timeout: 60_000, message: "off, and called stopped" }).toEqual([0, true]);
    if (is === "started") await stoppedAndThere(box);
  }, 240_000);

  boxIt.each([["is refused then", false], ["comes all the same", true]] as const)("is not called stopped, nor stopped, while a start is still waking it, and is stopped soon after when the wake %s", async (_how, comes) => {
    const { box } = await asleep();
    let reached: () => void = () => undefined, goOn: () => void = () => undefined;
    const waking = new Promise<void>(resolve => { reached = resolve; }), held = new Promise<void>(resolve => { goOn = resolve; });
    t.provider.before = async (method, id) => { if (method === "environmentResumeLease") { t.running.add(id!); reached(); await held; } };
    if (!comes) t.provider.resume = denied;
    await t.say(WORDS);
    const start = t.drain();
    await waking;
    const company = page();
    expect.soft(await company.emergencyStop(), "while it wakes").toBe(false);
    await cleanUp();
    expect(calls(box), "a stop now would come before the wake").toEqual([]);
    expect.soft(await company.verified(), "while it wakes").toBe(false);
    goOn();
    await start;
    await expect.poll(async () => [t.running.size, await company.verified()], { timeout: 60_000, message: "off, and called stopped" }).toEqual([0, true]);
  }, 240_000);

  boxIt("is not called stopped, and is stopped, when the server that was waking it is gone", async () => {
    const { box } = await asleep(), other = await t.otherServer();
    let reached: () => void = () => undefined;
    const waking = new Promise<void>(resolve => { reached = resolve; });
    t.provider.before = async (method, id) => { if (method === "environmentResumeLease") { t.running.add(id!); reached(); await new Promise(() => undefined); } };
    await t.say(WORDS, {}, (...wake) => { void other.wakeup(...wake).catch(() => undefined); return Promise.resolve(); });
    await waking;
    const ended = new Promise(resolve => other.child.once("exit", resolve));
    other.child.kill("SIGKILL");
    await ended;
    t.provider.before = undefined;
    // This server finds that run without an owner.
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    expect((await t.runs()).filter(run => run.status === "running")).toEqual([]);
    const company = page();
    expect.soft(await company.emergencyStop(), "while it runs").toBe(false);
    await minutesLater(3);
    await gone(box, "no sandbox costs money");
    await expect.poll(company.verified, { timeout: 10_000 }).toBe(true);
    await stoppedAndThere(box);
  }, 240_000);

  boxIt("still counts the failed wake when Emergency Stop comes after a three-day outage", async () => {
    const { box } = await asleep();
    await offDuty?.();
    t.provider.resume = denied;
    expect((await say(WORDS)).status).toBe("failed");
    await minutesLater(3 * 24 * 60);
    const company = page();
    expect(await company.emergencyStop(), "the old receipt no longer proves a stop").toBe(false);
    await onDuty();
    await gone(box, "cleanup resumes after the outage");
    await stoppedAndThere(box);
    expect(await company.verified()).toBe(true);
  }, 240_000);

  boxIt("stays counted while its provider refuses each stop", async () => {
    const { box } = await asleep();
    t.provider.resume = denied;
    await say(WORDS);
    t.provider.refuseStop = true;
    const company = page();
    await company.emergencyStop();
    await minutesLater(1);
    await expect.poll(() => calls(box).length, { timeout: 30_000 }).toBeGreaterThan(0);
    await expect.poll(async () => (await lastLease(box)).status, { timeout: 10_000 }).toBe("released");
    expect(await company.verified(), "while it runs").toBe(false);
    t.provider.refuseStop = false;
    await minutesLater(5);
    await gone(box, "no sandbox costs money");
    await expect.poll(company.verified, { timeout: 10_000 }).toBe(true);
  }, 240_000);

  boxIt("waits for the next try, which goes on in it with the same conversation, and is an ordinary sandbox again", async () => {
    const { first, box } = await asleep();
    // A provider can hand back all it gets with the lease.
    t.provider.handsBack = true;
    t.provider.resume = denied;
    await say(WORDS);
    await cleanUp();
    expect([...t.running]).toEqual([box]);
    t.provider.resume = undefined;
    const last = await nextTry();
    expect(last.status, last.error ?? "").toBe("succeeded");
    expect(last.nativeSessionId).toBe(first.nativeSessionId);
    expect((await t.turns()).map(turn => turn.before), "once, and it knows the turn before").toEqual([0, 1]);
    expect(await replies()).toEqual([first.id, last.id]);
    expect([...t.boxes.keys()]).toEqual([box]);
    expect((await leasesOf(box)).map(lease => lease.metadata?.[NOTE]), "nothing is owed any more").toEqual([undefined, undefined]);
    await cleanUp();
    expect(calls(box), "nobody stopped it").toEqual([]);
    expect(await nextEnvironmentCleanupAt(t.db), "it has its whole ten minutes").toBeGreaterThan(Date.now() + 8 * MINUTE);
  }, 240_000);

  boxIt.each([["the same start fails three times", denied, 3], ["the new sandbox is refused as well", (): "broken" => "broken", 1]] as const)(
    "is stopped with its disk five minutes after the first start that failed, and the next message finds it: %s", async (_what, answer, starts) => {
      const { first, box } = await asleep();
      t.provider.resume = answer;
      if (starts === 1) t.provider.create = () => true;
      let stopAt: number | null = null;
      for (let n = 1; n <= starts; n++) {
        // The last one comes shortly before that time. After it nothing happens any more, and nobody calls the cleanup.
        if (n === starts) t.provider.before = async method => { if (method === "environmentResumeLease") await advanceStoredTimeBesideWork(t.db, 5 * MINUTE - 5_000); };
        const began = Date.now();
        expect((n === 1 ? await say(WORDS) : await nextTry()).status).toBe("failed");
        if (n === starts) break;
        const next = await nextEnvironmentCleanupAt(t.db) ?? 0;
        if (n === 1) {
          expect.soft(next, "in five minutes").toBeGreaterThanOrEqual(began + 5 * MINUTE);
          expect.soft(next, "in five minutes").toBeLessThanOrEqual(Date.now() + 5 * MINUTE);
        } else expect.soft(next, "a later one doesn't put it off").toBe(stopAt);
        stopAt = next;
      }
      expect([...t.running], "not at once").toEqual([box]);
      await gone(box, "no sandbox costs money");
      await stoppedAndThere(box);
      t.provider.resume = t.provider.create = t.provider.before = undefined;
      await say("And May?");
      // A message joins a retry that is waiting.
      const last = await nextTry();
      expect(last).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
      expect(await replies()).toEqual([first.id, last.id]);
      expect([...t.boxes.keys()]).toEqual([box]);
    }, 240_000);

  boxIt("leaves a slow wake up for a later retry due in 79 seconds, but not past half an hour", async () => {
    const { box } = await asleep();
    await offDuty?.();
    t.provider.before = async method => {
      if (method === "environmentResumeLease") await advanceStoredTimeBesideWork(t.db, 330_000);
    };
    t.provider.resume = denied;
    expect((await say(WORDS)).status).toBe("failed");
    await advanceStoredTimeBesideWork(t.db, 31_000);
    await retryIn(79_000);
    await cleanUp();
    expect(calls(box), "the retry can find it running").toEqual([]);
    await advanceStoredTimeBesideWork(t.db, 25 * MINUTE);
    await retryIn(79_000);
    await onDuty();
    await gone(box, "a later retry cannot postpone the stop forever");
    await stoppedAndThere(box);
  }, 240_000);

  boxIt.each(["cannot stop", "refuses the stop"] as const)(
    "gives a sandbox with no earlier receipt back to its task when the provider %s", async how => {
      const { first, box } = await asleep();
      await offDuty?.();
      await t.db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} - 'remoteExecutionTermination' - 'sandboxStopAndRetainReceipt'` })
        .where(eq(environmentLeases.providerLeaseId, box));
      t.provider.resume = denied;
      expect((await say(WORDS)).status).toBe("failed");
      t.provider.cannotStop = how === "cannot stop";
      t.provider.refuseStop = !t.provider.cannotStop;
      await retryIn(45 * MINUTE);
      await minutesLater(6);
      await cleanUp();
      expect(calls(box)).toEqual(t.provider.cannotStop ? [] : ["environmentStopLease"]);
      expect(await lastLease(box)).toMatchObject({ status: "released", metadata: { [NOTE]: { stops: t.provider.cannotStop ? 0 : 1 } } });
      expect((await lastLease(box)).metadata).not.toHaveProperty("remoteExecutionTermination");
      expect(await page().verified()).toBe(false);
      t.provider.resume = undefined;
      const last = await nextTry();
      expect(last).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
      expect(await replies()).toEqual([first.id, last.id]);
      expect([...t.boxes.keys()]).toEqual([box]);
      expect((await leasesOf(box)).filter(lease => lease.metadata?.[NOTE])).toEqual([]);
    }, 240_000);

  boxIt("dispatches independent stops and ordinary cleanup while two failed wakes have no stop answer", async () => {
    const { box } = await asleep();
    await offDuty?.();
    t.provider.resume = denied;
    await say(WORDS);
    await retryIn(45 * MINUTE);
    // The provider has lost a second woken sandbox and an ordinary warm one. Each call must reach it in this pass.
    const row = await lastLease(box), second = randomUUID(), warm = randomUUID();
    const { remoteExecutionTermination, sandboxStopAndRetainReceipt, [NOTE]: note, ...metadata } = row.metadata!;
    await t.db.insert(environmentLeases).values([
      { ...row, id: randomUUID(), providerLeaseId: second, metadata: { ...metadata, [NOTE]: note } },
      { ...row, id: randomUUID(), providerLeaseId: warm, status: "retained", releasedAt: null,
        lastUsedAt: new Date(Date.now() - 30 * 60 * MINUTE), metadata },
    ]);
    await minutesLater(6);
    let release!: () => void;
    const held = new Promise<void>(resolve => { release = resolve; });
    const asked = new Set<string>();
    t.provider.before = async (method, id) => {
      if (method !== "environmentStopLease") return;
      asked.add(id!);
      if (id !== warm) await held;
    };
    const sweep = t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    try {
      await expect.poll(() => [...asked].sort(), { timeout: 15_000 }).toEqual([box, second, warm].sort());
      await expect.poll(async () => (await lastLease(warm)).status, { timeout: 10_000 }).toBe("released");
      expect(t.running.has(box)).toBe(true);
    } finally { release(); await sweep; }
    await stoppedAndThere(box);
  }, 240_000);

  boxIt("stops a replaced sandbox with held files, leaving its disk until the hold ends", async () => {
    const { first, box } = await asleep();
    const old = await lastLease(box), workspaceId = old.executionWorkspaceId!;
    await t.db.update(executionWorkspaces).set({ metadata: sql`${executionWorkspaces.metadata}
      || ${JSON.stringify({ remoteWorkspaceAbandonedEpochs: [{ schema: REMOTE_WORKSPACE_ABANDONED_EPOCH_SCHEMA, epoch: 0,
        runId: first.id, abandonedAt: new Date().toISOString(), location: { environmentId: t.environmentId, leaseId: old.id,
          providerLeaseId: box, remoteCwd: "/workspace" } }] })}::jsonb` }).where(eq(executionWorkspaces.id, workspaceId));
    t.provider.resume = id => id === box ? "broken" : undefined;
    const last = await answered(WORDS);
    expect(await replies()).toEqual([first.id, last.id]);
    expect(t.running.size).toBe(2);
    expect((await lastLease(box)).metadata).toHaveProperty("reusableSandboxKeptAfterReplacement");
    await minutesLater(6);
    await gone(box, "the held disk is not a reason to keep running");
    await stoppedAndThere(box);
    await cleanUp();
    expect(t.boxes.has(box)).toBe(true);
    expect(await releaseAbandonedWorkspaceFiles(t.db, { companyId: t.companyId, workspaceId, epoch: 0,
      reason: "recovered", actorType: "system", actorId: "test" })).toBe(true);
    await cleanUp();
    expect(calls(box)).toContain("environmentDestroyLease");
  }, 240_000);

  boxIt("waits for an unreplaced sandbox's stop beyond the ordinary settle window and answers once in it", async () => {
    const { box, first } = await asleep();
    await offDuty?.();
    t.provider.resume = denied;
    const failed = await say(WORDS);
    await retryIn(45 * MINUTE);
    await minutesLater(6);
    // A newer allocation that is already gone is not a replacement, nor is this stop the newest lease's 65 s arbitration.
    const old = await lastLease(box);
    const newer = { ...old, id: randomUUID(), providerLeaseId: randomUUID(), heartbeatRunId: failed.id,
      status: "expired", acquiredAt: new Date(), releasedAt: new Date() };
    await t.db.insert(environmentLeases).values({ ...newer, metadata: { agentId: t.agentId,
      remoteExecutionTermination: remoteTerminationReceipt(newer, { providerLeaseId: newer.providerLeaseId, state: "destroyed" }) } });
    t.provider.resume = undefined;
    let release!: () => void;
    const held = new Promise<void>(resolve => { release = resolve; });
    t.provider.stop = () => held;
    const sweep = t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    let last;
    try {
      await expect.poll(() => calls(box), { timeout: 15_000 }).toEqual(["environmentStopLease"]);
      await t.say("And May?");
      const retry = nextTry();
      try {
        await expect.poll(async () => (await t.runs()).at(-1)?.status, { timeout: 20_000 }).toBe("running");
        // test-budget:allow-sleep: the provider must still be holding the stop beyond the ordinary 20 s selection deadline.
        const beyond = Date.now() + 25_000;
        await expect.poll(() => Date.now(), { timeout: 35_000 }).toBeGreaterThan(beyond);
        expect.soft(t.boxes.size, "no other sandbox acquired while the stop is pending").toBe(1);
      } finally { release(); last = await retry; }
    } finally { release(); await sweep; }
    expect(last, last.errorCode ?? last.error ?? "the waiting retry").toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect(await t.heard("And May?")).toBe(1);
    expect(await replies()).toEqual([first.id, last.id]);
    expect([...t.boxes.keys()]).toEqual([box]);
    expect([...t.running]).toEqual([box]);
  }, 240_000);

  boxIt("is stopped as well when its provider never gave a word for an earlier stop", async () => {
    const { box } = await asleep();
    await t.db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} - 'remoteExecutionTermination' - 'sandboxStopAndRetainReceipt'` }).where(eq(environmentLeases.providerLeaseId, box));
    t.provider.resume = denied;
    await say(WORDS);
    expect([...t.running]).toEqual([box]);
    await retryIn(45 * MINUTE);
    await minutesLater(6);
    await gone(box, "no sandbox costs money");
    await stoppedAndThere(box);
  }, 240_000);

  boxIt.each([["it is still warm from the first task, and its time is over", false], ["a failed start of the first task has woken it, and its stop is due", true]] as const)(
    "is left alone while another task of its folder starts in it on another server: %s", async (_when, woken) => {
      const { box } = await asleep(), [task] = await t.db.select().from(issues).where(eq(issues.id, t.issueId)), other = randomUUID();
      t.provider.resume = woken ? denied : undefined;
      await say(WORDS);
      for (const run of await t.runs()) if (run.status === "scheduled_retry") await t.heartbeat.cancelRun(run.id, "Stopped", { expectedStatus: "scheduled_retry" });
      t.provider.resume = woken ? denied : undefined;
      await t.drain();
      t.provider.resume = undefined;
      if (!woken) await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
      expect([...t.running]).toEqual([box]);
      await t.db.insert(issues).values({ id: other, companyId: t.companyId, title: "Another matter", status: "in_progress", priority: "medium", assigneeAgentId: t.agentId,
        responsibleUserId: t.owner, createdByUserId: t.owner, projectId: task!.projectId, executionWorkspaceId: task!.executionWorkspaceId,
        executionWorkspacePreference: "reuse_existing", executionWorkspaceSettings: task!.executionWorkspaceSettings });
      const server = await t.otherServer();
      let during: string[] | undefined;
      t.provider.before = async (method, id) => {
        if (method !== "environmentResumeLease" || id !== box || during) return;
        await t.db.update(environmentLeases).set({ lastUsedAt: new Date(Date.now() - 60 * MINUTE) }).where(eq(environmentLeases.id, (await lastLease(box)).id));
        const lease = await lastLease(box);
        if (woken) {
          await write(lease.id, `{${NOTE},since}`, new Date(Date.now() - 60 * MINUTE).toISOString());
          await write(lease.id, `{${NOTE},notBefore}`, Date.now() - MINUTE);
        } else await write(lease.id, "{warmExpiryRecheckAt}", Date.now() - MINUTE);
        await cleanUp();
        during = calls(box);
      };
      t.workOn(other);
      await t.say("Another matter.", {}, server.wakeup);
      const last = finished(await t.runs());
      expect(during, "asked while the other start is under way").toEqual([]);
      expect(last.status, last.error ?? "").toBe("succeeded");
      expect(await t.heard("Another matter."), "answered once").toBe(1);
      const answers = await t.db.select().from(issueComments).where(eq(issueComments.issueId, other));
      expect(answers.filter(row => row.authorType === "agent").map(row => row.createdByRunId)).toEqual([last.id]);
      expect([...t.running], "in this very sandbox").toEqual([box]);
      expect((await leasesOf(box)).filter(lease => lease.metadata?.[NOTE])).toEqual([]);
    }, 240_000);

  /** Its newest turn is in it alone, its session couldn't be ended, and it is stopped. A start may replace it after ten minutes. */
  async function onlyCopyAsleep() {
    await answered("Check March.");
    await saved();
    const box = [...t.boxes.keys()][0]!;
    let refused = 0;
    t.provider.refuse = ({ providerLeaseId, direction, to }) => providerLeaseId === box && direction === "out" && to.includes("/failover-backups/") && ++refused > 0;
    await answered("Check May.");
    await expect.poll(() => refused, { timeout: 15_000 }).toBeGreaterThan(0);
    warmIdleCloseRetryTiming.retryMs = 10 * MINUTE;
    await t.say(WORDS, { refreshTools: true });
    expect((await t.drain())[2]!).toMatchObject({ status: "failed", resultJson: { failureCause: "native_predecessor_retirement_unproven" } });
    const { id } = await lastLease(box);
    await write(id, "{warmCloseOwed,since}", new Date(Date.now() - WARM_CLOSE_HOLD_MS).toISOString());
    await cleanUp();
    expect([...t.running]).toEqual([]);
    t.cleanup.length = 0;
    await onDuty();
    await expect.poll(async () => (await t.runs()).some(run => run.status === "scheduled_retry"),
      { timeout: 30_000, message: "the retirement failure has a scheduled start" }).toBe(true);
    return { box, savesUntil: async (at: number) => write(id, "{replaceBeforeReuse,recordedAt}", new Date(at - 2 * WARM_CLOSE_HOLD_MS).toISOString()) };
  }

  boxIt.each([["is refused", "broken"], ["answers nothing", "unknown"], ["takes too long", "timeout"]] as const)(
    "is not stopped before the old session's time to save is over, and then it is, with the only copy of a turn: the wake %s", async (_how, answer) => {
      const { box, savesUntil } = await onlyCopyAsleep(), end = Date.now() + 9 * MINUTE;
      await savesUntil(end);
      t.provider.resume = () => answer;
      expect(await nextTry(), "the start waits for that save").toMatchObject({ status: "failed", errorCode: "reusable_sandbox_resume_failed" });
      expect([...t.running], "it runs, and nobody works in it").toEqual([box]);
      expect.soft(await nextEnvironmentCleanupAt(t.db) ?? 0).toBeGreaterThanOrEqual(end);
      await retryIn(45 * MINUTE);
      // Its five minutes for the retry are over before that.
      await minutesLater(6);
      await cleanUp();
      expect([...t.running]).toEqual([box]);
      await minutesLater(4);
      await gone(box, "no sandbox costs money");
      await stoppedAndThere(box);
    }, 240_000);

  boxIt.each([["is refused", "broken"], ["answers nothing", "unknown"], ["says expired", "expired"]] as const)(
    "is stopped and keeps the only copy of a turn when the message goes on in another one, and no later message waits for that stop: the wake %s", async (_how, answer) => {
      const { box, savesUntil } = await onlyCopyAsleep(), end = Date.now() + 8_000;
      await savesUntil(end);
      t.provider.before = async (method, id) => {
        // test-budget:allow-sleep: the start has read that hour before the wake, so it really has to pass while the wake is under way.
        if (method === "environmentResumeLease" && id === box) { t.running.add(box); await expect.poll(() => Date.now(), { timeout: 15_000 }).toBeGreaterThan(end); }
      };
      t.provider.resume = id => id === box ? answer : undefined;
      const before = await replies(), last = await nextTry();
      expect(last.status, last.error ?? "").toBe("succeeded");
      expect(await t.heard(WORDS), "answered once").toBe(1);
      expect(await replies()).toEqual([...before, last.id]);
      expect(t.running.size, "it runs, and nobody works in it").toBe(2);
      let stopping = false, letStop: () => void = () => undefined;
      t.provider.stop = () => new Promise<void>(resolve => { stopping = true; letStop = resolve; });
      await minutesLater(6);
      await expect.poll(() => stopping, { timeout: 30_000, message: "it is being stopped" }).toBe(true);
      const asked = Date.now(), next = await answered("Check June as well.");
      // A start waits up to twenty seconds for the stop of a sandbox that it can go on in.
      expect(next.finishedAt!.getTime() - asked, "it didn't wait for that").toBeLessThan(20_000);
      expect(next.nativeSessionId, "one conversation").toBe(last.nativeSessionId);
      expect(await replies()).toEqual([...before, last.id, next.id]);
      expect(t.running.has(box), "the stop is still under way").toBe(true);
      letStop();
      await gone(box, "one sandbox costs money");
      expect(t.running.size).toBe(1);
      await stoppedAndThere(box);
    }, 240_000);

  boxIt("is stopped with its disk as well when it was never stopped before, and the message goes on in another one because its save can't be read then", async () => {
    const first = await answered("Check March."), box = [...t.boxes.keys()][0]!;
    await saved();
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    expect((await lastLease(box)).status).toBe("retained");
    await onDuty();
    t.provider.resume = id => id === box ? "broken" : undefined;
    // Until the new one is there, the storage lets nobody read that save.
    store.refuse = (method, path) => method !== "PUT" && path.includes("native-harness-backups") && t.boxes.size < 2 ? 403 : false;
    const last = await say(WORDS);
    store.refuse = undefined;
    expect(last.status, last.error ?? "").toBe("succeeded");
    expect(last.nativeSessionId, "one conversation").toBe(first.nativeSessionId);
    expect(await replies()).toEqual([first.id, last.id]);
    expect([...t.boxes.keys()].length).toBe(2);
    // The cleanup sees first that it may not remove it, and stops it at its next turn, five minutes later.
    await minutesLater(6);
    await expect.poll(async () => (await lastLease(box)).failureReason, { timeout: 30_000 }).toBe("sandbox_stop_pending");
    await minutesLater(6);
    await gone(box, "one sandbox costs money");
    await stoppedAndThere(box);
  }, 240_000);
});
