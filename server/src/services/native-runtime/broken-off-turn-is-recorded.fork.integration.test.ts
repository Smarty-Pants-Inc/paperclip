// Fork: a turn that breaks off (a Stop, a newer commit under review, a lost line) is in no save. Its conversation is on the disk
// of its sandbox alone. The step that rescues the files stores it too, as a record: nothing goes on from it by itself. Real
// queue, worker, PostgreSQL, object store, executor and Runner; the sandbox provider and the model are stand-ins.
import { createHash, randomUUID } from "node:crypto";
import { mkdtemp, readdir, readFile, rename, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, asc, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, vi } from "vitest";
import { agents, agentWakeupRequests, environmentLeases, executionWorkspaces, heartbeatRunEvents, heartbeatRuns, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { inParts } from "../../__tests__/helpers/test-parts.fork.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { serverWorksUntil } from "../../__tests__/helpers/server-background-work.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { BROKEN_OFF_KEY, brokenOffTurnLimit, owesBrokenOffRecord, readBrokenOffTurn } from "./broken-off-turn.fork.js";
import { stopWarmSandboxesPastWindow } from "../warm-sandbox-expiry.js";
import { registerNativeCancellationDelivery } from "./native-cancellation-delivery.js";
import { brokenOffTurnPass, takeBrokenOffTurn } from "./broken-off-turn-work.fork.js";
import { releasableRetainedOrphanCondition, RETAINED_ORPHAN_RELEASED_REASON, settleRetainedOrphanSandbox } from "../environment-retained-orphan-settlement.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY } from "../reusable-sandbox-kept-marker.js";
import { onlyCopyWait } from "../reusable-sandbox-resume-replacement.js";
import { nativeHarnessBackupExpirationService } from "./native-harness-backup-expiration.js";
import { durableNativeHarnessStorage } from "./native-harness-backup-storage.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";
import { LAST_SAVED_TURN_KEY } from "./last-saved-turn-pin.fork.js";
import { resetBacklogContinuationPacingForTests } from "../fresh-continuation-fallback.js";

// A server waits seven minutes for a Runner that went away. Every case here takes one away, and the clean-up of the next waits for all of them.
vi.mock("./native-runner-recovery-contract.js", async original => ({ ...await original<typeof import("./native-runner-recovery-contract.js")>(), REMOTE_RUNNER_RECONNECT_GRACE_MS: 10_000 }));

const CUT = "Check April too.", HALF = "Halfway through.", NEXT = "Only April, please.", RECORD = "broken_off";

describeEmbeddedPostgres("the conversation of a turn that broke off", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = inParts(boxSupported ? realProcessIt : realProcessIt.skip, 2);
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;

  /** With BROKEN_OFF_SHARED_WORK=1 every case runs as on servers that share their work. The variable of the product itself would hold up the first turn. */
  async function onTask(body: () => Promise<void>) {
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    Object.assign(brokenOffTurnPass, { quietMs: 0, rescueMs: 0, busyMs: 1_000, ownSandboxMs: 12 * 24 * 60 * 60_000 });
    Object.assign(brokenOffTurnLimit, { maxBytes: 4 * 1024 ** 3 });
    resetBacklogContinuationPacingForTests(t.db);
    // As index.ts: on servers that share their work, this carries out a person's Stop of a running turn.
    const stops = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: () => undefined });
    await registerNativeCancellationDelivery(t.db, stops, { personStopRunCancellation: t.heartbeat }).ready;
    if (process.env.BROKEN_OFF_SHARED_WORK) process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true";
    try { await body(); }
    finally {
      if (process.env.BROKEN_OFF_SHARED_WORK) delete process.env.PAPERCLIP_CROSS_PROCESS_WORK;
      await Promise.race([stops.stop(), new Promise(resolve => setTimeout(resolve, 10_000))]);
      t.provider.outage = false;
      // A turn that nobody ended must not hold the clean-up, or a failure would only show as a time limit.
      for (const box of t.boxes.values()) { box.halt(); box.cut(); }
      await t.db.update(agents).set({ status: "paused" }).where(eq(agents.id, t.agentId));
      await Promise.race([t.close(), new Promise(resolve => setTimeout(resolve, 60_000))]);
    }
  }

  /** The board's own Stop route, as the signed-in person. */
  const personStops = (runId: string) => {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: false } as never;
      next();
    });
    app.use("/api", agentRoutes(t.db, { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    return request(app).post(`/api/heartbeat-runs/${runId}/cancel`).send({}).then(response => expect(response.status, response.text).toBeLessThan(300));
  };
  /** As app.ts stops a review that a newer commit overtook. */
  const reviewIsOvertaken = (runId: string) => t.heartbeat.cancelRun(runId, "A replacement GitHub review is queued for the current head",
    { errorCode: "github_review_superseded", expectedStatus: "running", suppressImmediateRecovery: true });

  /** The server's background work, with the pass that index.ts registers for stopped runs besides. */
  async function serverWorks(done: () => Promise<boolean>, ms: number, skipMs?: number) {
    const work = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: () => undefined });
    await t.heartbeat.registerCancelledWorkspacePreservationWork(work, () => true).ready;
    let late!: ReturnType<typeof setTimeout>;
    // A turn that nobody ended can hold the clean-up of the work itself. The test then says what it saw, not only that time was up.
    const over = new Promise<"late">(resolve => { late = setTimeout(() => resolve("late"), ms + 20_000); });
    try { if (await Promise.race([serverWorksUntil(t, done, ms, skipMs), over]) === "late" && !await done()) throw new Error(`The server did not come to rest:\n${await seen()}`); }
    finally { clearTimeout(late); await Promise.race([work.stop(), new Promise(resolve => setTimeout(resolve, 10_000))]); }
  }

  const saves = () => t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId)).orderBy(asc(nativeHarnessBackups.createdAt));

  /** One answered and saved turn, then a second one that has begun and does not end by itself. */
  async function inItsTurn() {
    await t.say("Check March.");
    const [first] = await t.drain();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await saves()).map(row => row.status), { timeout: 15_000 }).toContain("current");
    await t.endlessNextTurn();
    void t.say(CUT).catch(() => undefined);
    await expect.poll(async () => {
      const run = (await t.runs())[1];
      return run ? (await t.db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents)
        .where(and(eq(heartbeatRunEvents.runId, run.id), eq(heartbeatRunEvents.eventType, "turn.started")))).length : 0;
    }, { timeout: 60_000 }).toBeGreaterThan(0);
    return { first: first!, cut: (await t.runs())[1]!, box: [...t.boxes.values()][0]! };
  }

  /** What the test sees when it fails: the runs, the sandboxes, the holds and the saves. */
  async function seen() {
    return [...(await t.runs()).map(run => `run ${run.id} ${run.status} ${run.errorCode ?? "-"} ${run.error ?? ""} workspace=${JSON.stringify(run.runnerProfileJson?.remoteWorkspace)} `
      + `stop=${JSON.stringify(run.resultJson?.nativeCancellation)} why=${JSON.stringify([run.contextSnapshot?.source, run.contextSnapshot?.wakeReason, run.contextSnapshot?.wakeCommentId, run.retryOfRunId, run.wakeupRequestId])} result=${JSON.stringify(run.status === "cancelled" ? run.resultJson : null)}`),
    ...(await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, t.agentId))).map(wake => `wake ${wake.id} ${wake.status} ${wake.source} ${wake.reason} run=${wake.runId} by=${wake.requestedByActorType} ${JSON.stringify(wake.payload)}`),
    ...(await t.db.select().from(environmentLeases).where(eq(environmentLeases.issueId, t.issueId))).map(lease => `lease of ${lease.heartbeatRunId} ${lease.status} ${lease.leasePolicy} box=${lease.providerLeaseId} `
      + JSON.stringify(lease.metadata?.remoteExecutionTermination ?? null)),
    ...(await t.holds()).map(hold => `hold ${hold.cause} ${hold.status} ${JSON.stringify((hold.evidence as any)?.systemRecovery ?? null)}`),
    ...(await saves()).map(row => `save of ${row.runId} ${row.status}`)].join("\n");
  }

  const end = async (how: string, runId: string, box: { halt(): void; cut(): void }) => {
    if (how === "the line to its sandbox breaks") {
      t.provider.outage = true;
      box.halt();
      box.cut();
      await expect.poll(async () => (await t.runs())[1]!.status, { timeout: 180_000, interval: 500 }).not.toBe("running");
      t.provider.outage = false;
      const at = new Date();
      t.provider.lastReboot = () => at;
      t.provider.files = () => "whole";
      return;
    }
    await (how === "a person stops it" ? personStops(runId) : reviewIsOvertaken(runId));
    // Pi ends the turn in order when a person stops it, and the run with it. The server's own Stop breaks it off.
    await expect.poll(async () => (await t.runs())[1]!.status, { timeout: 60_000 }).toBe(how === "a person stops it" ? "succeeded" : "cancelled");
  };

  const ofRun = async (runId: string) => (await saves()).filter(row => row.runId === runId && row.status !== "pending");
  const mark = async (runId: string) => (await t.runs()).find(run => run.id === runId)!.resultJson?.[BROKEN_OFF_KEY];
  const sessionFolder = async (box: { outside(path: string): string }) => {
    const path = (await readdir(box.outside("/box"), { recursive: true })).find(name => name.endsWith("runner/runner-state.json"))!;
    return box.outside(join("/box", path, "../.."));
  };
  const stopped = async (box: { runners(): number }) => {
    expect(box.runners(), "nothing runs in the sandbox").toBe(0);
    const leases = await t.db.select().from(environmentLeases).where(eq(environmentLeases.issueId, t.issueId));
    expect(leases.filter(lease => ["active", "pending_cleanup"].includes(lease.status)), await seen()).toEqual([]);
  };

  /** The record says what the sandbox had, word for word, and whose it is. */
  async function expectRecord(first: { id: string }, runId: string, live: string) {
    expect((await ofRun(runId)).map(row => row.status), await seen()).toEqual([RECORD]);
    expect((await saves()).filter(row => row.status === "current").map(row => row.runId), "no record is the copy to go on from").not.toContain(runId);
    expect((await ofRun(first.id)).length, "the last saved turn is still there").toBeGreaterThan(0);
    const target = await mkdtemp(join(tmpdir(), "read-"));
    try {
      const run = (await t.runs()).find(row => row.id === runId)!;
      const said = await readBrokenOffTurn(t.db, { companyId: t.companyId, runId, target: join(target, "r") });
      expect(said).toMatchObject({ companyId: t.companyId, agentId: t.agentId, issueId: t.issueId, runId, responsibleUserId: t.owner, sessionId: run.nativeSessionId, reason: run.errorCode });
      const [{ path, sha256 }] = said!.conversation as { path: string; sha256: string }[];
      const words = await readFile(join(target, "r", path), "utf8");
      expect(words).toBe(live);
      expect(createHash("sha256").update(words).digest("hex")).toBe(sha256);
      expect((await readdir(join(target, "r"), { recursive: true })).filter(name => name.includes("pi-home")), "its home stays out").toEqual([]);
    } finally { await rm(target, { recursive: true, force: true }); }
  }

  /** From here on this ended turn is one that broke off: it never said how it ended, and no save has it. The answer undoes that. */
  async function brokeOff(runId: string) {
    const mine = eq(nativeRunFinalizations.runId, runId), run = eq(heartbeatRuns.id, runId), [{ status }] = await t.db.select().from(heartbeatRuns).where(run) as [typeof heartbeatRuns.$inferSelect];
    await t.db.update(heartbeatRuns).set({ status: "cancelled" }).where(run);
    const [{ resultId, assessmentId, decisionId, phase }] = await t.db.select().from(nativeRunFinalizations).where(mine) as [typeof nativeRunFinalizations.$inferSelect];
    await t.db.update(nativeRunFinalizations).set({ resultId: null, assessmentId: null, decisionId: null, phase: "terminal_failure" }).where(mine);
    // Nor does its sandbox say that it was saved.
    const lease = eq(environmentLeases.heartbeatRunId, runId), [{ metadata }] = await t.db.select().from(environmentLeases).where(lease) as [typeof environmentLeases.$inferSelect];
    await t.db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} - 'nativeHarnessBackup'` }).where(lease);
    const gone = await t.db.delete(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, runId)).returning();
    return async () => {
      await t.db.update(heartbeatRuns).set({ status }).where(run);
      await t.db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({ nativeHarnessBackup: metadata?.nativeHarnessBackup })}::jsonb` }).where(lease);
      await t.db.update(nativeRunFinalizations).set({ resultId, assessmentId, decisionId, phase }).where(mine);
      await t.db.insert(nativeHarnessBackups).values(gone);
    };
  }
  const owed = (runId: string) => owesBrokenOffRecord(t.db, { companyId: t.companyId, runId });
  const take = (runId: string) => takeBrokenOffTurn(t.db, environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }), { companyId: t.companyId, runId });

  /** The turn is nearly as old as the provider keeps its disk: from then on its sandbox is opened even if the task still uses it. */
  const inItsLastDays = () => { brokenOffTurnPass.ownSandboxMs = 0; };

  /** A stopped and saved turn, in a stopped sandbox that the task would go on using. Nothing else starts in the task meanwhile. */
  async function stoppedTurn() {
    const turn = await inItsTurn();
    await t.db.update(issues).set({ status: "blocked" }).where(eq(issues.id, t.issueId));
    await end("a person stops it", turn.cut.id, turn.box);
    await t.drain();
    await expect.poll(async () => (await ofRun(turn.cut.id)).length, { timeout: 30_000 }).toBe(1);
    expect((await t.runs()).length, await seen()).toBe(2);
    // Such a sandbox is left running for the next message. The server stops it when that time is over: a day at the most.
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    await stopWarmSandboxesPastWindow(t.db, new Date(Date.now() + 25 * 60 * 60_000));
    const lease = async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, turn.cut.id)))[0]!;
    await serverWorks(async () => (await lease()).status === "released", 60_000);
    expect((await lease()).metadata?.remoteExecutionTermination, await seen()).toMatchObject({ state: "stopped" });
    expect((await t.runs()).length, await seen()).toBe(2);
    return turn;
  }

  boxIt.each(["a newer commit overtakes its review", "the line to its sandbox breaks"])("is in the store when %s", async how => {
    await onTask(async () => {
      const { first, cut, box } = await inItsTurn();
      await end(how, cut.id, box);
      const live = (await t.histories())[0]!;
      expect(live, "the sandbox has the words of the turn that is cut").toContain(CUT);
      expect(live).toContain(HALF);
      await serverWorks(async () => (await ofRun(cut.id)).length > 0, 90_000);
      await expectRecord(first, cut.id, live);
      // After a broken line the server goes on by itself in that sandbox. Nobody goes on in the other.
      if (how === "a newer commit overtakes its review") await stopped(box);
    });
  }, 420_000);

  boxIt("needs no record when a person's Stop ends it in order: that is saved, as before", async () => {
    await onTask(async () => {
      const { cut, box } = await inItsTurn();
      await end("a person stops it", cut.id, box);
      await expect.poll(async () => (await ofRun(cut.id)).map(row => row.status), { timeout: 30_000 }).toEqual(["current"]);
      await serverWorks(async () => false, 10_000);
      expect((await saves()).filter(row => row.status === RECORD), await seen()).toEqual([]);
      expect(await mark(cut.id)).toBeUndefined();
    });
  }, 420_000);

  boxIt("is recorded as well from the folder that a later start put aside", async () => {
    await onTask(async () => {
      const { first, cut, box } = await inItsTurn();
      await end("a newer commit overtakes its review", cut.id, box);
      // A later start finds the sandbox stopped: nothing of the turn runs in it any more.
      box.halt();
      box.cut();
      await expect.poll(() => box.runners(), { timeout: 30_000 }).toBe(0);
      const live = (await t.histories())[0]!, folder = await sessionFolder(box);
      await rename(folder, `${folder}.crashed-before-00000000-0000-4000-8000-000000000001`);
      await serverWorks(async () => (await ofRun(cut.id)).length > 0, 90_000);
      await expectRecord(first, cut.id, live);
    });
  }, 420_000);

  boxIt("is tried again when it did not come through, and its files are rescued all the same", async () => {
    await onTask(async () => {
      const { first, cut, box } = await inItsTurn();
      let refused = 0;
      // The conversation is refused on its way out, whatever else goes through.
      t.provider.refuse = ({ direction, from }) => direction === "out" && /sessions\/[^/]+|checkpoint/u.test(from) && ++refused > 0;
      await end("the line to its sandbox breaks", cut.id, box);
      const live = (await t.histories())[0]!;
      await serverWorks(async () => (await mark(cut.id)) !== undefined, 120_000);
      expect(refused, await seen()).toBeGreaterThan(0);
      expect(await mark(cut.id), await seen()).toMatchObject({ state: "owed", tries: 1 });
      expect(await ofRun(cut.id)).toEqual([]);
      expect([...t.boxes.values()], "the sandbox is still there").toContain(box);
      t.provider.refuse = () => false;
      inItsLastDays();
      const [run] = (await t.runs()).filter(row => row.id === cut.id);
      await t.db.update(heartbeatRuns).set({ resultJson: { ...run!.resultJson, [BROKEN_OFF_KEY]: { ...run!.resultJson![BROKEN_OFF_KEY] as object, nextAt: new Date().toISOString() } } }).where(eq(heartbeatRuns.id, cut.id));
      await serverWorks(async () => (await ofRun(cut.id)).length > 0, 90_000);
      await expectRecord(first, cut.id, live);
      expect(await mark(cut.id)).toBeUndefined();
    });
  }, 420_000);

  boxIt("is written down as nothing to take when its sandbox is gone, and never tried again", async () => {
    await onTask(async () => {
      const { cut, box } = await inItsTurn();
      await end("a newer commit overtakes its review", cut.id, box);
      const [id] = [...t.boxes.keys()];
      await box.stop();
      t.boxes.delete(id!);
      inItsLastDays();
      await serverWorks(async () => (await mark(cut.id)) !== undefined, 90_000);
      expect(await mark(cut.id), await seen()).toMatchObject({ state: "nothing_to_take", reason: "sandbox_gone" });
      expect(await ofRun(cut.id)).toEqual([]);
    });
  }, 420_000);

  boxIt("is not recorded when the conversation went on and a later save holds it", async () => {
    await onTask(async () => {
      const { first, cut } = await stoppedTurn();
      await t.say(NEXT);
      const last = (await t.drain()).at(-1)!;
      expect(last.status, await seen()).toBe("succeeded");
      expect(last.nativeSessionId, "the same conversation").toBe(first.nativeSessionId);
      await expect.poll(async () => (await saves()).filter(row => row.status === "current").map(row => row.runId), { timeout: 30_000 }).toEqual([last.id]);
      expect((await t.histories())[0]).toContain(CUT);
      await brokeOff(cut.id);
      expect(await owed(cut.id), "the later save holds it").toBe(false);
      await serverWorks(async () => false, 10_000);
      expect(await ofRun(cut.id), await seen()).toEqual([]);
      // Not because of anything else: when the conversation went back behind that turn, the later save doesn't hold it.
      await t.db.update(heartbeatRuns).set({ runnerProfileJson: { ...last.runnerProfileJson, [LAST_SAVED_TURN_KEY]: { missingRunIds: [cut.id] } } }).where(eq(heartbeatRuns.id, last.id));
      expect(await owed(cut.id), await seen()).toBe(true);
    });
  }, 420_000);

  /** Every call to the provider that opens, stops or removes a sandbox from here on. */
  function touched() {
    const calls: string[] = [], manager = t.pluginWorkerManager as unknown as { call: (plugin: string, method: string, params: any) => Promise<unknown> }, { call } = manager;
    manager.call = (plugin, method, params) => {
      if (["environmentResumeLease", "environmentStopLease", "environmentDestroyLease"].includes(method)) calls.push(method);
      return call(plugin, method, params);
    };
    return calls;
  }

  boxIt("leaves the sandbox alone that the task goes on in: a message a moment later finds it as it was", async () => {
    await onTask(async () => {
      const { first, cut } = await stoppedTurn(), undo = await brokeOff(cut.id), calls = touched();
      expect(await owed(cut.id)).toBe(true);
      const next = await take(cut.id);
      expect(next!.getTime() - Date.now(), "it looks again in hours, not minutes").toBeGreaterThan(60 * 60_000);
      expect(calls).toEqual([]);
      expect(await mark(cut.id)).toBeUndefined();
      // In its last days it is opened, but not when a start of the task may be about to take it, and not when another lease has it.
      inItsLastDays();
      const [run] = (await t.runs()).filter(row => row.id === cut.id), [lease] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, cut.id));
      const start = { ...run!, id: randomUUID(), status: "queued", finishedAt: null, wakeupRequestId: null } as typeof run;
      await t.db.insert(heartbeatRuns).values(start!);
      expect(await take(cut.id), "a start waits").toBeInstanceOf(Date);
      await t.db.update(heartbeatRuns).set({ status: "cancelled" }).where(eq(heartbeatRuns.id, start!.id));
      const other = { ...lease!, id: randomUUID(), createdAt: new Date(lease!.createdAt.getTime() - 1), status: "retained" };
      await t.db.insert(environmentLeases).values(other as never);
      expect(await take(cut.id), "another lease has it").toBeInstanceOf(Date);
      await t.db.delete(environmentLeases).where(eq(environmentLeases.id, other.id));
      await t.db.delete(heartbeatRuns).where(eq(heartbeatRuns.id, start!.id));
      expect(calls).toEqual([]);
      expect(await mark(cut.id)).toBeUndefined();
      await undo();
      await t.say(NEXT);
      const last = (await t.drain()).at(-1)!;
      expect(last.status, await seen()).toBe("succeeded");
      expect(last.nativeSessionId).toBe(first.nativeSessionId);
      expect([...t.boxes.keys()]).toHaveLength(1);
      expect((await t.turns()).at(-1)!.before, "it knows the turn that was cut").toBe(2);
    });
  }, 420_000);

  boxIt("is recorded although a new conversation went on in the same sandbox", async () => {
    await onTask(async () => {
      const { first, cut } = await stoppedTurn(), live = (await t.histories())[0]!;
      await t.say(NEXT, { forceFreshSession: true });
      const last = (await t.drain()).at(-1)!;
      expect(last.status, await seen()).toBe("succeeded");
      expect(last.nativeSessionId, "another conversation").not.toBe(first.nativeSessionId);
      expect([...t.boxes.keys()], "in the same sandbox").toHaveLength(1);
      await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
      // The server stops a sandbox that was left running for the next turn, once that time is over: a day at the most.
      await stopWarmSandboxesPastWindow(t.db, new Date(Date.now() + 25 * 60 * 60_000));
      expect(await t.db.select({ status: environmentLeases.status }).from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, last.id))).toEqual([{ status: "pending_cleanup" }]);
      await brokeOff(cut.id);
      expect(await owed(cut.id), "the save of another conversation doesn't hold it").toBe(true);
      inItsLastDays();
      await serverWorks(async () => (await ofRun(cut.id)).length > 0, 90_000);
      await expectRecord(first, cut.id, live);
    });
  }, 420_000);

  boxIt("is recorded from a sandbox that a later start gave up, and the task goes on in its new one", async () => {
    await onTask(async () => {
      const { first, cut, box } = await stoppedTurn(), live = (await t.histories())[0]!, usual = { ...onlyCopyWait };
      Object.assign(onlyCopyWait, { ms: 3_000, everyMs: 1_000 });
      try {
        await brokeOff(cut.id);
        // The sandbox is there, and it doesn't come up for the next start. That one goes on elsewhere, and the sandbox is stopped with its disk.
        t.provider.resume = () => "expired";
        t.provider.inspect = () => "active";
        await t.say(NEXT);
        expect((await t.drain()).at(-1)!.status, await seen()).toBe("succeeded");
        expect(await t.heard(NEXT)).toBe(1);
        expect([...t.boxes.keys()], await seen()).toHaveLength(2);
        const given = async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, cut.id)))[0]!;
        const marked = async () => (await given()).metadata?.[REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY];
        // The clean-up leaves a warm session five minutes for its last save, and then stops the sandbox. Here they are over at once.
        await expect.poll(async () => {
          await t.db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata} || '{"pendingCleanupRetryAfterMs":0}'::jsonb,
            '{${sql.raw(REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY)},recordedAt}', to_jsonb(${new Date(Date.now() - 6 * 60_000).toISOString()}::text))` })
            .where(and(eq(environmentLeases.heartbeatRunId, cut.id), eq(environmentLeases.status, "pending_cleanup")));
          await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
          return (await given()).status;
        }, { timeout: 60_000, interval: 1_000 }).toBe("released");
        const before = await marked();
        expect(before, await seen()).toMatchObject({ disposition: "retire" });
        expect((await given()).metadata?.remoteExecutionTermination, await seen()).toMatchObject({ state: "stopped" });
        expect(await ofRun(cut.id), "nobody could open it until now").toEqual([]);
        expect(await owed(cut.id)).toBe(true);
        const second = [...t.boxes.values()][1]!, working = second.runners(), calls = touched();
        t.provider.resume = undefined;
        t.provider.inspect = undefined;
        // What could not be opened before is due again at some later time. Here it is now.
        await t.db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} - ${BROKEN_OFF_KEY}::text` }).where(eq(heartbeatRuns.id, cut.id));
        expect(await take(cut.id), await seen()).toBeNull();
        await expectRecord(first, cut.id, live);
        expect(calls, "opened once, stopped once, not removed").toEqual(["environmentResumeLease", "environmentStopLease"]);
        expect(box.runners()).toBe(0);
        expect(await marked(), "it stays given up").toEqual(before);
        expect(second.runners(), "the task's own sandbox is left alone").toBe(working);
        await t.say("And May?");
        expect((await t.drain()).at(-1)!.status, await seen()).toBe("succeeded");
        expect(await t.heard("And May?")).toBe(1);
        expect([...t.boxes.keys()], "in the sandbox it has now").toHaveLength(2);
      } finally {
        Object.assign(onlyCopyWait, usual);
        t.provider.resume = undefined;
        t.provider.inspect = undefined;
      }
    });
  }, 420_000);

  boxIt("is not fetched when it is too large, and not tried again", async () => {
    await onTask(async () => {
      const { cut, box } = await inItsTurn();
      await end("a newer commit overtakes its review", cut.id, box);
      brokenOffTurnLimit.maxBytes = 1_000;
      const before = t.transfers.length;
      await serverWorks(async () => (await mark(cut.id)) !== undefined, 90_000);
      expect(await mark(cut.id), await seen()).toMatchObject({ state: "nothing_to_take", reason: "too_large" });
      expect(t.transfers.slice(before).filter(transfer => transfer.direction === "out" && /sessions\/|checkpoint/u.test(transfer.from)), "nothing of it was fetched").toEqual([]);
      expect(await ofRun(cut.id)).toEqual([]);
      const calls = touched();
      expect(await take(cut.id)).toBeNull();
      expect(calls).toEqual([]);
    });
  }, 420_000);

  boxIt("keeps its sandbox from removal while a record is owed, and not a moment longer", async () => {
    await onTask(async () => {
      const { cut } = await stoppedTurn();
      // The task has moved to another folder. From then on nothing goes on in this sandbox, and the server may remove it.
      const [{ id: _old, ...folder }] = await t.db.select().from(executionWorkspaces).where(eq(executionWorkspaces.sourceIssueId, t.issueId)) as [typeof executionWorkspaces.$inferSelect];
      const [other] = await t.db.insert(executionWorkspaces).values({ ...folder, name: "Another folder", metadata: {} }).returning();
      await t.db.update(issues).set({ executionWorkspaceId: other!.id }).where(eq(issues.id, t.issueId));
      const removable = () => t.db.select({ recordId: environmentLeases.id, companyId: environmentLeases.companyId, runId: environmentLeases.heartbeatRunId }).from(environmentLeases)
        .where(and(eq(environmentLeases.issueId, t.issueId), releasableRetainedOrphanCondition()));
      const [listed] = await removable();
      expect(listed, await seen()).toMatchObject({ runId: cut.id });
      await brokeOff(cut.id);
      expect(await removable(), "its turn is in no save").toEqual([]);
      // A server without an object store records nothing, so it keeps nothing for it.
      vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "local_disk");
      try { expect(await removable()).toHaveLength(1); } finally { vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "s3"); }
      expect(await removable()).toEqual([]);
      const remove = () => settleRetainedOrphanSandbox(t.db, listed as never, { now: new Date(), proof: { reason: "test" } as never });
      expect(await remove()).toEqual({ settled: false, reason: "broken_off_turn_not_recorded" });
      // Nothing could be taken: then nothing is owed.
      const result = async (value: unknown) => { await t.db.update(heartbeatRuns).set({ resultJson: value as never }).where(eq(heartbeatRuns.id, cut.id)); };
      const before = (await t.runs()).find(run => run.id === cut.id)!.resultJson;
      await result({ ...before, [BROKEN_OFF_KEY]: { state: "nothing_to_take", reason: "no_conversation" } });
      expect(await removable()).toHaveLength(1);
      // A turn older than the provider keeps its disk is owed no more either.
      await result(before);
      const { finishedAt } = (await t.runs()).find(run => run.id === cut.id)!;
      await t.db.update(heartbeatRuns).set({ finishedAt: new Date(Date.now() - 15 * 24 * 60 * 60_000) }).where(eq(heartbeatRuns.id, cut.id));
      expect(await owed(cut.id)).toBe(false);
      await t.db.update(heartbeatRuns).set({ finishedAt }).where(eq(heartbeatRuns.id, cut.id));
      expect(await removable()).toEqual([]);
      expect(await take(cut.id)).toBeNull();
      expect((await ofRun(cut.id)).map(row => row.status), await seen()).toEqual([RECORD]);
      expect(await removable(), "now it is recorded").toHaveLength(1);
      expect(await remove(), "and handed to its removal").toMatchObject({ settled: true });
      const [lease] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.id, listed!.recordId));
      expect(lease).toMatchObject({ status: "pending_cleanup", failureReason: RETAINED_ORPHAN_RELEASED_REASON });
    });
  }, 420_000);

  boxIt("leaves a sandbox alone while somebody works in it", async () => {
    await onTask(async () => {
      const { cut, box } = await stoppedTurn();
      await t.endlessNextTurn();
      void t.say(NEXT).catch(() => undefined);
      await expect.poll(() => t.heard(NEXT), { timeout: 60_000 }).toBe(1);
      await brokeOff(cut.id);
      inItsLastDays();
      expect(await owed(cut.id), await seen()).toBe(true);
      const calls = touched();
      expect(await take(cut.id), "it looks again later").toBeInstanceOf(Date);
      expect(calls, "it is neither opened nor stopped").toEqual([]);
      expect(box.runners(), "its Runner goes on").toBe(1);
      expect(await ofRun(cut.id)).toEqual([]);
    });
  }, 420_000);

  boxIt("holds nobody up: a message goes on in the same conversation while the sandbox is open for the record", async () => {
    await onTask(async () => {
      const { first, cut } = await stoppedTurn(), undo = await brokeOff(cut.id);
      inItsLastDays();
      let letGo!: () => void, reached = false;
      const gate = new Promise<void>(resolve => { letGo = resolve; });
      t.provider.refuse = async ({ direction, from }) => {
        if (direction !== "out" || reached || !/sessions\/[^/]+|checkpoint/u.test(from)) return false;
        reached = true;
        await gate;
        return false;
      };
      const taken = take(cut.id);
      await expect.poll(() => reached, { timeout: 30_000 }).toBe(true);
      // Its save arrives after all, and then the person writes. The transfer goes on for as long as it likes.
      await undo();
      await t.say(NEXT);
      const answered = t.drain();
      try { await expect.poll(() => t.heard(NEXT), { timeout: 40_000 }).toBe(1); } finally { letGo(); }
      expect(await taken, "the pass looks again later").toBeInstanceOf(Date);
      const last = (await answered).at(-1)!;
      expect(last.status, await seen()).toBe("succeeded");
      expect(last.nativeSessionId, "the same conversation").toBe(first.nativeSessionId);
      expect([...t.boxes.keys()], "in the same sandbox").toHaveLength(1);
      expect(await t.heard(NEXT)).toBe(1);
      expect((await t.turns()).at(-1)!.before, "it knows every turn before").toBe(2);
      expect((await saves()).filter(row => row.runId === cut.id && row.status === RECORD), "a save that came meanwhile needs no record").toEqual([]);
      expect(await owed(cut.id)).toBe(false);
    });
  }, 420_000);

  boxIt("lets go of the sandbox when a message comes: that is answered at once, in the same sandbox, and the turn stays owed", async () => {
    await onTask(async () => {
      const { cut, box } = await inItsTurn();
      await t.db.update(issues).set({ status: "blocked" }).where(eq(issues.id, t.issueId));
      // The conversation didn't come through when its files were rescued.
      brokenOffTurnPass.quietMs = 60 * 60_000;
      t.provider.refuse = ({ direction, from }) => direction === "out" && /sessions\/[^/]+|checkpoint/u.test(from);
      await end("a newer commit overtakes its review", cut.id, box);
      const lease = async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, cut.id)))[0]!;
      await serverWorks(async () => await mark(cut.id) !== undefined && (await lease()).status === "released", 90_000);
      const before = await mark(cut.id);
      expect(before, await seen()).toMatchObject({ state: "owed" });
      brokenOffTurnPass.quietMs = 0;
      inItsLastDays();
      let letGo!: () => void, reached = false;
      const gate = new Promise<void>(resolve => { letGo = resolve; });
      t.provider.refuse = async ({ direction, from }) => {
        if (direction !== "out" || reached || !/sessions\/[^/]+|checkpoint/u.test(from)) return false;
        reached = true;
        await gate;
        return false;
      };
      const taken = take(cut.id);
      try {
        await expect.poll(() => reached, { timeout: 30_000 }).toBe(true);
        await t.say(NEXT);
        // The pass has the sandbox of the task, so the message can't even begin before that lets go. No clock is moved on here.
        await serverWorks(async () => await t.heard(NEXT) > 0, 30_000, 0);
        expect(await t.heard(NEXT), await seen()).toBe(1);
        expect(await taken, "it looks again later").toBeInstanceOf(Date);
        expect(await mark(cut.id), "that was no failed try").toEqual(before);
        expect([...t.boxes.keys()], await seen()).toHaveLength(1);
      } finally { letGo(); }
      expect((await t.drain()).at(-1)!.status, await seen()).toBe("succeeded");
      expect((await ofRun(cut.id)).filter(row => row.status !== RECORD), "nothing half taken is kept").toEqual([]);
      expect(await mark(cut.id), "nor is it called gone").toEqual(before);
    });
  }, 420_000);

  boxIt("keeps its sandbox from removal, too, when another conversation went on in it and was saved", async () => {
    await onTask(async () => {
      const { first, cut } = await stoppedTurn(), live = (await t.histories())[0]!;
      await t.say(NEXT, { forceFreshSession: true });
      const last = (await t.drain()).at(-1)!;
      expect(last.status, await seen()).toBe("succeeded");
      expect(last.nativeSessionId, "another conversation").not.toBe(first.nativeSessionId);
      expect([...t.boxes.keys()], "in the same sandbox").toHaveLength(1);
      await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
      await stopWarmSandboxesPastWindow(t.db, new Date(Date.now() + 25 * 60 * 60_000));
      await expect.poll(async () => {
        await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
        return (await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, last.id)))[0]!.status;
      }, { timeout: 60_000, interval: 1_000 }).toBe("released");
      const [{ id: _old, ...folder }] = await t.db.select().from(executionWorkspaces).where(eq(executionWorkspaces.sourceIssueId, t.issueId)) as [typeof executionWorkspaces.$inferSelect];
      const [other] = await t.db.insert(executionWorkspaces).values({ ...folder, name: "Another folder", metadata: {} }).returning();
      await t.db.update(issues).set({ executionWorkspaceId: other!.id }).where(eq(issues.id, t.issueId));
      const removable = () => t.db.select({ recordId: environmentLeases.id, companyId: environmentLeases.companyId, runId: environmentLeases.heartbeatRunId }).from(environmentLeases)
        .where(and(eq(environmentLeases.issueId, t.issueId), releasableRetainedOrphanCondition()));
      const [listed] = await removable();
      expect(listed, "the last lease stands for the sandbox").toMatchObject({ runId: last.id });
      await brokeOff(cut.id);
      expect(await owed(cut.id)).toBe(true);
      expect(await removable(), "the turn before is in no save").toEqual([]);
      const remove = () => settleRetainedOrphanSandbox(t.db, listed as never, { now: new Date(), proof: { reason: "test" } as never });
      expect(await remove()).toEqual({ settled: false, reason: "broken_off_turn_not_recorded" });
      expect(await take(cut.id), await seen()).toBeNull();
      await expectRecord(first, cut.id, live);
      expect(await removable(), "now it is recorded").toHaveLength(1);
      expect(await remove()).toMatchObject({ settled: true });
    });
  }, 420_000);

  boxIt("is not booked as stopped when its sandbox started and nobody could stop it again", async () => {
    await onTask(async () => {
      const { cut } = await stoppedTurn();
      await brokeOff(cut.id);
      inItsLastDays();
      const lease = async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, cut.id)))[0]!;
      expect(t.running.size).toBe(0);
      // The provider starts it, says that it couldn't, and then takes no stop.
      t.provider.resume = () => "broken";
      t.provider.stop = () => Promise.reject(new Error("Boat could not be reached"));
      try { expect(await take(cut.id)).toBeInstanceOf(Date); }
      finally { t.provider.resume = undefined; t.provider.stop = undefined; }
      expect(t.running.size, "it runs, and it is paid for").toBe(1);
      expect((await lease()).metadata?.remoteExecutionTermination, await seen()).toBeUndefined();
      // No other try for the record is needed: the ordinary clean-up stops it.
      await expect.poll(async () => { await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 }); return t.running.size; }, { timeout: 30_000, interval: 1_000 }).toBe(0);
      expect(await lease(), await seen()).toMatchObject({ status: "released", metadata: { remoteExecutionTermination: { state: "stopped" } } });
      expect([...t.boxes.keys()], "with its disk").toHaveLength(1);
      expect(await owed(cut.id)).toBe(true);
    });
  }, 420_000);

  boxIt("holds up neither the start nor the stop of a server when its sandbox hangs: the next server records it", async () => {
    await onTask(async () => {
      const { first, cut } = await stoppedTurn(), live = (await t.histories())[0]!;
      await brokeOff(cut.id);
      inItsLastDays();
      let letGo!: () => void, reached = false;
      const gate = new Promise<void>(resolve => { letGo = resolve; });
      t.provider.before = async method => {
        if (method !== "environmentResumeLease") return;
        reached = true;
        await gate;
      };
      const within = (work: Promise<unknown>) => Promise.race([work.then(() => "done"), new Promise(resolve => setTimeout(() => resolve("still waiting"), 15_000))]); // test-budget:allow-sleep: waited out only when the start or the stop hangs
      // One place for all of the server's background work: a pass that hangs in it would hold up every other one, too.
      const work = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: () => undefined, maxConcurrentRuns: 1 });
      try {
        // index.ts waits for this one before the server's timers begin.
        expect(await within(t.heartbeat.registerCancelledWorkspacePreservationWork(work, () => true).ready), "the start").toBe("done");
        await expect.poll(() => reached, { timeout: 30_000 }).toBe(true);
        expect(await within(work.stop()), "the stop").toBe("done");
        expect(await owed(cut.id)).toBe(true);
        expect(await mark(cut.id), "that was no failed try").toBeUndefined();
      } finally {
        letGo();
        t.provider.before = undefined;
      }
      await serverWorks(async () => (await ofRun(cut.id)).length > 0, 90_000);
      await expectRecord(first, cut.id, live);
    });
  }, 420_000);

  boxIt("takes no other turn's words: a folder that a later turn works on, or another company's question, gives nothing", async () => {
    await onTask(async () => {
      const { cut, box } = await inItsTurn();
      // Nothing else starts in the task meanwhile: a next turn would go on in that folder.
      await t.db.update(issues).set({ status: "blocked" }).where(eq(issues.id, t.issueId));
      await end("a newer commit overtakes its review", cut.id, box);
      box.halt();
      box.cut();
      const state = join(await sessionFolder(box), "runner/runner-state.json"), own = await readFile(state, "utf8");
      // Another turn has gone on in that folder: what lies there now is that turn's, perhaps another person's.
      await writeFile(state, JSON.stringify({ ...JSON.parse(own), runId: randomUUID() }));
      await serverWorks(async () => (await mark(cut.id)) !== undefined, 90_000);
      expect(await mark(cut.id), await seen()).toMatchObject({ state: "nothing_to_take", reason: "conversation_went_on" });
      expect(await ofRun(cut.id)).toEqual([]);
      // The same folder with its own turn is recorded, and only its own company reads it.
      inItsLastDays();
      await writeFile(state, own);
      await t.db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} - ${BROKEN_OFF_KEY}::text` }).where(eq(heartbeatRuns.id, cut.id));
      await serverWorks(async () => (await ofRun(cut.id)).length > 0, 90_000);
      expect((await ofRun(cut.id)).map(row => row.status), await seen()).toEqual([RECORD]);
      const target = await mkdtemp(join(tmpdir(), "other-"));
      try {
        expect(await readBrokenOffTurn(t.db, { companyId: randomUUID(), runId: cut.id, target: join(target, "r") })).toBeNull();
        expect(await readdir(target)).toEqual([]);
      } finally { await rm(target, { recursive: true, force: true }); }
      // The report of what is no longer needed leaves the record out for as long as its run is there.
      const [record] = await ofRun(cut.id), mine = eq(nativeHarnessBackups.id, record!.id);
      await t.db.update(nativeHarnessBackups).set({ createdAt: new Date(0), updatedAt: new Date(0) }).where(mine);
      const report = async () => (await nativeHarnessBackupExpirationService(t.db, { storage: durableNativeHarnessStorage()!, duty: "backups" }).tickCheckpoints({ dryRun: true })).candidates;
      const kept = await report();
      await t.db.update(nativeHarnessBackups).set({ runId: randomUUID() }).where(mine);
      expect(await report() - kept, "its company and its run are gone").toBe(1);
    });
  }, 420_000);

  boxIt("a turn that ended in order is saved once, as before", async () => {
    await onTask(async () => {
      await t.say("Check March.");
      const [first] = await t.drain();
      expect(first!.status).toBe("succeeded");
      await expect.poll(async () => (await saves()).map(row => row.status), { timeout: 15_000 }).toContain("current");
      const before = (await saves()).map(row => `${row.id} ${row.status}`);
      await serverWorks(async () => false, 15_000);
      expect((await saves()).map(row => `${row.id} ${row.status}`)).toEqual(before);
      expect(await mark(first!.id)).toBeUndefined();
    });
  }, 420_000);
});
