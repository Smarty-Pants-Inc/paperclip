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
import { agents, agentWakeupRequests, environmentLeases, heartbeatRunEvents, heartbeatRuns, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { serverWorksUntil } from "../../__tests__/helpers/server-background-work.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { BROKEN_OFF_KEY, owesBrokenOffRecord, readBrokenOffTurn } from "./broken-off-turn.fork.js";
import { brokenOffTurnPass, takeBrokenOffTurn } from "./broken-off-turn-work.fork.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { LAST_SAVED_TURN_KEY } from "./last-saved-turn-pin.fork.js";
import { resetBacklogContinuationPacingForTests } from "../fresh-continuation-fallback.js";

// A server waits seven minutes for a Runner that went away. Every case here takes one away, and the clean-up of the next waits for all of them.
vi.mock("./native-runner-recovery-contract.js", async original => ({ ...await original<typeof import("./native-runner-recovery-contract.js")>(), REMOTE_RUNNER_RECONNECT_GRACE_MS: 10_000 }));

const CUT = "Check April too.", HALF = "Halfway through.", NEXT = "Only April, please.", RECORD = "broken_off";

describeEmbeddedPostgres("the conversation of a turn that broke off", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;

  async function onTask(body: () => Promise<void>) {
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    Object.assign(brokenOffTurnPass, { quietMs: 0, rescueMs: 0, busyMs: 1_000 });
    resetBacklogContinuationPacingForTests(t.db);
    try { await body(); }
    finally {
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
  async function serverWorks(done: () => Promise<boolean>, ms: number) {
    const work = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: () => undefined });
    await Promise.all([t.heartbeat.registerCancelledWorkspacePreservationWork(work, () => true).ready, t.heartbeat.registerBrokenOffTurnWork(work, () => true).ready]);
    let late!: ReturnType<typeof setTimeout>;
    // A turn that nobody ended can hold the clean-up of the work itself. The test then says what it saw, not only that time was up.
    const over = new Promise<"late">(resolve => { late = setTimeout(() => resolve("late"), ms + 20_000); });
    try { if (await Promise.race([serverWorksUntil(t, done, ms), over]) === "late" && !await done()) throw new Error(`The server did not come to rest:\n${await seen()}`); }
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
    await expect.poll(async () => (await t.runs())[1]!.status, { timeout: 60_000 }).toBe("cancelled");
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
    const mine = eq(nativeRunFinalizations.runId, runId);
    const [{ resultId, assessmentId, decisionId, phase }] = await t.db.select().from(nativeRunFinalizations).where(mine) as [typeof nativeRunFinalizations.$inferSelect];
    await t.db.update(nativeRunFinalizations).set({ resultId: null, assessmentId: null, decisionId: null, phase: "terminal_failure" }).where(mine);
    const gone = await t.db.delete(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, runId)).returning();
    return async () => {
      await t.db.update(nativeRunFinalizations).set({ resultId, assessmentId, decisionId, phase }).where(mine);
      await t.db.insert(nativeHarnessBackups).values(gone);
    };
  }
  const owed = (runId: string) => owesBrokenOffRecord(t.db, { companyId: t.companyId, runId });
  const take = (runId: string) => takeBrokenOffTurn(t.db, environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }), { companyId: t.companyId, runId });

  /** A stopped and saved turn, in the sandbox that the task goes on using. Nothing else starts in the task meanwhile. */
  async function stoppedTurn() {
    const turn = await inItsTurn();
    await t.db.update(issues).set({ status: "blocked" }).where(eq(issues.id, t.issueId));
    await end("a person stops it", turn.cut.id, turn.box);
    await t.drain();
    await expect.poll(async () => (await ofRun(turn.cut.id)).length, { timeout: 30_000 }).toBe(1);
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
      console.log(`STEP after a person's Stop:\n${await seen()}`);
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

  boxIt("leaves a sandbox alone while somebody works in it", async () => {
    await onTask(async () => {
      const { cut, box } = await stoppedTurn();
      await t.endlessNextTurn();
      void t.say(NEXT).catch(() => undefined);
      await expect.poll(() => t.heard(NEXT), { timeout: 60_000 }).toBe(1);
      await brokeOff(cut.id);
      expect(await owed(cut.id), await seen()).toBe(true);
      let opened = 0;
      const manager = t.pluginWorkerManager as unknown as { call: (plugin: string, method: string, params: any) => Promise<unknown> }, { call } = manager;
      manager.call = (plugin, method, params) => {
        if (["environmentResumeLease", "environmentStopLease", "environmentDestroyLease"].includes(method)) opened++;
        return call(plugin, method, params);
      };
      expect(await take(cut.id), "it looks again later").toBeInstanceOf(Date);
      expect(opened, "it is neither opened nor stopped").toBe(0);
      expect(box.runners(), "its Runner goes on").toBe(1);
      expect(await ofRun(cut.id)).toEqual([]);
    });
  }, 420_000);

  boxIt("holds nobody up: a message goes on in the same conversation while the sandbox is open for the record", async () => {
    await onTask(async () => {
      const { first, cut } = await stoppedTurn(), undo = await brokeOff(cut.id);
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
      // Its save arrives after all, and then the person writes.
      await undo();
      await t.say(NEXT);
      const answered = t.drain();
      await new Promise(resolve => setTimeout(resolve, 3_000));
      expect(await t.heard(NEXT), "the start waits for the sandbox, it takes no other").toBe(0);
      expect([...t.boxes.keys()]).toHaveLength(1);
      letGo();
      await taken;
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

  boxIt("takes no other turn's words: a folder that a later turn works on, or another company's question, gives nothing", async () => {
    await onTask(async () => {
      const { cut, box } = await inItsTurn();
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
      await writeFile(state, own);
      await t.db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} - ${BROKEN_OFF_KEY}::text` }).where(eq(heartbeatRuns.id, cut.id));
      await serverWorks(async () => (await ofRun(cut.id)).length > 0, 90_000);
      expect((await ofRun(cut.id)).map(row => row.status), await seen()).toEqual([RECORD]);
      const target = await mkdtemp(join(tmpdir(), "other-"));
      try {
        expect(await readBrokenOffTurn(t.db, { companyId: randomUUID(), runId: cut.id, target: join(target, "r") })).toBeNull();
        expect(await readdir(target)).toEqual([]);
      } finally { await rm(target, { recursive: true, force: true }); }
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
