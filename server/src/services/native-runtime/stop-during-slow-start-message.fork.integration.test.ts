// Fork: Pi is asked to open a saved conversation in a sandbox and doesn't answer. A person presses Stop, and somebody writes. Two server processes on
// one database share the work, as in production: the Stop is pressed on the one that starts Pi, or on the other. Real routes, queue, PostgreSQL,
// executor, Runner and sandbox files; the provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { readdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, expect, vi } from "vitest";
import { authUsers, companyMemberships, environmentLeases, issues, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { startSharedServerWork } from "../../__tests__/helpers/shared-server-work.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { issueRoutes } from "../../routes/issues.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { currentControllerBootId } from "../controller-process-identity.js";
import { recordWarmSessionOwnerClosed } from "./native-restart-recovery.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;

describeEmbeddedPostgres("a message after a person's Stop during a slow start", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Task, endWork = async () => {}, working: Promise<unknown> = Promise.resolve();
  afterEach(async () => {
    for (const box of t?.boxes.values() ?? []) box.signalRunners("SIGCONT");
    t.provider.refuseStop = false;
    await endWork();
    await t?.close();
    await working;
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", undefined);
  });

  /** The board's own routes, as the signed-in person who sends the request. */
  function as(userId: string) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId, companyIds: [t.companyId], isInstanceAdmin: false,
      memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }] } as never; next(); });
    app.use("/api", agentRoutes(t.db), issueRoutes(t.db, {} as never, { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    return {
      stop: () => request(app).post(`/api/heartbeat-runs/${slow}/cancel`).send({}).then(answer => answer),
      write: async (body: string) => { const answer = await request(app).post(`/api/issues/${t.issueId}/comments`).send({ body });
        expect(answer.status, JSON.stringify(answer.body)).toBeLessThan(300); },
    };
  }
  let slow = "", second: Awaited<ReturnType<Task["otherServer"]>> | null = null;
  const statusOf = async (runId: string) => (await t.runs()).find(run => run.id === runId)!.status;
  const report = async () => JSON.stringify({ runs: (await t.runs()).map(run => [run.status, run.errorCode, run.error?.slice(0, 200)]), opens: await t.opens(),
    holds: (await t.holds()).map(hold => [hold.cause, hold.status, hold.outcome]) });

  /** One turn is done and its session has ended. The next message starts Pi again, and Pi doesn't answer the opening of the conversation. */
  async function slowStart(where: "another" | "the same", disk: "is whole" | "is still coming back") {
    t = await refusingSandboxTask(fixture);
    // Only now: a queue that is made in this mode first waits for the table of plug-ins that index.ts keeps.
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    t.provider.reopenRecordedFolder = true;
    await t.wake();
    expect(await statusOf((await t.runs())[0]!.id)).toBe("succeeded");
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    // The close is on record once the turn is fully settled, as it is when a session ends minutes later.
    await recordWarmSessionOwnerClosed(t.db, { companyId: t.companyId, runId: (await t.runs())[0]!.id, controllerBootId: currentControllerBootId() });
    t.provider.hydrated = disk === "is whole";
    const url = fixture.current.temporary.connectionString;
    const work = async () => {
      // One server's word to another: for example, that a run waits for a session which that one held.
      const signals = deploymentNotifications(t.db, createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: () => undefined }), { directDatabaseUrl: url });
      await signals.ready();
      const end = await startSharedServerWork(t.db, t.heartbeat, t.pluginWorkerManager, url);
      return async () => { await end(); await signals.stop(); };
    };
    const other = where === "another" ? await t.otherServer({ sharesWork: true }) : null;
    second = other;
    if (!other) endWork = await work();
    await t.holdNextResume();
    // The process that starts Pi takes the message by itself.
    working = (other ? t.say("Check May.", {}, other.wakeup) : t.say("Check May.").then(() => t.heartbeat.resumeQueuedRuns())).catch(() => undefined);
    await expect.poll(async () => (await t.opens()).map(open => open.event), { timeout: 90_000, interval: 100 }).toContain("resume");
    if (other) endWork = await work();
    slow = (await t.runs()).at(-1)!.id;
  }

  /** Heard once, by a run that then ends well. No hold stays open, and nothing else starts. */
  async function heardOnce(words: string, conversation: "the same" | "a new", within = 60) {
    const written = Date.now();
    await expect.poll(() => t.heard(words), { timeout: within * 2_000, interval: 250 }).toBe(1).catch(async error => { throw new Error(`${error.message}\n${await report()}`); });
    const seconds = (Date.now() - written) / 1000;
    await expect.poll(async () => (await t.runs()).at(-1)!.status, { timeout: 60_000 }).toBe("succeeded").catch(async error => { throw new Error(`${error.message}\n${await report()}`); });
    const [owner] = await t.db.select({ pid: nativeRunFinalizations.controllerPid }).from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, (await t.runs()).at(-1)!.id));
    console.log(`heard after ${seconds.toFixed(1)} s, ${new Set((await t.turns()).map(turn => turn.thread)).size === 1 ? "the same" : "a new"} conversation, by ${taker(owner?.pid)}`);
    expect({ seconds: seconds < within, times: await t.heard(words), conversations: new Set((await t.turns()).map(turn => turn.thread)).size, turns: (await t.turns()).length,
      open: (await t.holds()).filter(hold => ["active", "escalated"].includes(hold.status)).length }, await report())
      .toEqual({ seconds: true, times: 1, conversations: conversation === "the same" ? 1 : 2, turns: 2, open: 0 });
    return taker(owner?.pid);
  }
  const taker = (pid: number | null | undefined) => pid === process.pid ? "the server of the first turn" : "the other server";

  boxIt.each([["another", "is still coming back"], ["another", "is whole"], ["the same", "is still coming back"], ["the same", "is whole"]] as const)(
    "goes on in the same conversation: Stop on %s server, the sandbox's disk %s", async (where, disk) => {
      await slowStart(where, disk);
      expect((await as(t.owner).stop()).status).toBe(200);
      await as(t.owner).write("Only April, please.");
      await heardOnce("Only April, please.", "the same");
    }, 400_000);

  // Which of them takes the message is chance otherwise. Each knows something else of the conversation: one ran its last turn, the other the stopped start.
  boxIt.each(["the server of the first turn", "the other server"] as const)("goes on in the same conversation when %s takes the message", async who => {
    await slowStart("another", "is whole");
    await as(t.owner).stop();
    await as(t.owner).write("Only April, please.");
    expect(await t.heard("Only April, please.")).toBe(0);
    if (who === "the other server") { const end = endWork; endWork = async () => {}; await end(); } else await second!.endSharing();
    expect(await heardOnce("Only April, please.", "the same")).toBe(who);
  }, 400_000);

  // After an update a server takes the message that has neither the conversation's files nor those of the stopped start. What it knows is in the
  // database and in the sandbox. The first run answers: none fails on the way.
  const outcome = async () => (await t.runs()).map(run => run.status);
  boxIt.each([["was started after the Stop", "at once"], ["was started after the Stop", "when all has ended"], ["ran already when it was pressed", "at once"],
    ["ran already when it was pressed", "when all has ended"]] as const)("goes on in the same conversation when a server without files takes the message: it %s, the message comes %s", async (since, when) => {
    await slowStart("the same", "is whole");
    const early = since.startsWith("ran") ? await t.otherServer({ sharesWork: true }) : null;
    await as(t.owner).stop();
    if (when === "at once") await as(t.owner).write("Only April, please.");
    const end = endWork;
    endWork = async () => {};
    await end();
    const other = early ?? await t.otherServer({ sharesWork: true });
    if (when !== "at once") { await allEnded(); void t.say("Only April, please.", {}, other.wakeup).catch(() => undefined); }
    expect(await heardOnce("Only April, please.", "the same")).toBe("the other server");
    expect(await outcome(), await report()).toEqual(["succeeded", "cancelled", "succeeded"]);
  }, 500_000);

  /** The sandbox of the stopped start is stopped, and nothing holds the task any more. */
  const allEnded = () => expect.poll(async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, slow))).some(lease => lease.cleanupStatus === "success")
    && !(await t.holds()).some(hold => ["active", "escalated"].includes(hold.status)), { timeout: 120_000, interval: 250 }).toBe(true).catch(async error => { throw new Error(`${error.message}\n${await report()}`); });

  // The database alone is no proof, and neither is the sandbox. Without both a new conversation answers, in the first run.
  boxIt.each(["the database doesn't say that the start did nothing", "the Runner's state in the sandbox isn't what that start left"])("begins a new conversation on a server without files when %s", async what => {
    await slowStart("the same", "is whole");
    const noNote = what.startsWith("the database");
    if (noNote) {
      await t.db.execute(sql`create function no_note() returns trigger language plpgsql as $$ begin raise exception 'the note is refused'; end $$`);
      await t.db.execute(sql`create trigger no_note before update on heartbeat_runs for each row when (new.result_json ? 'providerStartEndedByStop') execute function no_note()`);
    }
    try {
      await as(t.owner).stop();
      const end = endWork;
      endWork = async () => {};
      await end();
      const other = await t.otherServer({ sharesWork: true });
      await allEnded();
      if (!noNote) for (const box of t.boxes.values()) {
        const files = box.outside("/box"), states = (await readdir(files, { recursive: true })).filter(name => /\/sessions\/[0-9a-f]{64}\/runner\/runner-state\.json$/.test(name));
        expect(states).toHaveLength(1);
        const path = join(files, states[0]!), state = JSON.parse(await readFile(path, "utf8")) as Record<string, unknown>;
        expect(state).toMatchObject({ runId: slow, lifecycle: "suspended" });
        await writeFile(path, JSON.stringify({ ...state, lastControllerCommandSeq: Number(state.lastControllerCommandSeq) + 1 }));
      }
      void t.say("Only April, please.", {}, other.wakeup).catch(() => undefined);
      await heardOnce("Only April, please.", "a new");
      expect(await outcome(), await report()).toEqual(["succeeded", "cancelled", "succeeded"]);
    } finally {
      await t.db.execute(sql`drop trigger if exists no_note on heartbeat_runs`);
      await t.db.execute(sql`drop function if exists no_note()`);
    }
  }, 500_000);

  boxIt("goes on in the same conversation after two such Stops in a row", async () => {
    await slowStart("another", "is whole");
    await as(t.owner).stop();
    await t.holdNextResume();
    await as(t.owner).write("Check June.");
    await expect.poll(async () => (await t.opens()).filter(open => open.event === "resume").length, { timeout: 120_000, interval: 100 }).toBe(2)
      .catch(async error => { throw new Error(`${error.message}\n${await report()}`); });
    slow = (await t.runs()).at(-1)!.id;
    await as(t.owner).stop();
    await as(t.owner).write("Only April, please.");
    await heardOnce("Only April, please.", "the same");
  }, 500_000);

  // The server couldn't note that the Runner had put its state in order. Then nobody may open the conversation from it, but the message is heard.
  boxIt("begins a new conversation when it isn't on record that the Runner stopped in order", async () => {
    await slowStart("another", "is whole");
    await t.db.execute(sql`create function no_note() returns trigger language plpgsql as $$ begin raise exception 'the note is refused'; end $$`);
    await t.db.execute(sql`create trigger no_note before update on heartbeat_runs for each row when (new.result_json ? 'providerStartEndedByStop') execute function no_note()`);
    try {
      await as(t.owner).stop();
      await as(t.owner).write("Only April, please.");
      await heardOnce("Only April, please.", "a new");
    } finally {
      await t.db.execute(sql`drop trigger no_note on heartbeat_runs`);
      await t.db.execute(sql`drop function no_note()`);
    }
  }, 500_000);

  boxIt("is heard when the Runner never answers again", async () => {
    await slowStart("another", "is whole");
    for (const box of t.boxes.values()) box.signalRunners("SIGSTOP");
    const stopped = as(t.owner).stop();
    await expect.poll(() => statusOf(slow), { timeout: 200_000 }).not.toBe("running");
    await stopped;
    await as(t.owner).write("Only April, please.");
    await heardOnce("Only April, please.", "a new");
  }, 700_000);

  // A Stop is only a wish until the sandbox or the process has really stopped.
  boxIt("waits while nobody has confirmed that the start has ended", async () => {
    await slowStart("the same", "is whole");
    t.provider.refuseStop = true;
    await as(t.owner).stop();
    await as(t.owner).write("Only April, please.");
    const until = Date.now() + 40_000;
    while (Date.now() < until) {
      expect(await t.heard("Only April, please."), await report()).toBe(0);
      await new Promise(resolve => setTimeout(resolve, 500));
    }
    t.provider.refuseStop = false;
    // The server asks the provider again at intervals that grow.
    await heardOnce("Only April, please.", "the same", 150);
  }, 500_000);

  boxIt("starts nothing by itself", async () => {
    await slowStart("another", "is whole");
    await as(t.owner).stop();
    const before = (await t.runs()).length, until = Date.now() + 60_000;
    while (Date.now() < until) {
      expect((await t.runs()).length, await report()).toBe(before);
      await new Promise(resolve => setTimeout(resolve, 500));
    }
    expect(await t.turns()).toHaveLength(1);
    const [task] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
    console.log(`the task is ${task!.status}`);
  }, 400_000);

  // Somebody else's message doesn't take over the conversation of the start that a person stopped. That is the rule admission has.
  boxIt("is heard from another person too", async () => {
    await slowStart("another", "is whole");
    const colleague = randomUUID();
    await t.db.insert(authUsers).values({ id: colleague, name: "Blake", email: `${colleague}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: colleague, principalType: "user", status: "active", membershipRole: "owner" });
    await as(t.owner).stop();
    await as(colleague).write("Only April, please.");
    await heardOnce("Only April, please.", "a new");
  }, 400_000);
});
