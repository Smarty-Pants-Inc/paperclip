// Fork: Pi is asked to open a saved conversation in a sandbox and doesn't answer. A person presses Stop, and somebody writes. Two server processes on
// one database share the work, as in production: the Stop is pressed on the one that starts Pi, or on the other. Real routes, queue, PostgreSQL,
// executor, Runner and sandbox files; the provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { readdir, readFile, rm, writeFile } from "node:fs/promises";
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
import { warmSessionBackupOwed } from "../environment-runtime.js";
import { getExecutionBlocker } from "../execution-blocker.js";
import { replacedSandboxUnsaved } from "../replaced-sandbox-cleanup.js";
import { REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY } from "../reusable-sandbox-kept-marker.js";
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

  /** One turn is done and its session has ended. The next message starts Pi again, and Pi doesn't answer the opening of the conversation. With `held`
   * the start stands still where that says, earlier. */
  async function slowStart(where: "another" | "the same", disk: "is whole" | "is still coming back", held?: () => () => boolean) {
    t = await refusingSandboxTask(fixture);
    // Only now: a queue that is made in this mode first waits for the table of plug-ins that index.ts keeps.
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    t.provider.reopenRecordedFolder = true;
    await t.wake();
    expect(await statusOf((await t.runs())[0]!.id)).toBe("succeeded");
    // The run's end is on record a moment before the session can be closed. Until then the answer is "busy".
    await expect.poll(async () => (await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" })).closed, { timeout: 60_000, interval: 100 }).toBe(1);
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
    const reached = held?.();
    if (!reached) await t.holdNextResume();
    // The process that starts Pi takes the message by itself.
    working = (other ? t.say("Check May.", {}, other.wakeup) : t.say("Check May.").then(() => t.heartbeat.resumeQueuedRuns())).catch(() => undefined);
    if (reached) await expect.poll(reached, { timeout: 90_000, interval: 100 }).toBe(true);
    else await expect.poll(async () => (await t.opens()).map(open => open.event), { timeout: 90_000, interval: 100 }).toContain("resume");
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

  /** The sandbox of the stopped start is stopped, its files are taken in, and nothing holds the task any more. */
  const allEnded = () => expect.poll(async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, slow))).some(lease => lease.cleanupStatus === "success")
    && (await t.holds()).length > 0 && await getExecutionBlocker(t.db, t.companyId, t.issueId) === null, { timeout: 120_000, interval: 250 }).toBe(true).catch(async error => { throw new Error(`${error.message}\n${await report()}`); });

  // The sandbox's disk can still be coming back. A look without an answer decides nothing: the start looks again.
  boxIt.each([["the first look gets no answer in time", "/runner/runner-state.json", { exitCode: 0, timedOut: true }],
    ["the first look finds no file, and the conversation's lies put aside", "/runner/runner-state.json", { exitCode: 0, stdout: "none" }],
    ["the second look gets no answer in time", "/authority-epochs/", { exitCode: 0, timedOut: true }]] as const)("goes on in the same conversation on a server without files when %s", async (_what, file, answer) => {
    await slowStart("the same", "is whole");
    await as(t.owner).stop();
    const end = endWork;
    endWork = async () => {};
    await end();
    const other = await t.otherServer({ sharesWork: true });
    await allEnded();
    let looks = 0;
    t.provider.answersCommand = args => args[0] === "-e" && args[2]?.includes(file) && !args[1]!.includes("mkdtempSync") && looks++ === 0 ? { ...answer } : undefined;
    void t.say("Only April, please.", {}, other.wakeup).catch(() => undefined);
    await heardOnce("Only April, please.", "the same");
    expect(looks, "the start looked again").toBeGreaterThan(1);
    expect(await outcome(), await report()).toEqual(["succeeded", "cancelled", "succeeded"]);
  }, 500_000);

  // The stopped start did nothing, so the save of the turn before it is still the newest there is.
  boxIt.each(["the server that has the files", "a server without files"])("goes on in the same conversation when the sandbox is gone since: %s takes the message", async who => {
    await slowStart("the same", "is whole");
    await as(t.owner).stop();
    let other: Awaited<ReturnType<Task["otherServer"]>> | null = null;
    if (who === "a server without files") {
      const end = endWork;
      endWork = async () => {};
      await end();
      other = await t.otherServer({ sharesWork: true });
    }
    await allEnded();
    // The usual clean-up may take this sandbox: it holds no turn that isn't saved.
    const [held] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, slow));
    expect({ expiry: await warmSessionBackupOwed(t.db, held!), destroy: await warmSessionBackupOwed(t.db, held!, { earlierRuns: true }),
      replaced: await replacedSandboxUnsaved(t.db, { ...held!, metadata: { ...held!.metadata, [REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY]: {} } }) })
      .toEqual({ expiry: false, destroy: false, replaced: false });
    for (const [id, box] of [...t.boxes]) { t.boxes.delete(id); await box.stop(); }
    if (other) void t.say("Only April, please.", {}, other.wakeup).catch(() => undefined); else await as(t.owner).write("Only April, please.");
    await heardOnce("Only April, please.", "the same");
    expect(await outcome(), await report()).toEqual(["succeeded", "cancelled", "succeeded"]);
  }, 500_000);

  /** The Runner's states in the sandbox: in the place, and put aside. */
  const runnerStates = async () => {
    const [box] = [...t.boxes.values()], files = box!.outside("/box"), names = await readdir(files, { recursive: true });
    const found = (path: RegExp) => names.filter(name => path.test(name)).map(name => join(files, name));
    return { place: found(/\/sessions\/[0-9a-f]{64}\/runner\/runner-state\.json$/), aside: found(/\/authority-epochs\/epoch-[^/]+\/runner-state\.json$/) };
  };

  // A start puts the conversation's state aside before its Runner writes one of its own. A Stop between the two leaves the place empty.
  /** The next start stands still where it is about to put the old state aside. The Stop comes, and the start goes on to its end. */
  async function stopAtTheMove(start: (held: () => () => boolean) => Promise<void>) {
    let go = () => {};
    const told = new Promise<void>(done => { go = done; });
    await start(() => {
      let reached = false;
      t.provider.beforeArchive = async () => { t.provider.beforeArchive = undefined; reached = true; await told; };
      return () => reached;
    });
    const stopped = as(t.owner).stop();
    // The start goes on only when the Stop has reached it. Before that it could still open the conversation.
    await expect.poll(async () => ((await t.runs()).at(-1)!.resultJson?.nativeCancellation as { dispatchState?: string } | undefined)?.dispatchState, { timeout: 30_000 }).toBe("acknowledged");
    go();
    expect((await stopped).status).toBe(200);
  }
  boxIt.each([["the server that has the files", "once"], ["the server that has the files", "twice"], ["a server without files", "once"]] as const)(
    "goes on in the same conversation when the Stop comes after the old Runner state is put aside and before the Runner starts: %s takes the message, stopped %s", async (who, times) => {
      await stopAtTheMove(held => slowStart("the same", "is whole", held));
      if (times === "twice") {
        await allEnded();
        await stopAtTheMove(async held => {
          const reached = held();
          await as(t.owner).write("Check June.");
          await expect.poll(reached, { timeout: 90_000, interval: 100 }).toBe(true);
          slow = (await t.runs()).at(-1)!.id;
        });
      }
      let other: Awaited<ReturnType<Task["otherServer"]>> | null = null;
      if (who === "a server without files") {
        const end = endWork;
        endWork = async () => {};
        await end();
        other = await t.otherServer({ sharesWork: true });
      }
      await allEnded();
      const states = await runnerStates();
      expect([states.place.length, states.aside.length]).toEqual([0, 1]);
      if (other) void t.say("Only April, please.", {}, other.wakeup).catch(() => undefined); else await as(t.owner).write("Only April, please.");
      await heardOnce("Only April, please.", "the same");
      expect(await outcome(), await report()).toEqual(["succeeded", "cancelled", ...times === "twice" ? ["cancelled"] : [], "succeeded"]);
    }, 500_000);

  boxIt.each([["the conversation's lies whole aside", "the same"], ["the one aside is damaged", "a new"], ["none lies aside", "a new"]] as const)(
    "is heard on a server without files when no Runner state is in its place and %s", async (aside, conversation) => {
      await slowStart("the same", "is whole");
      await as(t.owner).stop();
      const end = endWork;
      endWork = async () => {};
      await end();
      const other = await t.otherServer({ sharesWork: true });
      await allEnded();
      const states = await runnerStates();
      expect([states.place.length, states.aside.length]).toEqual([1, 1]);
      await rm(states.place[0]!);
      if (aside === "none lies aside") await rm(states.aside[0]!);
      if (aside === "the one aside is damaged") await writeFile(states.aside[0]!, (await readFile(states.aside[0]!, "utf8")).slice(0, -20));
      void t.say("Only April, please.", {}, other.wakeup).catch(() => undefined);
      await heardOnce("Only April, please.", conversation);
      expect(await outcome(), await report()).toEqual(["succeeded", "cancelled", "succeeded"]);
    }, 500_000);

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
      if (!noNote) {
        const { place } = await runnerStates();
        expect(place).toHaveLength(1);
        const path = place[0]!, state = JSON.parse(await readFile(path, "utf8")) as Record<string, unknown>;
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
