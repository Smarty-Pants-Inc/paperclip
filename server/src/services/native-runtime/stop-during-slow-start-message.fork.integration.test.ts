// Fork: Pi is asked to open a saved conversation in a sandbox and doesn't answer. A person presses Stop, and somebody writes. Two server processes on
// one database share the work, as in production: the Stop is pressed on the one that starts Pi, or on the other. Real routes, queue, PostgreSQL,
// executor, Runner and sandbox files; the provider and the model are stand-ins.
import { spawn, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { readFileSync } from "node:fs";
import { readdir, readFile, rm, stat, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, expect, vi } from "vitest";
import { authUsers, companies, companyMemberships, createDb, environmentLeases, issueComments, issues, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { inParts } from "../../__tests__/helpers/test-parts.fork.js";
import { fasterSandboxClock } from "../../__tests__/helpers/faster-sandbox-clock.fork.js";
import { startSharedServerWork } from "../../__tests__/helpers/shared-server-work.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { logger } from "../../middleware/logger.js";
import { agentRoutes } from "../../routes/agents.js";
import { issueRoutes } from "../../routes/issues.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { warmSessionBackupOwed } from "../environment-runtime.js";
import { replacedSandboxUnsaved } from "../replaced-sandbox-cleanup.js";
import { REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY } from "../reusable-sandbox-kept-marker.js";
import { currentControllerBootId } from "../controller-process-identity.js";
import { recordWarmSessionOwnerClosed } from "./native-restart-recovery.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

/** What one server does before it gives a stopped run's task back. The other server is a process of its own and isn't asked. */
const beforeRelease = vi.hoisted(() => ({ wait: null as null | (() => Promise<void>) }));
vi.mock("../../modules/wake-queue/index.js", async importOriginal => {
  const real = await importOriginal<typeof import("../../modules/wake-queue/index.js")>();
  return { ...real, createWakeQueue: (...args: Parameters<typeof real.createWakeQueue>) => {
    const queue = real.createWakeQueue(...args);
    return { ...queue, releaseIssueExecution: async (input: Parameters<typeof queue.releaseIssueExecution>[0]) => { await beforeRelease.wait?.(); return queue.releaseIssueExecution(input); } };
  } };
});

/** While true, this server hasn't got round to taking the process number off an ended run. */
const processNumbers = vi.hoisted(() => ({ stay: false }));
vi.mock("../native-local-process-stop.js", async importOriginal => {
  const real = await importOriginal<typeof import("../native-local-process-stop.js")>();
  return { ...real, settleNativeRunProcess: async (...args: Parameters<typeof real.settleNativeRunProcess>) => processNumbers.stay ? "pending" as const : real.settleNativeRunProcess(...args),
    inspectSettledNativeRunProcess: async (...args: Parameters<typeof real.inspectSettledNativeRunProcess>) => processNumbers.stay ? { outcome: "pending" as const, remoteStop: false } : real.inspectSettledNativeRunProcess(...args),
    discoverSettledNativeRunProcesses: async (...args: Parameters<typeof real.discoverSettledNativeRunProcesses>) => processNumbers.stay ? { released: 0 } : real.discoverSettledNativeRunProcesses(...args) };
});

type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;

describeEmbeddedPostgres("a message after a person's Stop during a slow start", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  // In 3 parts: the files with ".part-2" and so on in their names play the other cases.
  const boxIt = inParts(boxSupported ? realProcessIt : realProcessIt.skip, 3);
  let t: Task, endWork = async () => {}, working: Promise<unknown> = Promise.resolve();
  let clockBack = () => {};
  /** A process that looks like a Runner at work on this folder. All stand-in sandboxes share this machine's process table. */
  let runner: ChildProcess | null = null;
  const runnerOn = async (folder: string) => {
    runner = spawn(process.execPath, ["-e", "console.log(1); setInterval(() => {}, 1000)", folder], { argv0: "paperclip-runnerd", stdio: ["ignore", "pipe", "ignore"] });
    await once(runner.stdout!, "data");
  };
  const endRunner = async () => { const ended = runner && once(runner, "exit"); runner?.kill("SIGKILL"); runner = null; await ended; };
  afterEach(async () => {
    await endRunner();
    clockBack();
    clockBack = () => {};
    vi.restoreAllMocks();
    vi.stubEnv("SERVER_PROCESS_SANDBOX_CLOCK", undefined);
    for (const box of t?.boxes.values() ?? []) box.signalRunners("SIGCONT");
    t.provider.refuseStop = false;
    beforeRelease.wait = null;
    processNumbers.stay = false;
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
   * the start stands still where that says, earlier. `beside`: a second server shares the work as soon as Pi is asked. It is up before that: the
   * Runner gives Pi 25 seconds, and on a busy machine a server takes as long to come up. */
  async function slowStart(where: "another" | "the same", disk: "is whole" | "is still coming back", held?: () => () => boolean, beside = false) {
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
    second = other ?? (beside ? await t.otherServer({ sharesWork: "later" }) : null);
    if (!other) endWork = await work();
    const reached = held?.();
    if (!reached) await t.holdNextResume();
    // The process that starts Pi takes the message by itself.
    working = (other ? t.say("Check May.", {}, other.wakeup) : t.say("Check May.").then(() => t.heartbeat.resumeQueuedRuns())).catch(() => undefined);
    if (reached) await expect.poll(reached, { timeout: 90_000, interval: 100 }).toBe(true);
    else await expect.poll(async () => (await t.opens()).map(open => open.event), { timeout: 90_000, interval: 100 }).toContain("resume");
    if (other) endWork = await work();
    if (beside) await second!.beginSharing();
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
    // The run's end and the end of the stopped start's hold are two steps, and a second server can take the last one.
    const open = async () => (await t.holds()).filter(hold => ["active", "escalated"].includes(hold.status)).length;
    await expect.poll(open, { timeout: 60_000, interval: 250 }).toBe(0).catch(async error => { throw new Error(`${error.message}\n${await report()}`); });
    expect({ seconds: seconds < within, times: await t.heard(words), conversations: new Set((await t.turns()).map(turn => turn.thread)).size, turns: (await t.turns()).length,
      open: await open() }, await report())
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
    expect((await as(t.owner).stop()).status).toBe(200);
    // The other server is gone before the message is written: as long as it lives, on a busy machine it can still take it, although it shares no more
    // work. It ends only when it is through with the start that it ran and nothing is left to do for that one.
    if (who === "the server of the first turn") {
      await second!.endSharing();
      await working;
      await allEnded();
      await expect.poll(async () => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, slow))).map(end => end.leaseOwner), { timeout: 60_000 }).toEqual([null]);
      const gone = new Promise(done => second!.child.once("exit", done));
      second!.child.kill("SIGKILL");
      await gone;
    }
    if (who === "the other server") {
      const end = endWork;
      endWork = async () => {};
      await end();
      await t.heartbeat.drainActiveRunExecutions();
      void t.say("Only April, please.", {}, second!.wakeup).catch(() => undefined);
    } else await as(t.owner).write("Only April, please.");
    expect(await heardOnce("Only April, please.", "the same")).toBe(who);
  }, 400_000);

  // After an update a server takes the message that has neither the conversation's files nor those of the stopped start. What it knows is in the
  // database and in the sandbox. The first run answers: none fails on the way.
  const outcome = async () => (await t.runs()).map(run => run.status);
  boxIt.each([["was started after the Stop", "at once"], ["was started after the Stop", "when all has ended"], ["ran already when it was pressed", "when all has ended"]] as const)("goes on in the same conversation when a server without files takes the message: it %s, the message comes %s", async (since, when) => {
    await slowStart("the same", "is whole", undefined, since.startsWith("ran"));
    const early = second;
    await as(t.owner).stop();
    // The first server is through with the stopped run and takes no more work. The message is written on the other one.
    const end = endWork;
    endWork = async () => {};
    await end();
    await t.heartbeat.drainActiveRunExecutions();
    const other = early ?? await t.otherServer({ sharesWork: true });
    if (when !== "at once") await allEnded();
    void t.say("Only April, please.", {}, other.wakeup).catch(() => undefined);
    expect(await heardOnce("Only April, please.", "the same")).toBe("the other server");
    expect(await outcome(), await report()).toEqual(["succeeded", "cancelled", "succeeded"]);
  }, 500_000);

  // As usual with two servers: both work on when the Stop is pressed and the message comes. Which of them takes it is chance.
  boxIt("goes on in the same conversation when two servers work and the message comes at once", async () => {
    await slowStart("the same", "is whole", undefined, true);
    expect((await as(t.owner).stop()).status).toBe(200);
    await as(t.owner).write("Only April, please.");
    await heardOnce("Only April, please.", "the same");
    expect(await outcome(), await report()).toEqual(["succeeded", "cancelled", "succeeded"]);
  }, 500_000);

  /** The sandbox of the stopped start is stopped, and its files are taken in. With two servers the task can keep a hold of its own beside the one of
   * the files, when one server has begun to take them in before the other gives the task back. A message ends that one, nothing else does. */
  const allEnded = () => expect.poll(async () => {
    const holds = await t.holds();
    return (await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, slow))).some(lease => lease.cleanupStatus === "success")
      && holds.some(hold => hold.fingerprint === `native-workspace:${slow}` && (hold.evidence.systemRecovery as { state?: string } | undefined)?.state === "complete");
  }, { timeout: 120_000, interval: 250 }).toBe(true).catch(async error => { throw new Error(`${error.message}\n${await report()}`); });

  /** The other server begins to take in the files of the stopped start before the first one gives the task back. */
  function otherTakesFilesInFirst() {
    const begun = async () => (await t.holds()).some(hold => hold.fingerprint === `native-workspace:${slow}` && hold.evidence.systemRecovery !== undefined);
    beforeRelease.wait = async () => { await expect.poll(begun, { timeout: 30_000, interval: 20 }).toBe(true); };
  }
  const holdsOfItsOwn = async () => (await t.holds()).map(hold => [hold.fingerprint, hold.status]).sort();

  // Two servers see the stopped run at the same moment. One has begun to take in its files before the other gives the task back: then the task keeps
  // a second hold, which nothing but a message ends. The page asks for one.
  boxIt("goes on in the same conversation when the other server begins to take in the files before the task is given back", async () => {
    await slowStart("the same", "is whole", undefined, true);
    otherTakesFilesInFirst();
    expect((await as(t.owner).stop()).status).toBe(200);
    beforeRelease.wait = null;
    await allEnded();
    expect(await holdsOfItsOwn(), await report()).toEqual([[`native-continuation:${slow}`, "active"], [`native-workspace:${slow}`, "resolved"]]);
    await as(t.owner).write("Only April, please.");
    await heardOnce("Only April, please.", "the same");
    expect(await outcome(), await report()).toEqual(["succeeded", "cancelled", "succeeded"]);
  }, 500_000);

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

  // The Stop comes while the order to launch the start's Runner is under way, or just after that Runner wrote its first state. Nobody confirms the Stop
  // before that order is answered, so this Runner still opens the saved conversation, and only then it is told to end. No turn is under way in it.
  boxIt.each([["goes on in the same conversation", "the order to launch its Runner is under way", "the server that has the files takes the message"],
    ["goes on in the same conversation", "the order to launch its Runner is under way", "a server without files takes the message"],
    ["goes on in the same conversation", "its Runner writes its first state", "the server that has the files takes the message"],
    ["goes on in the same conversation", "its Runner writes its first state", "a server without files takes the message"],
    // Another state, or one that did more, and somebody else's message begin a new conversation.
    ["begins a new conversation", "its Runner writes its first state", "that state isn't suspended"], ["begins a new conversation", "its Runner writes its first state", "that state has done one thing more"],
    ["begins a new conversation", "its Runner writes its first state", "another person writes"]] as const)(
    "%s when the Stop comes while %s: %s", async (goesOn, when, who) => {
      let go = () => {}, reached = false;
      const told = new Promise<void>(done => { go = done; });
      await slowStart("the same", "is whole", () => {
        t.provider.around = async (args, run) => {
          if (reached || args[2] !== "paperclip-runner-launch") return run();
          if (when.startsWith("the order")) { reached = true; await told; return run(); }
          const result = await run();
          await expect.poll(async () => (await runnerStates()).place.length, { timeout: 10_000, interval: 50 }).toBe(1);
          reached = true; await told;
          return result;
        };
        return () => reached;
      });
      const stopped = as(t.owner).stop();
      // The Stop is on record, but nobody confirms it before the order is answered.
      await expect.poll(async () => (await t.runs()).at(-1)!.resultJson?.startupCancellation, { timeout: 30_000 }).toBeTruthy();
      go();
      expect((await stopped).status).toBe(200);
      let other: Awaited<ReturnType<Task["otherServer"]>> | null = null;
      if (who.startsWith("a server without files")) {
        const end = endWork;
        endWork = async () => {};
        await end();
        other = await t.otherServer({ sharesWork: true });
      }
      let writer = t.owner;
      if (who.startsWith("that state")) {
        await allEnded();
        const path = (await runnerStates()).place[0]!, state = JSON.parse(await readFile(path, "utf8")) as Record<string, unknown>;
        expect(state).toMatchObject({ runId: slow, lifecycle: "suspended" });
        await writeFile(path, JSON.stringify({ ...state, ...(who.endsWith("suspended") ? { lifecycle: "ready" } : { lastControllerCommandSeq: Number(state.lastControllerCommandSeq) + 1 }) }));
      }
      if (who === "another person writes") {
        writer = randomUUID();
        await t.db.insert(authUsers).values({ id: writer, name: "Blake", email: `${writer}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
        await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: writer, principalType: "user", status: "active", membershipRole: "owner" });
      }
      if (other) void t.say("Only April, please.", {}, other.wakeup).catch(() => undefined); else await as(writer).write("Only April, please.");
      await heardOnce("Only April, please.", goesOn.startsWith("goes on") ? "the same" : "a new");
      expect(await outcome(), await report()).toEqual(["succeeded", "cancelled", "succeeded"]);
    }, 500_000);

  /** Why a new conversation began, as the person reads it. */
  const toldWhy = async () => (await t.db.select({ metadata: issueComments.metadata }).from(issueComments).where(eq(issueComments.issueId, t.issueId)))
    .flatMap(({ metadata }) => metadata?.sections ?? []).filter(section => section.title === "Conversation").flatMap(section => section.rows).flatMap(row => row.type === "key_value" && row.label === "Reason" ? [row.value] : []);

  /** The time in which the server asks a silent sandbox again runs this much faster in these cases, in both servers. */
  const FASTER = 20;
  function askFaster() {
    clockBack = fasterSandboxClock(FASTER);
    vi.stubEnv("SERVER_PROCESS_SANDBOX_CLOCK", String(FASTER));
    const warned = vi.spyOn(logger, "warn");
    return { /** What the log of this server says about such waits. */
      waits: () => warned.mock.calls.map(([about]) => about as unknown as { waitedMs?: number; questions: string[] }).filter(about => about?.waitedMs !== undefined) };
  }
  /** No answer: the command runs into its limit of ten seconds. */
  const noAnswer = async () => { await new Promise(done => setTimeout(done, 10_000 / FASTER)); return { exitCode: null, signal: null, stdout: "", stderr: "", timedOut: true }; };

  // A sandbox can leave the server without an answer: its disk is still coming back, or it is busy. It is asked for two minutes. When it stays silent
  // nobody knows what lies there, and a start that went on with the conversation would fail and leave the message unheard. So a new one answers it.
  // With a note it is on record that the Runner stopped in order. Without one, nothing but the state put aside is left of the conversation there.
  const looksAt = { "the Runner's state": (args: string[]) => args.length === 3 && args[2]!.endsWith("/runner/runner-state.json"),
    "the state put aside": (args: string[]) => args.length === 3 && args[2]!.includes("/authority-epochs/"),
    "the place where it puts that state back": (args: string[]) => args.some(arg => arg.startsWith("runner-state.put-back-")) };
  boxIt.each([
    ["a note", "the Runner's state", "is silent once", "the server that has the files", "the same"],
    ["a note", "the Runner's state", "is silent for a minute", "the server that has the files", "the same"],
    ["a note", "the state put aside", "is silent for a minute", "a server without files", "the same"],
    ["no note", "the Runner's state", "is silent for a minute", "a server without files", "the same"],
    ["no note", "the Runner's state", "leaves each question open for fifty seconds", "the server that has the files", "a new"],
    ["a note", "the Runner's state", "stays silent", "the server that has the files", "a new"],
    ["a note", "the Runner's state", "stays silent", "a server without files", "a new"],
    ["a note", "the Runner's state", "fails each time", "a server without files", "a new"],
    ["a note", "the state put aside", "stays silent", "a server without files", "a new"],
    ["no note", "the Runner's state", "is silent once", "a server without files", "the same"],
    ["no note", "the Runner's state", "stays silent", "the server that has the files", "a new"],
    ["no note", "the Runner's state", "stays silent", "a server without files", "a new"],
    ["no note", "the Runner's state", "fails each time", "the server that has the files", "a new"],
    ["no note", "the state put aside", "is silent once", "the server that has the files", "the same"],
    ["no note", "the state put aside", "stays silent", "a server without files", "a new"],
    ["no note", "the place where it puts that state back", "is silent once", "a server without files", "the same"],
    ["no note", "the place where it puts that state back", "does it, and only the answer is lost", "the server that has the files", "the same"],
  ] as const)("is heard behind a stopped start with %s when the server asks for %s and the sandbox %s: %s takes the message", async (note, what, how, who, conversation) => {
    const { waits } = askFaster();
    if (note === "a note") { await slowStart("the same", "is whole"); await as(t.owner).stop(); }
    else await stopAtTheMove(held => slowStart("the same", "is whole", held));
    let other: Awaited<ReturnType<Task["otherServer"]>> | null = null;
    if (who === "a server without files") {
      const end = endWork;
      endWork = async () => {};
      await end();
      other = await t.otherServer({ sharesWork: true });
    }
    await allEnded();
    expect((await t.runs()).find(run => run.id === slow)!.resultJson?.providerStartEndedByStop === true).toBe(note === "a note");
    let asked = 0, folder: string | undefined, last = 0;
    /** When each question was first asked. */
    const first: Partial<Record<keyof typeof looksAt, number>> = {}, since = (at: number) => (Date.now() - at) * FASTER / 1000;
    t.provider.around = async (args, run) => {
      // From that question on, whatever is asked about the states of the old conversation's Runner, also by the start itself. A new conversation has
      // a folder of its own in the same sandbox.
      if (folder === undefined && args[0] === "-e" && looksAt[what](args)) folder = args.join(" ").match(/\S*\/sessions\/[0-9a-f]{64}\//)![0];
      if (folder === undefined || !args.some(arg => arg.startsWith(folder!) && /\/runner-state\.json$|\/authority-epochs\//.test(arg))) return run();
      const question = (Object.keys(looksAt) as (keyof typeof looksAt)[]).find(name => looksAt[name](args));
      if (question) { first[question] ??= Date.now(); if (question === what) last = Date.now(); }
      if (how === "is silent for a minute" ? asked++ > 0 && since(first[what]!) > 60
        : how.startsWith("leaves") ? asked++ > 0 && question && since(first[question]!) > 50 : asked++ > 0 && conversation === "the same") return run();
      if (how.startsWith("does it")) await run();
      if (how === "fails each time") throw new Error("the sandbox can't be reached");
      return noAnswer();
    };
    if (other) void t.say("Only April, please.", {}, other.wakeup).catch(() => undefined); else await as(t.owner).write("Only April, please.");
    await heardOnce("Only April, please.", conversation);
    expect(asked, "the server asked again").toBeGreaterThan(1);
    if (how === "stays silent" || how === "fails each time") {
      const seconds = (last - first[what]!) * FASTER / 1000;
      expect(seconds, "it asked for two minutes").toBeGreaterThan(60);
      expect(seconds, "and no longer").toBeLessThan(130);
    }
    if (how.startsWith("leaves")) expect(Object.keys(first).sort(), "all questions share the two minutes").toEqual(Object.keys(looksAt).sort());
    if (!other) expect(waits(), "one line in the log says how long, and for what").toEqual([expect.objectContaining({ questions: how.startsWith("leaves") ? expect.arrayContaining(["the Runner's state", "the state put aside"])
      : [what === "the Runner's state" ? what : "the state put aside"] })]);
    expect(await outcome(), await report()).toEqual(["succeeded", "cancelled", "succeeded"]);
    await expect.poll(toldWhy, { timeout: 30_000 }).toEqual(conversation === "the same" ? [] : ["the saved conversation could not be continued"]);
  }, 500_000);

  /** The next start waits for a sandbox that gives no answer. After thirty seconds a question doesn't even come back until `lets.go` is called. */
  async function waitForSilentSandbox() {
    const { waits } = askFaster();
    await slowStart("the same", "is whole");
    await as(t.owner).stop();
    await allEnded();
    let folder: string | undefined, began = 0;
    const lets = { answer: false, go: () => {}, open: 0 }, gone = new Promise<void>(done => { lets.go = done; });
    t.provider.around = async (args, run) => {
      if (folder === undefined && args[0] === "-e" && looksAt["the Runner's state"](args)) { folder = args[2]!.match(/\S*\/sessions\/[0-9a-f]{64}\//)![0]; began = Date.now(); }
      if (lets.answer || folder === undefined || !args.some(arg => arg.startsWith(folder!) && /\/runner-state\.json$|\/authority-epochs\//.test(arg))) return run();
      if ((Date.now() - began) * FASTER > 30_000 && !lets.open++) await gone;
      return noAnswer();
    };
    await as(t.owner).write("Only April, please.");
    await expect.poll(() => lets.open, { timeout: 90_000, interval: 20 }).toBeGreaterThan(0);
    slow = (await t.runs()).at(-1)!.id;
    expect(await statusOf(slow)).toBe("running");
    return { lets, waits };
  }

  // A person can press Stop while the start waits. That is no answer of the sandbox: the start ends, and nothing begins anew for it.
  boxIt.each([["answers again", "the same"], ["is still silent", "a new"]] as const)("a Stop ends the wait for a silent sandbox at once, and the next message is heard when the sandbox %s", async (then, conversation) => {
    const { lets, waits } = await waitForSilentSandbox();
    try {
      const pressed = Date.now();
      expect((await as(t.owner).stop()).status).toBe(200);
      await expect.poll(() => statusOf(slow), { timeout: 60_000, interval: 50 }).not.toBe("running");
      const seconds = (Date.now() - pressed) / 1000;
      expect(await statusOf(slow)).toBe("cancelled");
      expect(seconds, "stopped at once").toBeLessThan(8);
      expect(waits(), "the log names the Stop, not a silent sandbox").toEqual([expect.objectContaining({ stopped: true })]);
      if (then === "answers again") lets.answer = true;
      await as(t.owner).write("And June, please.");
      await heardOnce("And June, please.", conversation);
      expect(await outcome(), await report()).toEqual(["succeeded", "cancelled", "cancelled", "succeeded"]);
    } finally { lets.go(); }
  }, 500_000);

  boxIt("a second message that comes while the start waits for a silent sandbox is heard too, both once and in the same conversation", async () => {
    const { lets } = await waitForSilentSandbox();
    await as(t.owner).write("And June, please.");
    lets.answer = true;
    lets.go();
    for (const words of ["Only April, please.", "And June, please."])
      await expect.poll(() => t.heard(words), { timeout: 120_000, interval: 250 }).toBe(1).catch(async error => { throw new Error(`${words}: ${error.message}\n${await report()}`); });
    await expect.poll(async () => (await t.runs()).map(run => run.status).filter(status => ["queued", "running"].includes(status)), { timeout: 60_000 }).toEqual([]);
    expect(new Set((await t.turns()).map(turn => turn.thread)).size, await report()).toBe(1);
    expect(await t.heard("Only April, please.")).toBe(1);
    expect(await t.heard("And June, please.")).toBe(1);
  }, 500_000);

  // For the task a stopped run is over a moment before the server that ran it lets go of it, on a busy machine seconds before. A message that comes
  // in between waits for that. A server that never lets go, because it died, keeps nobody waiting for long. When the task has kept a hold of its own,
  // the message goes on from the stopped start by name, and what that start did is asked once more, before anybody waits.
  boxIt.each([["after three seconds", "no hold of its own", "the same"], ["after three seconds", "a hold of its own", "the same"], ["never", "no hold of its own", "a new"]] as const)("is heard when the message comes before the stopped start's server lets go of it, which it does %s, and the task has kept %s", async (letsGo, own, conversation) => {
    await stopAtTheMove(async held => {
      await slowStart("the same", "is whole", held, own === "a hold of its own");
      if (own === "a hold of its own") otherTakesFilesInFirst();
    });
    beforeRelease.wait = null;
    await allEnded();
    if (own === "a hold of its own") expect(await holdsOfItsOwn(), await report()).toContainEqual([`native-continuation:${slow}`, "active"]);
    const held = (leaseOwner: string | null) => t.db.update(nativeRunFinalizations).set({ leaseOwner, leaseExpiresAt: leaseOwner ? new Date(Date.now() + 300_000) : null })
      .where(eq(nativeRunFinalizations.runId, slow)).then(() => undefined);
    await held("the server that ran it");
    const released = letsGo === "never" ? null : new Promise(done => setTimeout(done, 3_000)).then(() => held(null));
    await as(t.owner).write("Only April, please.");
    await heardOnce("Only April, please.", conversation);
    await released;
    expect(await outcome(), await report()).toEqual(["succeeded", "cancelled", "succeeded"]);
  }, 500_000);

  // The same without a hand in the hold: the server that ran the start is slow to write that it lets go of it. For the task the run can be over by then.
  boxIt("goes on in the same conversation when the message comes while the stopped start's own server is still about to let go of it", async () => {
    let letGo = () => {}, holds = () => {};
    const told = new Promise<void>(done => { letGo = done; }), holding = new Promise<void>(done => { holds = done; });
    const barrier = createDb(fixture.current.temporary.connectionString);
    await barrier.execute(sql`create function lets_go_late() returns trigger language plpgsql as $$ begin
      if old.lease_owner is not null and new.lease_owner is null and new.failure_code = 'native_retry_cancelled' then perform pg_advisory_xact_lock(4711); end if; return new; end $$`);
    await barrier.execute(sql`create trigger lets_go_late before update on native_run_finalizations for each row execute function lets_go_late()`);
    const held = barrier.transaction(async tx => { await tx.execute(sql`select pg_advisory_xact_lock(4711)`); holds(); await told; });
    await holding;
    let stopped: Promise<unknown> = Promise.resolve();
    try {
      stopped = stopAtTheMove(start => slowStart("the same", "is whole", start));
      const lettingGo = async () => (await barrier.execute(sql`select 1 from pg_locks where locktype = 'advisory' and objid = 4711 and not granted`)).length > 0;
      await expect.poll(lettingGo, { timeout: 120_000, interval: 20 }).toBe(true);
      await as(t.owner).write("Only April, please.");
      const later = new Promise(done => setTimeout(done, 3_000)).then(letGo);
      await heardOnce("Only April, please.", "the same");
      await later;
      expect(await outcome(), await report()).toEqual(["succeeded", "cancelled", "succeeded"]);
    } finally {
      letGo();
      await stopped;
      await held;
      await barrier.execute(sql`drop trigger lets_go_late on native_run_finalizations`);
      await barrier.execute(sql`drop function lets_go_late()`);
      await barrier.$client.end();
    }
  }, 500_000);

  // A start in the same session is given the process number of the turn before it. The server takes that number off some time after the start has ended:
  // at once, or only at a later sweep. A message that comes before finds it there, and no process of the stopped start ever had it.
  boxIt("goes on in the same conversation when the message comes while the stopped start still has the process number of the turn before it", async () => {
    processNumbers.stay = true;
    await stopAtTheMove(held => slowStart("the same", "is whole", held));
    await allEnded();
    const [first, stopped] = await t.runs();
    expect({ number: typeof stopped!.processPid, from: stopped!.runnerProfileJson?.inheritedProcessIdentityRunId }).toEqual({ number: "number", from: first!.id });
    await as(t.owner).write("Only April, please.");
    await heardOnce("Only April, please.", "the same");
    expect(await outcome(), await report()).toEqual(["succeeded", "cancelled", "succeeded"]);
  }, 500_000);

  // The sandbox is slow: the server has sent the order to start the Runner, got no answer in time, and the Stop is confirmed. By then the journal names
  // what that Runner was to do, so nobody can say that this start did nothing: nothing is put back in the empty place. The order arrives after all,
  // when the next start is about to launch its own Runner. The late one holds the port; the same run ends it and launches again, which takes about
  // 30 seconds. The message is heard once, and the state that lies aside stays as it is.
  boxIt.each(["the server that has the files", "a server without files"])("is heard once in a new conversation when the order to start the stopped start's Runner arrives late: %s takes the message", async who => {
    let givesUp = () => {}, arrive: (() => Promise<unknown>) | null = null, putBack = false, launched = 0, late = 0;
    const gaveUp = new Promise<void>(done => { givesUp = done; });
    const lateRunners = async () => (await readdir("/proc")).filter(id => /^\d+$/.test(id)).filter(id => { try {
      const args = readFileSync(`/proc/${id}/cmdline`, "utf8").split("\0"); return args[0]!.endsWith("paperclip-runnerd") && args.includes(slow); } catch { return false; } }).length;
    await slowStart("the same", "is whole", () => {
      t.provider.around = async (args, run) => {
        putBack ||= args.some(arg => arg.startsWith("runner-state.put-back-"));
        if (args[2] !== "paperclip-runner-launch") return run();
        if (launched++ === 0) {
          arrive = run;
          // The server waits for the answer up to its own limit. Until then no Stop is confirmed.
          await gaveUp;
          return { exitCode: null, signal: null, stdout: "", stderr: "", timedOut: true };
        }
        if (launched === 2) {
          await arrive!();
          for (const end = Date.now() + 10_000; !late && Date.now() < end;) late = await lateRunners();
        }
        return run();
      };
      return () => launched > 0;
    });
    const stopped = as(t.owner).stop();
    await expect.poll(async () => (await t.runs()).at(-1)!.resultJson?.startupCancellation, { timeout: 30_000 }).toBeTruthy();
    givesUp();
    expect((await stopped).status).toBe(200);
    let other: Awaited<ReturnType<Task["otherServer"]>> | null = null;
    if (who === "a server without files") {
      const end = endWork;
      endWork = async () => {};
      await end();
      other = await t.otherServer({ sharesWork: true });
    }
    await allEnded();
    const { place, aside } = await runnerStates();
    expect([place.length, aside.length]).toEqual([0, 1]);
    const saved = await readFile(aside[0]!, "utf8");
    if (other) void t.say("Only April, please.", {}, other.wakeup).catch(() => undefined); else await as(t.owner).write("Only April, please.");
    await heardOnce("Only April, please.", "a new");
    expect({ putBack, late, unchanged: await readFile(aside[0]!, "utf8") === saved }).toEqual({ putBack: false, late: 1, unchanged: true });
    expect(await outcome(), await report()).toEqual(["succeeded", "cancelled", "succeeded"]);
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

  // The conversation's state is put back only when nobody else could have a hand in it, and what lies in its place by then is never replaced. The one
  // that lies aside stays as it is. `before` runs right before the sandbox puts it back.
  type PutBack = { place: string; aside: string; folder: string; saved: string };
  const changed = (member: string, value: string) => async ({ aside, saved }: PutBack) => writeFile(aside, JSON.stringify({ ...JSON.parse(saved) as object, [member]: value }));
  boxIt.each<[string, "the same" | "a new", { aside?: (at: PutBack) => Promise<unknown>; before?: (at: PutBack) => Promise<unknown>; left: (saved: string) => string | null; asked: number }]>([
    ["half a copy of an earlier try lies beside it", "the same", { before: ({ place, saved }) => writeFile(join(dirname(place), "runner-state.put-back-earlier"), saved.slice(0, 9)), left: saved => saved, asked: 1 }],
    ["another server was faster", "the same", { before: ({ place, saved }) => writeFile(place, saved), left: saved => saved, asked: 1 }],
    ["the one aside was changed after it was read", "a new", { before: ({ aside, saved }) => writeFile(aside, `${saved}\n`), left: () => null, asked: 1 }],
    ["a Runner still works on that folder", "a new", { before: ({ folder }) => runnerOn(folder), left: () => null, asked: 1 }],
    ["the one aside is another run's", "a new", { aside: changed("runId", randomUUID()), left: () => null, asked: 0 }],
    ["the one aside is not settled", "a new", { aside: changed("lifecycle", "ready"), left: () => null, asked: 0 }],
  ])("is heard when the stopped start left its place empty and %s", async (_what, conversation, { aside: change, before, left, asked }) => {
    await stopAtTheMove(held => slowStart("the same", "is whole", held));
    await allEnded();
    const { place: none, aside: [aside] } = await runnerStates(), saved = await readFile(aside!, "utf8");
    expect(none).toEqual([]);
    const at: PutBack = { aside: aside!, saved, folder: "", place: join(dirname(dirname(dirname(aside!))), "runner", "runner-state.json") };
    await change?.(at);
    const seen: { place: string | null; aside: string; ownFile: boolean; replaced: boolean }[] = [], kept = await readFile(at.aside, "utf8");
    t.provider.around = async (args, run) => {
      if (!args.some(arg => arg.startsWith("runner-state.put-back-"))) return run();
      at.folder = args.find(arg => arg.endsWith("/runner"))!;
      await before?.(at);
      const file = (path: string) => stat(path).catch(() => null), there = await file(at.place), lies = await readFile(at.aside, "utf8"), answer = await run();
      await endRunner();
      const copy = await file(at.place), own = await file(at.aside);
      seen.push({ place: await readFile(at.place, "utf8").catch(() => null), aside: await readFile(at.aside, "utf8") === lies ? "as it was" : "changed",
        ownFile: !copy || copy.ino !== own!.ino && copy.nlink === 1, replaced: there !== null && copy?.ino !== there.ino });
      return answer;
    };
    await as(t.owner).write("Only April, please.");
    await heardOnce("Only April, please.", conversation);
    expect(seen).toEqual(Array.from({ length: asked }, () => ({ place: left(saved), aside: "as it was", ownFile: true, replaced: false })));
    if (!asked) expect(await readFile(at.aside, "utf8")).toBe(kept);
    expect(await outcome(), await report()).toEqual(["succeeded", "cancelled", "succeeded"]);
  }, 500_000);

  // The database alone is no proof, and neither is the sandbox. Without both a new conversation answers, in the first run.
  boxIt.each(["the database doesn't say that the start did nothing", "the Runner's state in the sandbox isn't what that start left", "the sandbox is shared"])("begins a new conversation on a server without files when %s", async what => {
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
      if (what === "the sandbox is shared") {
        const [lease] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, slow)), companyId = randomUUID();
        await t.db.insert(companies).values({ id: companyId, name: "Other", issuePrefix: `O${companyId.slice(0, 7)}` });
        await t.db.insert(environmentLeases).values({ ...lease!, id: randomUUID(), companyId, issueId: null, heartbeatRunId: null, executionWorkspaceId: null, status: "released", metadata: {} });
      } else if (!noNote) {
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
