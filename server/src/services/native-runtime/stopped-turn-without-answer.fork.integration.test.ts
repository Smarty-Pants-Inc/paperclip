// Fork: a person stops their own run in the middle of its turn, and its provider doesn't answer any more, with or without its Runner. Then they
// write. Real routes, queue, PostgreSQL, executor, Runner, sandbox files and server passes; the provider and the model are stand-ins, and
// "silent" is a stopped process (SIGSTOP). With PAPERCLIP_CROSS_PROCESS_WORK the server is one of several.
import { readdirSync, readFileSync, readlinkSync } from "node:fs";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, expect, vi } from "vitest";
import { heartbeatRunEvents } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { startSharedServerWork } from "../../__tests__/helpers/shared-server-work.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { issueRoutes } from "../../routes/issues.js";
import { currentControllerBootId } from "../controller-process-identity.js";
import { recordWarmSessionOwnerClosed } from "./native-restart-recovery.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;

describeEmbeddedPostgres("a message after a person's Stop of a turn that gives no answer", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Task, frozen: number[] = [], endWork = async () => {};
  afterEach(async () => {
    for (const pid of frozen.splice(0)) try { process.kill(pid, "SIGCONT"); } catch { /* already gone */ }
    await endWork();
    endWork = async () => {};
    await t?.close();
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", undefined);
  });

  /** The box's processes with this in their command line neither answer nor end. */
  function silence(named: string) {
    const network = readlinkSync(`/proc/${[...t.boxes.values()].at(-1)!.pid}/ns/net`);
    const found = readdirSync("/proc").filter(id => /^\d+$/.test(id)).filter(id => {
      try { return readlinkSync(`/proc/${id}/ns/net`) === network && readFileSync(`/proc/${id}/cmdline`, "utf8").includes(named); } catch { return false; }
    }).map(Number);
    expect(found, named).not.toEqual([]);
    for (const pid of found) process.kill(pid, "SIGSTOP");
    frozen.push(...found);
  }

  /** The board's own routes, as the signed-in person. */
  function owner() {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: false,
      memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }] } as never; next(); });
    app.use("/api", agentRoutes(t.db), issueRoutes(t.db, {} as never, { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    return {
      stop: (runId: string) => request(app).post(`/api/heartbeat-runs/${runId}/cancel`).send({}).then(answer => expect(answer.status, JSON.stringify(answer.body)).toBeLessThan(300)),
      write: (body: string) => request(app).post(`/api/issues/${t.issueId}/comments`).send({ body }).then(answer => expect(answer.status, JSON.stringify(answer.body)).toBeLessThan(300)),
    };
  }
  const report = async () => JSON.stringify({ runs: (await t.runs()).map(run => [run.status, run.errorCode, run.error?.slice(0, 200)]), opens: await t.opens(),
    holds: (await t.holds()).map(hold => [hold.cause, hold.status, hold.outcome]) });

  boxIt.each((["the provider and its Runner are silent", "only the provider is silent", "the provider ends its turn 20 seconds late"] as const)
    .flatMap(what => [[what, "one server", false], [what, "one of several servers", true]] as const))("is heard once, by itself: %s (%s)", async (what, _servers, shared) => {
    const late = what.endsWith("late"), words = "Only April, please.";
    t = await refusingSandboxTask(fixture);
    // Only now: a queue that is made in this mode first waits for the table of plug-ins that index.ts keeps.
    if (shared) vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    t.provider.reopenRecordedFolder = true;
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" })).closed, { timeout: 60_000, interval: 100 }).toBe(1);
    await recordWarmSessionOwnerClosed(t.db, { companyId: t.companyId, runId: first!.id, controllerBootId: currentControllerBootId() });
    await t.holdTurnOfNextProvider(late ? ["--interrupt-terminal-delay-ms", "20000"] : []);
    await t.say("Check the ledger too.");
    void t.heartbeat.resumeQueuedRuns();
    const running = async () => (await t.runs()).at(-1)!;
    await expect.poll(async () => (await t.db.select({ type: heartbeatRunEvents.eventType }).from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, (await running()).id)))
      .some(event => event.type === "turn.accepted"), { timeout: 60_000 }).toBe(true);
    const stopped = await running();
    if (!late) silence("pi-app-server-proxy");
    if (what.includes("Runner")) silence("paperclip-runnerd");
    endWork = await startSharedServerWork(t.db, t.heartbeat, t.pluginWorkerManager, fixture.current.temporary.connectionString);
    await owner().stop(stopped.id);
    await owner().write(words);
    await expect.poll(() => t.heard(words), { timeout: 90_000, interval: 250 }).toBe(1).catch(async error => { throw new Error(`${error.message}\n${await report()}`); });
    // A turn that ends by itself is not cut off: the conversation goes on. That stand-in holds every turn, so the message's own doesn't end.
    if (late) expect(new Set((await t.opens()).map(open => open.thread)).size, await report()).toBe(1);
    else await expect.poll(async () => (await running()).status, { timeout: 60_000 }).toBe("succeeded").catch(async error => { throw new Error(`${error.message}\n${await report()}`); });
    expect(await t.heard(words), await report()).toBe(1);
  }, 400_000);
});
