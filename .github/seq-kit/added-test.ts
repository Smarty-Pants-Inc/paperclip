// Fork: a person presses Stop on a task's run. While that turn is still ending, the task is paused, and then it is resumed. The Resume takes up what
// the Pause interrupted. This turn was not interrupted by the Pause: a person had stopped it, and it waits for that person.
// The turn ends as a real Pi turn does after a Stop: completed. The test decides when, so the Resume comes before that end or after it.
// Real routes, queue, workers, executor, Runner, store and PostgreSQL. The provider of the sandbox and the model are stand-ins.
import { createHash } from "node:crypto";
import { existsSync } from "node:fs";
import { chmod, mkdir, readFile, rename, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, expect, vi } from "vitest";
import { agentWakeupRequests, heartbeatRunEvents, heartbeatRuns, issues, provisionProcessWorkClaims, type Db } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/error-handler.js";
import { agentRoutes } from "../../routes/agents.js";
import { issueTreeControlRoutes } from "../../routes/issue-tree-control.js";
import { registerControllerInstanceDb, registerControllerInstanceLeaseWork, resetControllerInstanceLeaseForTests } from "../controller-instance-lease.js";
import { startCrossProcessWork } from "../cross-process-work.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { createRunStartHandover, registerRunStartHandover } from "../run-start-handover.js";
import { registerNativeCancellationDelivery } from "./native-cancellation-delivery.js";
import { registerNativeCommandTopics } from "./native-command-delivery.js";
import { sha256DirectoryTree } from "./native-session-executor.js";
import { canonicalProviderPackJson } from "./remote-provider-pack-verification.js";

const HELD = "Check April.";

/** Stands in front of the stand-in model, in its sealed pack. It holds one turn, confirms every Stop of it, and ends it, completed, when it is let go. */
async function holdOneTurn(pack: string) {
  const signs = `${pack}-turn`, driver = join(pack, "dist/cli/pi-app-server-proxy.cjs"), manifest = join(pack, "provider-pack.json");
  await mkdir(signs);
  await rename(driver, join(pack, "dist/cli/model.cjs"));
  await writeFile(driver, `
const { spawn } = require("node:child_process");
const { existsSync, writeFileSync } = require("node:fs");
const { join } = require("node:path");
const { createInterface } = require("node:readline");
const signs = ${JSON.stringify(signs)}, held = signs + "/held", letGo = signs + "/let-go";
const model = spawn(process.execPath, [join(__dirname, "model.cjs"), ...process.argv.slice(2)], { stdio: ["pipe", "inherit", "inherit"] });
const give = frame => process.stdout.write(JSON.stringify(frame) + "\\n");
let turn, threadId, ending;
const says = (id, phase, text) => give({ method: "item/completed", params: { threadId, turnId: turn.id, item: { id, type: "agentMessage", phase, text } } });
createInterface({ input: process.stdin }).on("line", line => {
  const { id, method, params } = JSON.parse(line);
  if (method === "turn/start" && JSON.stringify(params.input).includes(${JSON.stringify(HELD)}) && !existsSync(held)) {
    writeFileSync(held, "");
    turn = { id: "held-turn" }; threadId = params.threadId;
    give({ id, result: { turn } });
    give({ method: "turn/started", params: { threadId, turn } });
    says("held-words", "commentary", "April looks right so far.");
    return;
  }
  if (method === "turn/interrupt" && turn) {
    give({ id, result: {} });
    ending ??= setInterval(() => {
      if (!existsSync(letGo)) return;
      clearInterval(ending);
      says("held-end", "final_answer", "Stopped.");
      give({ method: "turn/completed", params: { threadId, turn: { ...turn, status: "completed" } } });
      turn = undefined;
    }, 50);
    return;
  }
  model.stdin.write(line + "\\n");
});
process.stdin.on("end", () => model.stdin.end());
model.on("exit", code => process.exit(code ?? 0));
`, { mode: 0o755 });
  await chmod(driver, 0o755);
  const digest = (text: string | Buffer) => `sha256:${createHash("sha256").update(text).digest("hex")}`;
  const sealed = JSON.parse(await readFile(manifest, "utf8"));
  sealed.payload.artifacts.piProxy.sha256 = digest(await readFile(driver));
  sealed.payload.distDigest = sha256DirectoryTree(join(pack, "dist"));
  sealed.digest = digest(canonicalProviderPackJson(sealed.payload));
  await writeFile(manifest, JSON.stringify(sealed));
  return { isHeld: () => existsSync(join(signs, "held")), letGo: () => writeFile(join(signs, "let-go"), "") };
}

/** The server's own work, as its start registers it, in one process or as one of several. */
async function serverWork(db: Db, heartbeat: Awaited<ReturnType<typeof refusingSandboxTask>>["heartbeat"], several: boolean, databaseUrl: string) {
  const can = () => true, undo: (() => unknown)[] = [];
  const work = createDeliveryWorkCoordinator({ owner: db, crossProcessQueues: several, canRun: can, onError: () => undefined } as never);
  if (several) {
    await provisionProcessWorkClaims(db);
    registerControllerInstanceDb(db);
    await registerControllerInstanceLeaseWork(db, work).ready;
    const starts = createRunStartHandover({ db, coordinator: work, crossProcessWork: true, canDispatch: can });
    registerRunStartHandover(starts);
    await starts.ready;
    await starts.begin();
    await waitForCondition("this server to be let in", async () => starts.isReady(), 30_000);
    undo.push(() => registerRunStartHandover(null), registerNativeCommandTopics(db), await startCrossProcessWork(db, databaseUrl));
  }
  await registerNativeCancellationDelivery(db, work, { personStopRunCancellation: heartbeat }).ready;
  const all = heartbeat as unknown as Record<string, (...args: unknown[]) => { ready?: Promise<unknown> }>;
  const early = all.registerQueuedRunDispatchWork!(work, can);
  for (const name of ["registerDeferredReceiptWork", "registerIssueStateRecoveryWork", "registerScheduledRetryCancellationWork", "registerNativeWorkspaceFinalizationWork",
    "registerNativeEnvironmentSettlementWork", "registerNativeRunProjectionWork", "registerNativeResultCommitWork", "registerNativeStatusReassessmentWork", "registerNativePendingEffectWork"]) {
    await all[name]!(work, can).ready;
  }
  await all.registerRunDispatchWork!(work, can, early).ready;
  return async () => { await work.stop(); for (const end of undo) await end(); if (several) resetControllerInstanceLeaseForTests(); };
}

describeEmbeddedPostgres("Stop, then a Pause of the task, then Resume", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>> | undefined, stopWork: (() => Promise<void>) | undefined, letGo: (() => Promise<void>) | undefined;
  afterEach(async () => {
    await letGo?.();
    // The cases share one database, and no server of the next one may take this task up.
    await t?.db.update(issues).set({ status: "cancelled" }).where(eq(issues.id, t.issueId));
    await t?.heartbeat.drainActiveRunExecutions();
    await stopWork?.();
    await t?.close();
    t = stopWork = letGo = undefined;
    for (const name of ["PAPERCLIP_CROSS_PROCESS_WORK", "PAPERCLIP_SERVER_ROLE", "HEARTBEAT_SCHEDULER_ENABLED"]) vi.stubEnv(name, undefined);
  });

  boxIt.each([true, false].flatMap(tick => ([["before", "one server", false], ["after", "one server", false], ["before", "shared work", true], ["after", "shared work", true]] as const).map(row => [...row, tick] as const)))(
    "the model does not hear the stopped work again (Resume %s the stopped turn's end, %s, shared %s, wake affected agents ticked %s)", async (order, _where, several, tick) => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", String(several));
    vi.stubEnv("PAPERCLIP_SERVER_ROLE", several ? "controller" : "all");
    vi.stubEnv("HEARTBEAT_SCHEDULER_ENABLED", "true");
    const task = t = await refusingSandboxTask(fixture), { db, companyId, issueId, owner } = task;
    task.provider.reopenRecordedFolder = true;
    const turn = await holdOneTurn(process.env.PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH!);
    letGo = turn.letGo;
    stopWork = await serverWork(db as unknown as Db, task.heartbeat, several, fixture.current.temporary.connectionString);
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", userId: owner, source: "local_implicit", isInstanceAdmin: true, companyIds: [companyId] } as never; next(); });
    app.use("/api", agentRoutes(db as unknown as Db, { pluginWorkerManager: task.pluginWorkerManager }), issueTreeControlRoutes(db as unknown as Db, { pluginWorkerManager: task.pluginWorkerManager }));
    app.use(errorHandler);
    const press = async (path: string, body: object = {}) => {
      const answer = await request(app).post(`/api${path}`).send(body);
      expect(answer.status, `${path}: ${JSON.stringify(answer.body).slice(0, 400)}`).toBeLessThan(300);
      return answer.body;
    };

    await task.say("Check March.");
    expect((await task.drain()).at(-1)).toMatchObject({ status: "succeeded" });
    await task.say(HELD);
    void task.heartbeat.resumeQueuedRuns();
    await waitForCondition("the turn to be at work", async () => turn.isHeld() && (await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.runId, (await task.runs()).at(-1)!.id), eq(heartbeatRunEvents.eventType, "turn.started")))).length > 0, 90_000);
    const stopped = (await task.runs()).at(-1)!.id, run = async () => (await task.runs()).find(one => one.id === stopped)!;
    const heardBefore = (await task.turns()).length;

    expect(await press(`/heartbeat-runs/${stopped}/cancel`), "the Stop only ends the turn").toMatchObject({ status: "running" });
    const { hold } = await press(`/issues/${issueId}/tree-holds`, { mode: "pause" });
    expect(await run(), "the Pause found the turn still ending").toMatchObject({ status: "running", resultJson: { personStop: { userId: owner }, treeHoldTurnStop: { holdId: hold.id } } });
    const resume = () => press(`/issues/${issueId}/tree-holds/${hold.id}/release`, { metadata: { wakeAgents: tick } });
    if (order === "before") await resume();
    await turn.letGo();
    await waitForCondition("the stopped run to end", async () => (await run()).status !== "running", 90_000);
    expect((await run()).status, "a stopped turn is completed").toBe("succeeded");
    await task.heartbeat.drainActiveRunExecutions();
    if (order === "after") await resume();

    // Whatever the Resume started is given the time to reach the model. Without a start there is nothing to wait for but these looks of the server.
    const resumes = () => db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.reason, "issue_tree_resumed"),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`));
    for (let look = 0; look < 3 || (await resumes()).length > 0 && look < 60 && (await task.runs()).at(-1)!.status !== "succeeded"; look++) {
      await task.drain();
      await new Promise(done => setTimeout(done, 1_000));
    }
    const runs = await task.runs();
    process.stdout.write(`LEFT Resume ${order} the turn's end, shared ${several}, tick ${tick}: startedAgain=${runs.length - 2} heardAgain=${(await task.turns()).length - heardBefore} resumes=${(await resumes()).length}\n`);
    expect({ resumes: (await resumes()).length, runs: runs.length, heardAgain: (await task.turns()).length - heardBefore },
      JSON.stringify(runs.map(one => [one.status, one.errorCode, one.contextSnapshot?.wakeReason]))).toEqual({ resumes: 0, runs: 2, heardAgain: 0 });
  }, 300_000);
});
