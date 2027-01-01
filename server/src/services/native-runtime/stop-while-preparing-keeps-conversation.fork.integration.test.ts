// Fork: a person's Stop while the start is still being prepared (its pack is unpacked, or it pauses between two tries of that)
// leaves the task and its conversation as they were. Real Stop route, queue, worker, PostgreSQL, executor, Runner and tar. The
// sandbox provider and the model are stand-ins. So does a Pause, twice, before the run of her answer to a card has begun.
import { fork } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, expect, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, companyMemberships, environmentLeases, heartbeatRunEvents, heartbeatRuns, issueComments, issues, issueThreadInteractions,
  nativeHarnessBackups, nativeRunFinalizations, nativeRunnerCheckpoints, type Db } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { agentLifecycleDeliveryTask } from "../../modules/agent-lifecycle/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { getStorageService } from "../../storage/index.js";
import { createStorageService } from "../../storage/service.js";
import { createLifecycleDriver } from "../agent-lifecycle-driver.js";
import { startAgentLifecycle } from "../agent-lifecycle.js";
import { startCrossProcessWork } from "../cross-process-work.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { registerEnvironmentCleanupWork } from "../environment-cleanup-work.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { PREDECESSOR_WAIT_ENDED } from "../native-local-process-stop.js";
import { PROCESS_IDENTITY_RECORDED, PROCESS_START_REQUESTED } from "../native-process-start-events.js";
import { registerWorkspaceRecoveryWork } from "../workspace-recovery-work.js";
import { registerNativeCommandTopics } from "./native-command-delivery.js";
import { giveBackClaimOfStoppedStart, nativeRunAskedForNoRunner } from "./stopped-before-runner.fork.js";

// A server waits seven minutes for a Runner that went away. One case here takes a Runner away.
vi.mock("./native-runner-recovery-contract.js", async original => ({ ...await original<typeof import("./native-runner-recovery-contract.js")>(), REMOTE_RUNNER_RECONNECT_GRACE_MS: 3_000 }));

type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;
type Run = typeof heartbeatRuns.$inferSelect;
const STOPPED = "Check April too.", NEXT = "Only April, please.";

describeEmbeddedPostgres("a person's Stop while the start is still being prepared", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Task, letGo = () => {}, stopServer = async () => {}, work: ReturnType<typeof createDeliveryWorkCoordinator>;

  /** One case on a task of its own. It ends here and not in a hook: the fixture closes the database before any hook of ours. */
  async function onTask(body: () => Promise<void>) {
    t = await refusingSandboxTask(fixture);
    const manager = t.pluginWorkerManager as unknown as { call: (plugin: string, method: string, params: any) => Promise<unknown> }, { call } = manager;
    manager.call = async (plugin, method, params) => {
      if (method !== "environmentReleaseLease") return call(plugin, method, params);
      // As the real plug-ins: a box in which no Runner lives is stopped when it is released, and the answer says so.
      const id = params.providerLeaseId ?? params.lease?.providerLeaseId, box = t.boxes.get(id);
      if (!box || box.runners()) return undefined;
      box.halt();
      return { state: "stopped", providerLeaseId: id };
    };
    try { await body(); }
    finally {
      letGo();
      letGo = () => {};
      await stopServer();
      // The background work looks at every task: what a failed case left open must not run in the next one.
      await t.db.update(agents).set({ status: "paused" }).where(eq(agents.id, t.agentId));
      await t.close();
    }
  }
  const own = process.env.PAPERCLIP_CROSS_PROCESS_WORK;
  afterEach(() => { letGo(); if (own === undefined) delete process.env.PAPERCLIP_CROSS_PROCESS_WORK; else process.env.PAPERCLIP_CROSS_PROCESS_WORK = own; });

  /** The server's own background work, as index.ts registers it. */
  async function startServer() {
    work = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: () => undefined });
    const run = () => true, { heartbeat } = t;
    const passes = [
      registerEnvironmentCleanupWork(t.db, work, { canRun: run, minimumSpacingMs: 1_000,
        sweepPending: async backoffMs => { await heartbeat.sweepPendingCleanupLeases({ backoffMs }); } }),
      registerWorkspaceRecoveryWork(t.db, work, environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }),
        heartbeat.resumeRemoteStopComments, run),
      heartbeat.registerResidualRecoveryWork(work, run), heartbeat.registerIssueStateRecoveryWork(work, run),
      heartbeat.registerDeferredReceiptWork(work, run), heartbeat.registerRunDispatchWork(work, run),
      heartbeat.registerScheduledRetryCancellationWork(work, run), heartbeat.registerNativeWorkspaceFinalizationWork(work, run),
      heartbeat.registerNativeEnvironmentSettlementWork(work, run), heartbeat.registerNativeResultCommitWork(work, run),
      heartbeat.registerUnsafeWorkspaceExportWork(work, run), heartbeat.registerCancelledWorkspacePreservationWork(work, run)];
    await Promise.all(passes.map(pass => pass.ready));
    stopServer = async () => { stopServer = async () => {}; await work.stop(); };
  }

  /** The board's own Stop route, as the signed-in person. */
  const stop = (runId: string) => {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: false } as never;
      next();
    });
    app.use("/api", agentRoutes(t.db, { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    return request(app).post(`/api/heartbeat-runs/${runId}/cancel`).send({}).then(response => response);
  };

  /** The same press on another server of this instance: a process of its own, that knows this one's starts and Stops from the database only. */
  async function anotherServer() {
    // The two tell each other of their work, as index.ts sets it up. Nothing here takes up a Stop that arrives that way.
    const database = fixture.current.temporary.connectionString, unregister = registerNativeCommandTopics(t.db), endSharing = await startCrossProcessWork(t.db, database);
    const child = fork(fileURLToPath(new URL("../../__tests__/helpers/stop-route-server.fork.ts", import.meta.url)), [], {
      execArgv: ["--import", fileURLToPath(new URL("../../../node_modules/tsx/dist/loader.mjs", import.meta.url))],
      env: { ...process.env, PAPERCLIP_CROSS_PROCESS_WORK: "true" } });
    child.send({ database, companyId: t.companyId, userId: t.owner });
    const [{ port, bootId }] = await once(child, "message") as [{ port: number; bootId: string }];
    return { bootId, stop: async (runId: string) => {
      const response = await fetch(`http://127.0.0.1:${port}/api/heartbeat-runs/${runId}/cancel`, { method: "POST", headers: { "content-type": "application/json" }, body: "{}" });
      return { status: response.status, body: await response.json() as unknown };
    }, close: async () => { const ended = once(child, "exit"); child.disconnect(); await ended; await endSharing(); unregister(); } };
  }

  /** An answered and saved turn that wrote a file, and then a new pack: the next start has to unpack it. */
  async function firstTurn(words?: string): Promise<Run> {
    await t.writeMonthOnNextTurn();
    if (words) await t.say(words);
    const [first] = words ? await t.drain() : await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select({ status: nativeHarnessBackups.status }).from(nativeHarnessBackups)
      .where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status), { timeout: 15_000 }).toContain("current");
    await startServer();
    await t.upgradePack();
    return first!;
  }

  type Moment = "in the pause between two tries" | "while the pack is unpacked" | "while the pack is sent";
  /** A start that has come to that moment and stays there. */
  async function preparing(moment: Moment, write: () => Promise<unknown> = () => t.say(STOPPED)) {
    let tries = 0, release!: () => void;
    const over = new Promise<void>(resolve => { release = resolve; });
    letGo = release;
    const manager = t.pluginWorkerManager as unknown as { call: (plugin: string, method: string, params: any) => Promise<unknown> }, { call } = manager;
    if (moment === "in the pause between two tries") t.provider.refusePack = phase => phase === "extract" && ++tries <= 2;
    else manager.call = async (plugin, method, params) => {
      const step = moment === "while the pack is sent" ? method === "environmentSyncIn" && JSON.stringify(params.operations).includes("provider-pack")
        : method === "environmentExecute" && params.args?.[1]?.includes("tar --zstd --ignore-zeros");
      if (step && !tries++) await over;
      return call(plugin, method, params);
    };
    await write();
    const draining = t.drain();
    await expect.poll(() => tries, { timeout: 60_000 }).toBe(moment === "in the pause between two tries" ? 2 : 1);
    const run = (await t.runs()).at(-1)!;
    expect(run).toMatchObject({ status: "running", runtimeMode: "native" });
    return { run, draining, release };
  }

  const status = async () => (await t.db.select({ status: issues.status }).from(issues).where(eq(issues.id, t.issueId)))[0]!.status;
  const events = async (runId: string) => (await t.db.select({ type: heartbeatRunEvents.eventType }).from(heartbeatRunEvents)
    .where(eq(heartbeatRunEvents.runId, runId))).map(event => event.type);
  const folderOf = (run: Run) => (run.runnerProfileJson as any)?.remoteWorkspace?.remoteCwd as string;

  /** What a failed expectation shows. */
  async function report() {
    const lines = (await t.runs()).map(run => `${run.status} ${run.errorCode ?? "-"} session=${run.nativeSessionId} folder=${folderOf(run)}`);
    return [...lines, `task=${await status()}`, `holds=${JSON.stringify((await t.holds()).map(hold => [hold.cause, hold.status, hold.ownerType]))}`,
      `opens=${JSON.stringify(await t.opens())}`, `turns=${JSON.stringify((await t.turns()).map(turn => turn.before))}`].join("\n");
  }

  /** Whether the server that prepares the run has acknowledged the Stop that is written on it. */
  const told = async (runId: string) => ((await t.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!.resultJson?.nativeCancellation as { dispatchState?: string } | undefined)?.dispatchState;

  /** The Stop ended the run, and left no card, no blocked task and no process. */
  async function expectNothingLeft(run: Run) {
    const seen = await report();
    expect.soft((await t.runs()).find(row => row.id === run.id)!.status, seen).toBe("cancelled");
    expect.soft(await status(), seen).toBe("in_progress");
    expect.soft(await t.holds(), seen).toEqual([]);
    expect.soft(await events(run.id)).not.toContain(PROCESS_START_REQUESTED);
    expect.soft([...t.boxes.values()].map(box => box.runners()), "Runners in the boxes").toEqual([...t.boxes.values()].map(() => 0));
  }

  async function answered(words: string, timeout = 90_000) {
    const since = Date.now();
    await expect.poll(() => t.heard(words), { timeout, interval: 100 }).toBeGreaterThan(0).catch(() => undefined);
    const waited = Date.now() - since;
    await expect.poll(async () => (await t.runs()).at(-1)!.status, { timeout: 30_000 }).toBe("succeeded").catch(() => undefined);
    return waited;
  }

  /** The same conversation with all of its turns, the same folder with its file, and every message heard once. */
  async function expectKept(first: Run) {
    const seen = await report(), last = (await t.runs()).at(-1)!, opens = await t.opens();
    expect.soft(last.status, seen).toBe("succeeded");
    expect.soft(last.nativeSessionId, seen).toBe(first.nativeSessionId);
    expect.soft(new Set(opens.map(open => open.thread)).size, seen).toBe(1);
    expect.soft((await t.turns()).map(turn => turn.before), seen).toEqual([0, 1]);
    expect.soft(folderOf(last), seen).toBe(folderOf(first));
    const box = [...t.boxes.values()].at(-1)!;
    expect.soft(readFileSync(join(box.outside(folderOf(last)), "month.txt"), "utf8"), "the file of the turn before").toBe("March");
    expect.soft((await t.runs()).length, seen).toBe(3);
    expect.soft(await t.heard(STOPPED), "the stopped message, as one that was not answered").toBeLessThanOrEqual(1);
    expect(await t.heard(NEXT), seen).toBe(1);
  }

  boxIt.each([
    ["in the pause between two tries", "afterwards"], ["in the pause between two tries", "at once"],
    ["while the pack is unpacked", "afterwards"], ["while the pack is unpacked", "at once"],
  ] as const)("%s: the task stands as before, and the person's next message, written %s, goes on in the conversation", (moment, when) => onTask(async () => {
    const first = await firstTurn();
    const { run, draining, release } = await preparing(moment);
    const pressed = stop(run.id);
    if (when === "at once") {
      await expect.poll(async () => (await t.runs()).find(row => row.id === run.id)!.resultJson?.startupCancellation, { timeout: 15_000 }).toBeTruthy();
      await t.say(NEXT);
    }
    release();
    expect((await pressed).status).toBe(200);
    await draining;
    if (when === "afterwards") {
      await expectNothingLeft(run);
      await t.say(NEXT);
    }
    expect.soft(await answered(NEXT), "ms until the message was heard").toBeLessThan(20_000);
    await expectKept(first);
    expect(await t.holds()).toEqual([]);
  }), 240_000);

  // Seed a plain confirmation with one held message. From the press on the card onwards use the board routes and check what the Runner gives the model.
  boxIt.each(["accept", "reject", "withdraw"] as const)("%s a card while a different start prepares, then Stop", action => onTask(async () => {
    const { db, issueId, companyId, agentId, owner } = t;
    await db.update(issues).set({ scope: "chat", conversationAgentId: agentId, conversationUserId: owner, conversationState: "active" }).where(eq(issues.id, issueId));
    const first = await firstTurn();
    const [held] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: owner, body: "Check the north bed." }).returning();
    const [card] = await db.insert(issueThreadInteractions).values({ companyId, issueId, createdByAgentId: agentId, sourceRunId: first.id,
      kind: "request_confirmation", title: "Dig the north bed?", continuationPolicy: "wake_assignee", status: "pending",
      payload: { version: 1, prompt: "Dig the north bed?" } }).returning();
    const cardHolds = { [held!.id]: { issueId, cardId: card!.id, opening: { userId: owner } } };
    await db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({ cardHolds })}::jsonb` }).where(eq(heartbeatRuns.id, first.id));
    const { run, draining, release } = await preparing("while the pack is unpacked");
    const app = express();
    app.use(express.json(), (req, _res, next) => { req.actor = { type: "board", userId: owner, source: "session", companyIds: [companyId] } as never; next(); });
    app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(t.controller))), errorHandler);
    const press = (how: string) => request(app).post(`/api/issues/${issueId}/interactions/${card!.id}/${how}`).send({});
    try {
      const response = await press(action);
      expect(response.status, JSON.stringify(response.body)).toBe(200);
      if (action === "withdraw") expect((await press("accept")).status).toBe(409);
      const pressed = stop(run.id);
      await expect.poll(async () => (await t.runs()).find(row => row.id === run.id)?.resultJson?.startupCancellation, { timeout: 15_000 }).toBeTruthy();
      release();
      expect((await pressed).status).toBe(200);
    } finally { release(); await draining; }
    await t.say(NEXT);
    await expect.poll(async () => { await t.drain(); return t.heard(NEXT); }, { timeout: 90_000 }).toBe(1);
    await t.drain();
    expect((await t.runs()).find(row => row.id === run.id)?.resultJson?.personStop).toMatchObject({ returned: expect.arrayContaining([held!.id]) });
    const turns = (await t.turns()).slice(1).map(turn => turn.text!.replaceAll('\\"', '"'));
    const decisions = turns.filter(text => text.includes(card!.id)).flatMap(text => [...text.matchAll(/"status":"(accepted|rejected)"/g)].map(match => match[1]));
    expect(decisions, await report()).toEqual(action === "withdraw" ? [] : [action === "accept" ? "accepted" : "rejected"]);
  }), 240_000);

  boxIt("does so too when the unpacking outlasts the press, which then says that the Stop is recorded", () => onTask(async () => {
    const first = await firstTurn();
    const { run, draining, release } = await preparing("while the pack is unpacked");
    const pressed = await stop(run.id);
    expect(pressed.status).toBe(409);
    expect(pressed.body.code).toBe("native_stop_pending");
    release();
    await draining;
    await expect.poll(async () => (await t.runs()).find(row => row.id === run.id)!.status, { timeout: 60_000 }).toBe("cancelled");
    await expectNothingLeft(run);
    await t.say(NEXT);
    expect.soft(await answered(NEXT), "ms until the message was heard").toBeLessThan(20_000);
    await expectKept(first);
  }), 240_000);

  boxIt("does so too when the run before left no process number to inherit", () => onTask(async () => {
    const first = await firstTurn();
    await t.db.update(heartbeatRuns).set({ processPid: null, processGroupId: null, processStartedAt: null }).where(eq(heartbeatRuns.id, first.id));
    const { run, draining } = await preparing("in the pause between two tries");
    expect(run.processPid).toBeNull();
    expect((await stop(run.id)).status).toBe(200);
    await draining;
    await expectNothingLeft(run);
    await t.say(NEXT);
    expect.soft(await answered(NEXT), "ms until the message was heard").toBeLessThan(20_000);
    await expectKept(first);
  }), 240_000);

  boxIt("holds nothing back in a task whose very first start was stopped", () => onTask(async () => {
    await startServer();
    const { run, draining, release } = await preparing("while the pack is sent");
    const pressed = stop(run.id);
    await expect.poll(async () => (await t.runs())[0]!.resultJson?.startupCancellation, { timeout: 15_000 }).toBeTruthy();
    release();
    expect((await pressed).status).toBe(200);
    await draining;
    await expectNothingLeft(run);
    await t.say(NEXT);
    expect.soft(await answered(NEXT), "ms until the message was heard").toBeLessThan(20_000);
    const seen = await report();
    expect((await t.runs()).map(row => row.status), seen).toEqual(["cancelled", "succeeded"]);
    expect((await t.turns()).map(turn => turn.before), seen).toEqual([0]);
  }), 240_000);

  // The Stop is on record, and the step it stopped ends in the same moment: the start comes to its last check before the Runner. The
  // two race, so five tasks try it. Without the rule about 7 of 10 starts ended as failed.
  boxIt.each([1, 2, 3, 4, 5])("ends the run as stopped when the Stop comes right before the Runner is asked for (%i of 5)", () => onTask(async () => {
    await startServer();
    const { run, draining, release } = await preparing("while the pack is sent");
    const pressed = stop(run.id);
    for (let recorded = false; !recorded;) recorded = (await t.db.select({ is: sql<boolean>`coalesce(${heartbeatRuns.resultJson} ? 'startupCancellation', false)` })
      .from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id)))[0]!.is;
    release();
    expect((await pressed).status).toBe(200);
    await draining;
    await expectNothingLeft(run);
  }), 120_000);

  // The Stop is written on the run, and the server that prepares the run has not heard of it. The start is refused in that moment. The
  // claim of its executor stayed standing for about 40 seconds more, and the next message waited for it. The same moment on one server
  // is played in startup-stop-keeps-conversation.
  boxIt("answers the next message at once when the start was refused before the server heard of the Stop: a press on another server", () => onTask(async () => {
    process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true";
    const first = await firstTurn(), other = await anotherServer();
    const { run, draining, release } = await preparing("while the pack is sent");
    const thisRun = eq(nativeRunFinalizations.runId, run.id), claim = async () => (await t.db.select().from(nativeRunFinalizations).where(thisRun))[0]!;
    const mine = await claim();
    expect(mine.leaseOwner).not.toBeNull();
    expect(other.bootId).not.toBe(mine.controllerBootId);
    try {
      const pressed = other.stop(run.id);
      // The press waits for this server, which nobody has told.
      await expect.poll(() => told(run.id), { timeout: 20_000 }).toBe("pending");
      release();
      const since = Date.now(), answer = await pressed;
      expect.soft(answer.status, JSON.stringify(answer.body)).toBe(200);
      expect.soft(Date.now() - since, "ms until the press was answered").toBeLessThan(10_000);
    } finally { await other.close(); }
    await draining;
    expect.soft((await claim()).leaseOwner).toBeNull();
    await expectNothingLeft(run);
    // Only that executor's own claim, and only of a start that asked for no Runner.
    const own = { leaseOwner: mine.leaseOwner!, attempt: mine.attempt }, stands = { phase: "observed", ...own, leaseExpiresAt: new Date(Date.now() + 60_000) };
    for (const [what, row, event] of [["another controller's", { ...stands, leaseOwner: "another" }, false], ["a later try's", { ...stands, attempt: own.attempt + 1 }, false],
      ["one that asked for a Runner", stands, true]] as const) await t.db.transaction(async tx => {
      await tx.update(nativeRunFinalizations).set(row).where(thisRun);
      if (event) await tx.insert(heartbeatRunEvents).values({ companyId: t.companyId, runId: run.id, agentId: t.agentId, seq: 1_000_000, eventType: PROCESS_START_REQUESTED });
      expect(await giveBackClaimOfStoppedStart(tx as unknown as typeof t.db, run, own), what).toBe(false);
      tx.rollback();
    }).catch((error: Error) => { if (error.constructor.name !== "TransactionRollbackError") throw error; });
    await t.say(NEXT);
    expect.soft(await answered(NEXT), "ms until the message was heard").toBeLessThan(20_000);
    await expectKept(first);
  }), 300_000);

  // The start takes over the warm Runner of the turn before and has asked for it. That Runner is gone in this moment, and a press comes in
  // too. The start then asks for a new Runner and is refused. It asked for a Runner once, so what that one did is unknown: the run fails
  // as before, and the next message begins a new conversation. But its executor is at its end, so its claim is given back at once.
  boxIt.each([["one server", false], ["a press on another server", true]] as const)("gives the claim back at once when a Stop comes between a warm Runner that had closed and the new one: %s", (_what, elsewhere) => onTask(async () => {
    if (elsewhere) process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true"; else delete process.env.PAPERCLIP_CROSS_PROCESS_WORK;
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select({ status: nativeHarnessBackups.status }).from(nativeHarnessBackups)
      .where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status), { timeout: 15_000 }).toContain("current");
    await startServer();
    const other = elsewhere ? await anotherServer() : null, [box] = [...t.boxes.values()];
    // The database keeps the start waiting where it writes down that it asks for its Runner.
    await t.db.execute(sql.raw(`create function hold_request() returns trigger as $$ begin perform pg_advisory_xact_lock(330); return new; end $$ language plpgsql`));
    await t.db.execute(sql.raw(`create trigger hold_request before insert on heartbeat_run_events for each row when (new.event_type = '${PROCESS_START_REQUESTED}') execute function hold_request()`));
    const hold = await (t.db as unknown as { $client: { reserve(): Promise<{ unsafe(query: string): Promise<unknown>; release(): void }> } }).$client.reserve();
    await hold.unsafe("select pg_advisory_lock(330)");
    let held = true, asked!: () => void, between = false;
    const goOn = async () => { if (held) { held = false; await hold.unsafe("select pg_advisory_unlock(330)"); hold.release(); } };
    // What it asks of the sandbox after that waits here.
    const over = new Promise<void>(resolve => { asked = resolve; });
    letGo = asked;
    const manager = t.pluginWorkerManager as unknown as { call: (plugin: string, method: string, params: any) => Promise<unknown> }, { call } = manager;
    try {
      await t.say(STOPPED);
      const draining = t.drain();
      await expect.poll(async () => (await t.db.execute(sql`select 1 from pg_locks where locktype = 'advisory' and objid = 330 and not granted`)).length, { timeout: 60_000 }).toBe(1);
      const run = (await t.runs()).at(-1)!, claim = async () => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, run.id)))[0]!;
      expect(run.id).not.toBe(first!.id);
      // The server starts that Runner again for a while. It ends each time, until the server gives this connection up.
      let quiet = 0;
      await expect.poll(() => { if (box!.runners()) { box!.halt(); quiet = 0; } return ++quiet; }, { timeout: 120_000, interval: 250 }).toBeGreaterThan(24);
      manager.call = async (plugin, method, params) => { between = true; await over; return call(plugin, method, params); };
      await goOn();
      await expect.poll(async () => between && (await events(run.id)).includes(PROCESS_START_REQUESTED), { timeout: 60_000 }).toBe(true);
      const pressed = other ? other.stop(run.id) : stop(run.id);
      if (other) await expect.poll(() => told(run.id), { timeout: 20_000 }).toBe("pending");
      else await expect.poll(async () => (await t.runs()).at(-1)!.resultJson?.startupCancellation, { timeout: 20_000 }).toBeTruthy();
      const since = Date.now();
      asked();
      await draining;
      expect.soft(Date.now() - since, "ms until the refused start had ended").toBeLessThan(10_000);
      const seen = await report();
      // On one server the Stop can be acknowledged before or after the start is refused.
      expect.soft(elsewhere ? ["failed"] : ["failed", "cancelled"], seen).toContain((await t.runs()).find(row => row.id === run.id)!.status);
      expect.soft((await claim()).leaseOwner, seen).toBeNull();
      await pressed;
      await t.say(NEXT);
      await answered(NEXT);
      expect(await t.heard(NEXT), await report()).toBe(1);
      expect((await t.runs()).at(-1)!.status, await report()).toBe("succeeded");
    } finally {
      asked();
      await goOn();
      await t.db.execute(sql.raw("drop trigger hold_request on heartbeat_run_events; drop function hold_request()"));
      await other?.close();
    }
  }), 300_000);

  // Who may go on in a task's conversation is not decided by this Stop. Another person's message finds the task as it would be
  // without the stopped start.
  boxIt.each([["after such a Stop", true], ["without one (control)", false]] as const)("another person's next message goes on in the conversation %s", (_what, stopped) => onTask(async () => {
    const first = await firstTurn();
    if (stopped) {
      const { run, draining } = await preparing("in the pause between two tries");
      expect((await stop(run.id)).status).toBe(200);
      await draining;
      await expectNothingLeft(run);
    } else await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
    const person = randomUUID();
    await t.db.insert(authUsers).values({ id: person, name: "Another", email: `${person}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: person, principalType: "user", status: "active", membershipRole: "owner" });
    const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: person, body: NEXT }).returning();
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: person, payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
    await answered(NEXT);
    const seen = await report(), last = (await t.runs()).at(-1)!;
    expect(await t.heard(NEXT), seen).toBe(1);
    expect((await t.turns()).map(turn => turn.before), seen).toEqual([0, 1]);
    expect(last.nativeSessionId, seen).toBe(first.nativeSessionId);
    expect(folderOf(last), seen).toBe(folderOf(first));
  }), 240_000);

  // The other side. The same moment, with one record more: the run has asked for a Runner. What that Runner did is unknown.
  boxIt("holds the task as before when the run has asked for a Runner", () => onTask(async () => {
    const first = await firstTurn();
    const { run, draining } = await preparing("in the pause between two tries");
    await appendHeartbeatRunEvent(t.db, { companyId: t.companyId, runId: run.id, agentId: t.agentId, eventType: PROCESS_START_REQUESTED,
      stream: "system", level: "info", message: "Native execution requested.", payload: {} });
    expect((await stop(run.id)).status).toBe(200);
    await draining;
    const seen = await report();
    expect.soft(await status(), seen).toBe("blocked");
    // The system's own save of that run's files can stand beside it, closed (#3486). A person sees the open one.
    expect.soft((await t.holds()).filter(hold => hold.status === "active").map(hold => hold.cause), seen).toEqual(["native_continuation_requires_reconciliation"]);
    await t.say(NEXT);
    await answered(NEXT);
    expect(await t.heard(NEXT), await report()).toBe(1);
    expect((await t.runs()).at(-1)!.nativeSessionId, await report()).not.toBe(first.nativeSessionId);
  }), 240_000);

  boxIt("counts a run as one that asked for no Runner only when no record says otherwise", () => onTask(async () => {
    await firstTurn();
    const { run, draining } = await preparing("in the pause between two tries");
    expect((await stop(run.id)).status).toBe(200);
    await draining;
    const input = { companyId: t.companyId, runId: run.id }, thisRun = eq(heartbeatRuns.id, run.id);
    expect(await nativeRunAskedForNoRunner(t.db, input)).toBe(true);
    const event = (eventType: string, sourceEventId?: string) => (tx: Db) => tx.insert(heartbeatRunEvents).values({ ...input, agentId: t.agentId,
      seq: 1_000_000, eventType, ...(sourceEventId ? { sourceEventId, sourceInstanceId: randomUUID(), sourceSeq: 1 } : {}) } as never);
    const profile = (value: object) => (tx: Db) => tx.update(heartbeatRuns).set({
      runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} || ${JSON.stringify(value)}::jsonb` }).where(thisRun);
    const contrary: Record<string, (tx: Db) => Promise<unknown>> = {
      "it asked for a Runner": event(PROCESS_START_REQUESTED),
      "a process was recorded": event(PROCESS_IDENTITY_RECORDED),
      "a Runner sent an event": event("harness.diagnostic", randomUUID()),
      "the controller has a journal": tx => tx.insert(nativeRunnerCheckpoints).values({ ...input, issueId: t.issueId, part: "header", material: {} }),
      "its first turn was given out": tx => tx.update(heartbeatRuns).set({
        resultJson: sql`${heartbeatRuns.resultJson} || '{"firstTurnDispatchCommitted":true}'::jsonb` }).where(thisRun),
      "it left a conversation of its own": tx => tx.update(heartbeatRuns).set({ sessionIdAfter: "talk" }).where(thisRun),
      "it has a process number that no run before it had": tx => tx.update(heartbeatRuns).set({ processPid: 4_000_000 }).where(thisRun),
      "it took over another controller's Runner": profile({ nativeControllerRecovery: { schema: "paperclip.native-controller-recovery.v1" } }),
      "the provider starts its Runner as a task": tx => tx.update(environmentLeases).set({
        metadata: sql`coalesce(${environmentLeases.metadata}, '{}'::jsonb) || '{"runnerTaskLease":true}'::jsonb` })
        .where(and(eq(environmentLeases.companyId, t.companyId), eq(environmentLeases.heartbeatRunId, run.id))),
      "it waited for the turn before it, which has a rule of its own": event(PREDECESSOR_WAIT_ENDED),
      "no executor had claimed it, which has a rule of its own": tx => tx.update(nativeRunFinalizations).set({ attempt: 0 }).where(eq(nativeRunFinalizations.runId, run.id)),
      "it never came to the native path": tx => tx.update(heartbeatRuns).set({ runtimeMode: "legacy" }).where(thisRun),
    };
    const answers: Record<string, boolean | string> = {};
    for (const [what, write] of Object.entries(contrary)) {
      await t.db.transaction(async tx => {
        await write(tx as unknown as Db);
        answers[what] = await nativeRunAskedForNoRunner(tx as unknown as Db, input);
        throw new Error("rolled back");
      }).catch(error => { if (error.message !== "rolled back") answers[what] = String(error.cause ?? error); });
    }
    expect(answers).toEqual(Object.fromEntries(Object.keys(contrary).map(what => [what, false])));
    expect(await nativeRunAskedForNoRunner(t.db, input)).toBe(true);
  }), 240_000);

  // The agent has asked with a card, and the run of the person's answer has to wait: another agent is at work in the server's only place. The person
  // pauses the agent and lets it go on, twice, before that run begins. In the second case the first Pause also cuts off the start of a message with a
  // file. Only the card is seeded. Her answer, that message and each press go through the board's routes, and the rest is the server's own work.
  boxIt.each([["alone", false], ["beside a message with a file", true]] as const)("a person's answer that waits for its run, %s, reaches the model once after two Pauses", (_what, withMessage) => onTask(async () => {
    const { db, issueId, companyId, agentId, owner } = t, MESSAGE = "The number is on the invoice.", FILE = "invoice-4711.txt";
    t.provider.reopenRecordedFolder = true;
    const first = await firstTurn("Check March, please.");
    let workerMayGoOn = true;
    const lifecycle = startAgentLifecycle(db, createLifecycleDriver(db, t.pluginWorkerManager), () => workerMayGoOn);
    const presses = work.register(DELIVERY_QUEUES.agentLifecycle, agentLifecycleDeliveryTask(lifecycle));
    lifecycle.setWake(presses.wake);
    const signals = deploymentNotifications(db, work, { directDatabaseUrl: fixture.current.temporary.connectionString });
    await signals.ready();
    const app = express().use(express.json(), (req, _res, next) => {
      req.actor = { type: "board", userId: owner, source: "session", companyIds: [companyId], isInstanceAdmin: true } as never;
      next();
    });
    const manager = { pluginWorkerManager: t.pluginWorkerManager };
    app.use("/api", issueRoutes(db, getStorageService(), manager), agentRoutes(db, manager), errorHandler);
    const post = async (path: string, body: object = {}) => {
      const response = await request(app).post(`/api${path}`).send(body);
      expect(response.status, JSON.stringify(response.body)).toBeLessThan(300);
      return response.body as { id: string };
    };
    const [card] = await db.insert(issueThreadInteractions).values({ companyId, issueId, createdByAgentId: agentId, sourceRunId: first.id,
      kind: "ask_user_questions", title: "Which ledger?", continuationPolicy: "wake_assignee", status: "pending",
      payload: { version: 1, questions: [{ id: "ledger", prompt: "Which ledger?", selectionMode: "single", required: true,
        options: [{ id: "plum", label: "Plum ledger" }, { id: "teal", label: "Teal ledger" }] }] } }).returning();
    await db.update(issues).set({ status: "in_review", completedAt: null }).where(eq(issues.id, issueId));
    const answer = () => post(`/issues/${issueId}/interactions/${card!.id}/respond`, { answers: [{ questionId: "ledger", optionIds: ["plum"] }] });
    /** The turns in which the model was given her choice: as the answer that the turn is for, or in the task's history at the start of a new conversation. */
    const turnsWithAnswer = async () => (await t.turns()).filter(turn => turn.text!.replaceAll("\\", "").includes('"optionIds":["plum"]')).length;
    const waitingRuns = async () => (await t.runs()).filter(run => run.status === "queued").length;
    const pause = async () => {
      // The route stops the run and the server's worker saves what waited for it, side by side. Here the route is always done first: then the saved
      // answer still names the message that its card asks about. The other way round the stopped run's end has taken that name off it.
      workerMayGoOn = false;
      await post(`/agents/${agentId}/pause`);
      workerMayGoOn = true;
      presses.wake();
      await expect.poll(async () => (await db.select({ state: agents.lifecycleState }).from(agents).where(eq(agents.id, agentId)))[0]!.state, { timeout: 30_000 }).toBe("paused");
      // The server goes on with the oldest saved request first. Two saved at one Pause can be equally old: here the answer's is older.
      await db.update(agentWakeupRequests).set({ updatedAt: sql`${agentWakeupRequests.updatedAt} - interval '10 minutes'` })
        .where(and(eq(agentWakeupRequests.agentId, agentId), eq(agentWakeupRequests.idempotencyKey, `question-response:${card!.id}`)));
    };
    /** Another agent takes the server's only place, and keeps it until it is let go. */
    const otherAgent = async () => {
      const done = join(t.controller, "other-agent-is-done"), id = randomUUID();
      vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "1");
      await db.insert(agents).values({ id, companyId, name: "Other", role: "engineer", status: "idle", adapterType: "process", runtimeConfig: {},
        adapterConfig: { command: process.execPath, args: ["-e", `setInterval(() => require("node:fs").existsSync(${JSON.stringify(done)}) && process.exit(0), 50)`], cwd: process.cwd() } });
      await t.heartbeat.wakeup(id, { source: "on_demand", triggerDetail: "manual", requestedByActorType: "user", requestedByActorId: owner });
      await expect.poll(async () => (await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.agentId, id))).map(run => run.status), { timeout: 30_000 }).toEqual(["running"]);
      letGo = () => writeFileSync(done, "");
    };
    try {
      if (withMessage) {
        const upload = await request(app).post(`/api/companies/${companyId}/issues/${issueId}/attachments`).attach("file", Buffer.from("Invoice 4711"), { filename: FILE, contentType: "text/plain" });
        expect(upload.status, JSON.stringify(upload.body)).toBe(201);
        const { run, draining, release } = await preparing("while the pack is unpacked", () => post(`/issues/${issueId}/comments`, { body: MESSAGE, attachmentIds: [upload.body.id] }));
        await answer();
        const paused = pause();
        await expect.poll(async () => { const row = (await t.runs()).find(each => each.id === run.id)!; return row.status === "cancelled" || row.resultJson?.startupCancellation; }, { timeout: 15_000 }).toBeTruthy();
        release();
        await paused;
        await draining;
        await otherAgent();
      } else {
        await otherAgent();
        await answer();
        expect(await waitingRuns(), "the answer's run waits").toBe(1);
        await pause();
      }
      await post(`/agents/${agentId}/resume`);
      await expect.poll(waitingRuns, { timeout: 30_000, message: "a run waits after the first Resume" }).toBe(1);
      await pause();
      await post(`/agents/${agentId}/resume`);
      // What is still to come waits in a run now.
      await expect.poll(waitingRuns, { timeout: 15_000 }).toBe(1).catch(() => undefined);
      expect(await turnsWithAnswer(), "the other agent still has the only place").toBe(0);
      letGo();
      await expect.poll(turnsWithAnswer, { timeout: 60_000 }).toBeGreaterThan(0).catch(() => undefined);
      const waits = async () => (await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, agentId), sql`${agentWakeupRequests.status} in ('queued', 'deferred_issue_execution')`))).length;
      await expect.poll(async () => await waits() + (await t.runs()).filter(run => ["queued", "running", "scheduled_retry"].includes(run.status)).length, { timeout: 60_000 }).toBe(0);
      const heard = { answer: await turnsWithAnswer(), message: await t.heard(MESSAGE), file: await t.heard(FILE) };
      expect(heard, await report()).toEqual(withMessage ? { answer: 1, message: 1, file: 1 } : { answer: 1, message: 0, file: 0 });
    } finally {
      letGo();
      vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", undefined);
      await lifecycle.stop();
      await signals.stop();
    }
  }), 300_000);
});
