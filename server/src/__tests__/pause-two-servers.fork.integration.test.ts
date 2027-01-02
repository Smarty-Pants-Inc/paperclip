import { fork, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { existsSync } from "node:fs";
import { readFile, rename, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import express from "express";
import request from "supertest";
import { agents, authUsers, companyMemberships, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations, nativeRunResults, statusDecisions, toolMcpGatewayTokens } from "@paperclipai/db";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { errorHandler } from "../middleware/index.js";
import { applyAgentPolicyHoldsInTransaction } from "../modules/agent-lifecycle/index.js";
import { createQueuedCommentQueue } from "../modules/wake-queue/index.js";
import { issueService } from "../services/issues.js";
import { issueReferenceService } from "../services/issue-references.js";
import { externalObjectService } from "../services/external-objects.js";
import { agentRoutes } from "../routes/agents.js";
import { applyAgentBudgetHoldInTransaction, configureAgentLifecycle, createAgentLifecycle, createAgentLifecycleEffects } from "../services/agent-lifecycle.js";
import { createLifecycleDriver } from "../services/agent-lifecycle-driver.js";
import { AGENT_LIFECYCLE_STOP_REASON } from "../services/governance-pause-stop.js";
import { deferManualPauseForAcceptedResult } from "../services/pause-turn-before-cancel.js";
import { currentControllerBootId } from "../services/controller-process-identity.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { readActiveNativeTurn } from "../services/native-runtime/native-command-delivery.js";
import { deliverOwnedPauseTurnStops, type PauseTurnRequest } from "../services/native-runtime/native-pause-turn-delivery.js";
import { cancelNativeSession, confirmedStop } from "../services/native-runtime/native-session-executor.js";
import { piConversationFixture } from "./helpers/pi-crash-continuation.fork.js";
import { joinSplitServers } from "./helpers/split-server.fork.js";

// Two server processes, the real queue, executor, Runner daemon and finalizer.
// Only the outside AI is scripted. Each case owns a new task and its provider files.
describe("a manual Pause carried out by a server without the run", () => {
  let child: ChildProcess | undefined;
  let deliver = true;
  const failures: string[] = [];
  const ends: Array<() => Promise<void>> = [];

  async function send(message: string) {
    const reply = once(child!, "message", { signal: AbortSignal.timeout(60_000) });
    child!.send(message);
    const [answer] = await reply;
    if (answer.error) throw new Error(answer.error);
    return answer;
  }

  beforeEach(() => {
    deliver = true;
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    vi.stubEnv("PAPERCLIP_SERVER_ROLE", "controller");
  });
  afterEach(async () => {
    deliver = true;
    resetProcessRunAdmissionForTests();
    await Promise.all(ends.splice(0).map(end => end()));
    vi.unstubAllEnvs();
    expect(failures.splice(0)).toEqual([]);
  }, 90_000);

  afterAll(async () => {
    if (child && child.exitCode === null && child.signalCode === null) {
      const stopped = once(child, "exit"); child.kill(); await stopped;
    }
    child = undefined;
  });
  const open = piConversationFixture(undefined, async (_db, url) => {
    if (child || !process.env.PAPERCLIP_CROSS_PROCESS_WORK) return;
    child = fork(fileURLToPath(new URL("./fixtures/pause-lifecycle-controller.ts", import.meta.url)), [], {
      execArgv: ["--import", fileURLToPath(new URL("../../node_modules/tsx/dist/loader.mjs", import.meta.url))] });
    expect((await send(url)).bootId).not.toBe(currentControllerBootId());
  }, (db, url) => joinSplitServers(db, url, undefined, createDeliveryWorkCoordinator({
    owner: db, crossProcessQueues: true, canRun: () => deliver, onError: (_error, queue) => { failures.push(queue); },
  })));
  type Task = Awaited<ReturnType<typeof open>>;

  async function live(mode: string, task?: Task) {
    const t = task ?? await open();
    const { db, companyId, agentId, issueId, root, owner } = t;
    const file = (name: string) => join(root, name);
    const scenario = (name: string) => writeFile(file("scenario"), name);
    const release = () => writeFile(file("release"), "");
    const interrupts = () => readFile(file("interrupts"), "utf8").catch(() => "");
    const natural = ["natural", "racing", "saving"].includes(mode) || mode.startsWith("reported");
    await rename(file("pi-proxy"), file("model"));
    await writeFile(file("pi-proxy"), `#!${process.execPath}\n` +
      await readFile(new URL("./fixtures/pause-provider.cjs", import.meta.url), "utf8"), { mode: 0o700 });
    await scenario(mode);
    await writeFile(t.mode, natural ? "ok" : "hold");
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: owner, companyIds: [companyId], isInstanceAdmin: true };
      next();
    });
    app.use("/api", agentRoutes(db, {}));
    app.use(errorHandler);
    await t.heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
      payload: { issueId }, contextSnapshot: { issueId, taskId: issueId } });
    await t.heartbeat.resumeQueuedRuns();
    const read = async () => (await t.runs())[1]!;
    ends.push(async () => {
      await release();
      const row = await read();
      if (row?.status === "running") await cancelNativeSession(row.id, "test over").catch(() => undefined);
      await t.heartbeat.drainActiveRunExecutions();
      for (const bundle of t.transports.splice(0)) await bundle.transport.close();
    });
    await expect.poll(async () => {
      const row = await read();
      if (row?.status !== "running") return row?.status;
      if (!await readActiveNativeTurn(db, companyId, row.id)) return "starting";
      return !natural || mode.startsWith("reported") || existsSync(file("ready")) ? "live" : "working";
    }, { timeout: 60_000 }).toBe("live");
    const runId = (await read()).id;
    const lifecycle = createAgentLifecycle(db);
    const visit = () => send(agentId);
    const pause = async () => { await lifecycle.pauseAgent(agentId); return visit(); };
    const post = (path: string) => request(app).post("/api" + path).send({}).then(response => response.status);
    const stop = () => post(`/heartbeat-runs/${runId}/cancel`);
    const localPause = () => post(`/agents/${agentId}/pause`);
    const status = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!.status;
    const sent = () => expect.poll(interrupts, { timeout: 10_000 }).toBe("I");
    const resume = async () => {
      await scenario("reply");
      await writeFile(t.mode, "ok");
      const work = configureAgentLifecycle(db, createLifecycleDriver(db, {} as never));
      // Let this test's Runner controller pick up the work the lifecycle controller releases.
      closeProcessRunAdmission();
      try {
        await work.process(agentId);
        await lifecycle.resumeAgent(agentId);
        await work.process(agentId);
        expect((await db.select().from(agents).where(eq(agents.id, agentId)))[0]!.lifecycleState).toBe("ready");
      } finally { resetProcessRunAdmissionForTests(); await work.stop(); }
      for (let pass = 0; pass < 2; pass++) {
        await t.heartbeat.resumeDeferredExecutionReceipts({ companyId });
        await t.drain();
      }
      const successors = (await t.runs()).slice(2);
      for (const run of successors) {
        const reply = await request(app).get(`/api/heartbeat-runs/${run.id}`).expect(200);
        expect(reply.body.resultJson?.summary).toBe("The ledger balances.");
      }
      return successors;
    };
    return { ...t, read, runId, status, pause, localPause, visit, stop, resume, release, interrupts, sent };
  }

  async function message(t: Awaited<ReturnType<typeof live>>, queueOnly = false) {
    const { companyId, db, issueId, agentId } = t;
    const userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Member", email: userId + "@example.test", createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "member" });
    const { id } = await issueService(db).addComment(issueId, "Check the violet ledger", { userId });
    await t.heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: userId, payload: { issueId, commentId: id, mutation: "comment" },
      contextSnapshot: { issueId, taskId: issueId, forceFreshSession: queueOnly, commentId: id, wakeCommentId: id, wakeCommentIds: [id], source: "issue.comment", wakeReason: "issue_commented" } });
    return { userId, id };
  }

  async function oneAnswer(t: Awaited<ReturnType<typeof live>>, id: string) {
    const next = await t.resume();
    expect(next.map(r => ({ status: r.status, reply: r.resultJson?.summary, ids: r.contextSnapshot?.wakeCommentIds })))
      .toEqual([{ status: "succeeded", reply: "The ledger balances.", ids: [id] }]);
    expect((await t.inputs()).at(-1)).toContain("Check the violet ledger");
  }

  async function steer(t: Awaited<ReturnType<typeof live>>, { userId, id }: Awaited<ReturnType<typeof message>>) {
    const [issue] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
    const refs = issueReferenceService(t.db);
    const queue = createQueuedCommentQueue(t.db, { syncCommentReferences: refs.syncComment,
      deleteCommentReferenceSource: refs.deleteCommentSource, syncCommentExternalObjectsSafely: externalObjectService(t.db).syncCommentSafely });
    const actor = { actorType: "user", actorId: userId, agentId: null, agentApiKeyId: null, runId: null } as const;
    const board = await queue.readBoardQueue({ executor: t.db, issue: issue!, actor, activeRun: await t.heartbeat.getRunIssueControl(t.runId) });
    await writeFile(join(t.root, "message"), id);
    return queue.steerQueuedComment({ issue: issue!, actor, commentId: id, queueId: board.queueId!,
      revision: board.revision, targetRunId: t.runId }, { userId, source: "session" }).then(() => true, () => false);
  }

  const requestOf = async (t: Awaited<ReturnType<typeof live>>) => (await t.read()).resultJson?.pauseTurnRequest as PauseTurnRequest | undefined;
  /** The provider has had its ten seconds with the interrupt. */
  const pastRefusal = (t: Awaited<ReturnType<typeof live>>) => t.db.update(heartbeatRuns).set({ resultJson: sql`jsonb_set(${heartbeatRuns.resultJson},
    '{pauseTurnRequest,dispatchedAt}', to_jsonb(clock_timestamp() - interval '11 seconds'))` }).where(eq(heartbeatRuns.id, t.runId));

  it.each(["natural", "racing", "answered", "saving"])("keeps a %s finish and Resume does not start it again", async mode => {
    const t = await live(mode);
    deliver = mode !== "natural";
    await t.pause();
    if (mode !== "natural") await t.sent();
    if (mode === "saving") {
      // The refusal is stored and the turn is still open: this look must leave it its time.
      await expect.poll(async () => (await requestOf(t))?.state, { timeout: 15_000 }).toBe("unconfirmed");
      await t.visit();
      expect((await t.read()).resultJson?.nativeCancellation).toBeUndefined();
    }
    if (mode === "natural" || mode === "saving") await t.release();
    await t.drain();
    deliver = true;
    expect((await t.read()).status).toBe("succeeded");
    expect(await t.status()).toBe("done");
    expect((await t.read()).resultJson?.pauseTurnStop).toBeUndefined();
    expect(await t.resume()).toEqual([]);
    expect(await t.interrupts()).toBe(mode === "natural" ? "" : "I");
  }, 180_000);

  // The agent had called its report when the message came, and the Pause ends the turn before it is answered.
  it.each(["reported", "reported, read", "reported, early Resume"])("a message in a turn whose task is done already gets one answer after Resume: %s", async mode => {
    const t = await live(mode);
    const waiting = await message(t, true);
    expect(await steer(t, waiting)).toBe(true);
    await expect.poll(() => existsSync(join(t.root, "ready")), { timeout: 15_000 }).toBe(true);
    await t.pause();
    await t.sent();
    if (mode === "reported, early Resume") {
      await createAgentLifecycle(t.db).resumeAgent(t.agentId);
      await t.release();
    }
    await t.drain();
    expect((await t.read()).status).toBe("succeeded");
    expect(await t.status()).toBe("done");
    await oneAnswer(t, waiting.id);
  }, 180_000);

  // No turn is left to interrupt, and its result is on the way. The server with the run is held just before it saves it.
  it.each(["routed", "local", "waiting message"])("leaves a turn that has ended the time to save its result: %s", async order => {
    const t = await live("natural");
    const waiting = order === "waiting message" ? await message(t, true) : null;
    const ended = Promise.withResolvers<void>(), save = Promise.withResolvers<void>();
    let held = false;
    t.edits.afterSnapshot = async () => {
      if (held || await readActiveNativeTurn(t.db, t.companyId, t.runId)) return;
      held = true;
      ended.resolve();
      await save.promise;
    };
    try {
      await t.release();
      await ended.promise;
      if (order === "local") await t.localPause();
      else await t.pause().catch(error => expect(String(error)).toContain("controller_step_failed"));
      expect((await t.read()).resultJson?.nativeCancellation).toBeUndefined();
      expect((await t.read()).resultJson?.pauseTurnRequest).toMatchObject({ turnId: null, state: "pending" });
    } finally { save.resolve(); }
    await t.drain();
    expect((await t.read()).status).toBe("succeeded");
    expect((await t.read()).resultJson?.nativeCancellation).toBeUndefined();
    expect((await t.read()).resultJson?.pauseTurnStop).toBeUndefined();
    expect(await t.status()).toBe("done");
    if (waiting) await oneAnswer(t, waiting.id);
    else expect(await t.resume()).toEqual([]);
    expect(await t.interrupts()).toBe("");
  }, 180_000);

  it("writes no cancellation on a run whose result is committed and that is about to end", async () => {
    const t = await live("pause");
    const { id } = await message(t, true);
    // The run's keys are taken back after the commit and before the run ends. Another reader of that table makes this wait.
    const locked = Promise.withResolvers<void>(), end = Promise.withResolvers<void>();
    const reader = t.db.transaction(async tx => {
      await tx.execute(sql`lock table ${toolMcpGatewayTokens} in share mode`);
      locked.resolve();
      await end.promise;
    });
    try {
      await locked.promise;
      await t.pause();
      await t.sent();
      await expect.poll(async () => (await t.db.select().from(nativeRunFinalizations)
        .where(eq(nativeRunFinalizations.runId, t.runId)))[0]!.phase, { timeout: 30_000 }).toBe("committed");
      expect((await t.read()).status).toBe("running");
      let looked = false;
      const look = t.visit().catch(error => expect(String(error)).toContain("controller_step_failed")).finally(() => { looked = true; });
      await expect.poll(async () => looked || Boolean((await t.read()).resultJson?.nativeCancellation), { timeout: 15_000 }).toBe(true);
      expect((await t.read()).resultJson?.nativeCancellation).toBeUndefined();
      await look;
      // The wait has an end: 30 s from the decision, because saving the files can take longer than that after the result.
      const waits = () => deferManualPauseForAcceptedResult(t.db, t.runId, AGENT_LIFECYCLE_STOP_REASON);
      const older = sql`clock_timestamp() - interval '31 seconds'`;
      await t.db.update(nativeRunResults).set({ createdAt: older }).where(eq(nativeRunResults.runId, t.runId));
      expect(await waits()).toBe(true);
      await t.db.update(statusDecisions).set({ createdAt: older }).where(eq(statusDecisions.runId, t.runId));
      expect(await waits()).toBe(false);
      end.resolve();
    } finally { end.resolve(); await reader; }
    await t.drain();
    expect((await t.read()).status).toBe("succeeded");
    expect((await t.read()).resultJson?.nativeCancellation).toBeUndefined();
    await oneAnswer(t, id);
  }, 180_000);

  it.each(["routed", "local", "early Resume", "waiting message"])("interrupts the turn on the server that has it, then Resume gets one answer: %s", async order => {
    if (order === "local") vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "");
    const t = await live(order === "early Resume" ? "blocked" : "pause");
    const waiting = order === "waiting message" ? await message(t, true) : null;
    if (order === "local") expect([200, 202]).toContain(await t.localPause());
    else await t.pause();
    await t.sent();
    if (order === "early Resume") {
      await createAgentLifecycle(t.db).resumeAgent(t.agentId);
      await t.release();
    }
    await t.drain();
    expect((await t.read()).status).toBe("succeeded");
    expect((await t.read()).resultJson?.pauseTurnStop).toMatchObject({ requestedAt: expect.any(String) });
    expect(await t.status()).toBe("in_progress");
    if (waiting) await oneAnswer(t, waiting.id);
    else expect((await t.resume()).map(run => run.status)).toEqual(["succeeded"]);
    expect(await t.status()).toBe("done");
    expect(await t.interrupts()).toBe("I");
  }, 180_000);

  it("cancels the run when that server cannot interrupt the turn", async () => {
    const t = await live("refused");
    await t.pause();
    await t.sent();
    await expect.poll(async () => (await requestOf(t))?.state, { timeout: 15_000 }).toBe("unconfirmed");
    // The provider can be ending the turn. That is over after the ten seconds of an interrupt.
    await t.visit();
    expect((await t.read()).resultJson?.nativeCancellation).toBeUndefined();
    await pastRefusal(t);
    await t.visit().catch(error => expect(String(error)).toContain("controller_step_failed"));
    await t.drain();
    expect((await t.read()).status).toBe("cancelled");
    expect((await t.read()).resultJson?.pauseTurnStop).toBeUndefined();
  }, 180_000);

  it("does not add a Pause interrupt while the local Stop claim is pending", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "");
    vi.stubEnv("PAPERCLIP_SERVER_ROLE", "");
    const t = await live("blocked");
    const stop = t.stop();
    await t.sent();
    expect((await t.read()).resultJson?.personStop).toMatchObject({ pending: [expect.any(String)] });
    const pause = t.localPause();
    try {
      await expect.poll(async () => {
        const run = await t.read();
        return run.resultJson?.pauseTurnStop ? "second interrupt" :
          (await t.db.select().from(agents).where(eq(agents.id, t.agentId)))[0]!.lifecycleState;
      }).toBe("pausing");
      expect([200, 202]).toContain(await pause);
      expect((await t.read()).resultJson?.pauseTurnRequest).toMatchObject({ turnId: null });
      expect((await t.read()).resultJson?.pauseTurnStop).toBeUndefined();
    } finally { await t.release(); await stop; await pause; }
    await t.drain();
    expect(await t.interrupts()).toBe("I");
    expect((await t.read()).status).toBe("succeeded");
    expect(await t.resume()).toEqual([]);
  }, 180_000);

  it.each(["local", "routed", "Pause first"])("answers another person's message once after the %s Stop and Pause", async order => {
    const local = order === "local";
    if (local) vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "");
    const t = await live("blocked");
    const { id } = await message(t, order !== "Pause first");
    if (order === "Pause first") { await t.pause(); await t.sent(); }
    const stop = t.stop();
    await t.sent();
    if (order !== "Pause first") await (local ? t.localPause() : t.pause());
    if (order === "Pause first") {
      await expect.poll(async () => Boolean(((await t.read()).resultJson?.personStop as
        { interrupt?: { dispatchedAt?: string } })?.interrupt?.dispatchedAt)).toBe(true);
    } else expect((await t.read()).resultJson?.personStop).toBeDefined();
    await t.release();
    expect([200, 202]).toContain(await stop);
    await t.drain();
    expect((await t.read()).status).toBe("succeeded");
    expect(await t.interrupts()).toBe("I");
    await oneAnswer(t, id);
  }, 180_000);

  it.each(["before", "after"])("a Steer received %s Stop during an unsent Pause gets one answer", async order => {
    const t = await live("steer");
    const { db, runId, companyId } = t;
    const { userId, id } = await message(t, true);
    const steering = steer(t, { userId, id });
    await expect.poll(() => existsSync(join(t.root, "steering")), { timeout: 10_000 }).toBe(true);
    deliver = false;
    await t.pause();
    const press = async () => {
      const response = t.stop();
      await expect.poll(async () => Boolean((await t.read()).resultJson?.personStop)).toBe(true);
      return { response };
    };
    const prior = order === "after" ? await press() : null;
    await writeFile(join(t.root, "receipt"), "");
    const accepted = await steering;
    if (order === "before") expect(accepted).toBe(true);
    await expect.poll(async () => (await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, "item.started"),
      sql`${heartbeatRunEvents.payload}#>>'{prpEvent,itemId}' like ${"%:input:" + id}`))).length, { timeout: 10_000 }).toBe(1);
    const { response } = prior ?? await press();
    deliver = true;
    expect([200, 202]).toContain(await response);
    await t.drain();
    expect(await t.interrupts()).toBe("I");
    await oneAnswer(t, id);
  }, 180_000);

  it("cancels an acknowledged Stop that never ends even with the manual Pause stamp", async () => {
    const t = await live("hung");
    const normal = confirmedStop.endsWithinMs;
    confirmedStop.endsWithinMs = 3_000;
    try {
      const stop = t.stop();
      await t.sent();
      await t.pause();
      expect([200, 202]).toContain(await stop);
      expect((await t.read()).resultJson).toMatchObject({ pauseStop: { holds: ["manual"] } });
      await expect.poll(async () => (await t.read()).status, { timeout: 20_000 }).toBe("cancelled");
    } finally { confirmedStop.endsWithinMs = normal; }
  }, 180_000);

  it("never sends a Pause first seen after the database deadline", async () => {
    const t = await live("natural");
    deliver = false;
    await t.pause();
    await t.db.update(heartbeatRuns).set({ resultJson: sql`jsonb_set(${heartbeatRuns.resultJson},
      '{pauseTurnRequest,requestedAt}', to_jsonb(clock_timestamp() - interval '31 seconds'))` }).where(eq(heartbeatRuns.id, t.runId));
    await deliverOwnedPauseTurnStops(t.db, [t.runId], currentControllerBootId(), new AbortController().signal);
    await t.release();
    await t.drain();
    expect(await t.interrupts()).toBe("");
    expect(await t.status()).toBe("done");
  }, 180_000);

  it("sends nothing any more once the server with the run begins to stop", async () => {
    const t = await live("natural");
    deliver = false;
    await t.pause();
    const stopping = new AbortController();
    let pass: Promise<void> | undefined;
    await t.db.transaction(async tx => {
      await tx.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, t.runId)).for("update");
      pass = deliverOwnedPauseTurnStops(t.db, [t.runId], currentControllerBootId(), stopping.signal);
      // It has found the request and waits for the lock under which it checks once more.
      await expect.poll(async () => (await tx.execute(sql`select exists(select 1 from pg_locks
        where not granted and pg_backend_pid() = any(pg_blocking_pids(pid))) as waiting`))[0]!.waiting, { timeout: 10_000 }).toBe(true);
      stopping.abort();
    });
    await pass;
    expect((await requestOf(t))?.dispatchedAt).toBeUndefined();
    expect(await t.interrupts()).toBe("");
    await t.release();
    await t.drain();
    expect(await t.status()).toBe("done");
  }, 180_000);

  it("a former owner cannot settle an interrupt after a generation change", async () => {
    const t = await live("handoff");
    deliver = false;
    await t.pause();
    const pass = deliverOwnedPauseTurnStops(t.db, [t.runId], currentControllerBootId(), new AbortController().signal);
    await t.sent();
    const generation = (delta: number) => t.db.update(nativeRunFinalizations).set({
      controllerGeneration: sql`${nativeRunFinalizations.controllerGeneration} + ${delta}`,
    }).where(eq(nativeRunFinalizations.runId, t.runId));
    await generation(1);
    const before = (await t.read()).resultJson;
    try {
      await t.release();
      await pass;
      const after = (await t.read()).resultJson;
      expect(after?.pauseTurnStop).toEqual(before?.pauseTurnStop);
      expect(after?.pauseTurnRequest).toEqual(before?.pauseTurnRequest);
    } finally { await generation(-1); }
  }, 180_000);

  it.each(["budget", "archive", "termination"])("delivers a %s cancellation without waiting for a slow Pause on another run", async cause => {
    const first = await open(), second = await open();
    const slow = await live("blocked", first);
    const hard = await live("pause", second);
    await slow.pause();
    await slow.sent();
    if (cause === "termination") await createAgentLifecycle(hard.db).terminateAgent(hard.agentId);
    else if (cause === "archive") await hard.db.transaction(tx =>
      applyAgentPolicyHoldsInTransaction(tx as unknown as typeof hard.db, createAgentLifecycleEffects(), hard.companyId, hard.agentId, { companyStatus: "archived" }));
    else await hard.db.transaction(tx => applyAgentBudgetHoldInTransaction(tx as unknown as typeof hard.db, hard.companyId, hard.agentId, true));
    const visit = hard.visit().catch(error => expect(String(error)).toContain("controller_step_failed"));
    try {
      await expect.poll(async () => (await hard.read()).status, { timeout: 6_000 }).toBe("cancelled");
    } finally { await slow.release(); await visit; }
    expect(await hard.interrupts()).toBe("");
  }, 240_000);
});
