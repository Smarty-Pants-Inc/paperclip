// Fork: a comment that breaks a running turn off is a new direction. It is heard once by itself, whoever may write it: a person, or the agent
// that hired this one. Real comment route, queue, worker, PostgreSQL, executor, Runner and server passes. The provider is a stand-in at its
// plug-in's RPC edge.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, expect } from "vitest";
import { activityLog, agents, agentWakeupRequests, companyMemberships, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { issueRoutes } from "../../routes/issues.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { registerEnvironmentCleanupWork } from "../environment-cleanup-work.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { registerWorkspaceRecoveryWork } from "../workspace-recovery-work.js";
import { registerOwnershipReconciliationWork } from "./native-finalization-reconciler.js";

type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;

describeEmbeddedPostgres("a comment that breaks a running turn off", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Task;
  let stopServer = async () => {};
  afterEach(async () => {
    for (const box of t?.boxes.values() ?? []) box.signalRunners("SIGCONT");
    await stopServer();
    await t?.close();
  });

  /** The server's own background work on a task's runs, as index.ts registers it. Nobody presses anything. */
  async function startServer() {
    const work = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: () => undefined });
    const run = () => true, { heartbeat } = t;
    const passes = [registerEnvironmentCleanupWork(t.db, work, { canRun: run, minimumSpacingMs: 1_000,
      sweepPending: async backoffMs => { await heartbeat.sweepPendingCleanupLeases({ backoffMs }); } }),
      registerWorkspaceRecoveryWork(t.db, work, environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }), heartbeat.resumeRemoteStopComments, run),
      registerOwnershipReconciliationWork(t.db as never, work, run), heartbeat.registerResidualRecoveryWork(work, run),
      heartbeat.registerIssueStateRecoveryWork(work, run), heartbeat.registerDeferredReceiptWork(work, run), heartbeat.registerRunDispatchWork(work, run),
      heartbeat.registerScheduledRetryCancellationWork(work, run), heartbeat.registerNativeWorkspaceFinalizationWork(work, run),
      heartbeat.registerNativeEnvironmentSettlementWork(work, run), heartbeat.registerNativeResultCommitWork(work, run),
      heartbeat.registerUnsafeWorkspaceExportWork(work, run), heartbeat.registerCancelledWorkspacePreservationWork(work, run)];
    await Promise.all(passes.map(pass => pass.ready));
    stopServer = async () => { stopServer = async () => {}; await work.stop(); };
  }

  /** The agent that hired this one, at work on something of its own. */
  async function manager() {
    const id = randomUUID(), runId = randomUUID(), { companyId } = t;
    await t.db.insert(agents).values({ id, companyId, name: "Lead", role: "ceo", status: "running", adapterType: "process", adapterConfig: {}, runtimeConfig: {} });
    await t.db.insert(companyMemberships).values([{ companyId, principalId: t.owner, principalType: "user", status: "active", membershipRole: "owner" },
      { companyId, principalId: id, principalType: "agent", status: "active", membershipRole: "member" }]).onConflictDoNothing();
    await t.db.update(agents).set({ reportsTo: id }).where(eq(agents.id, t.agentId));
    await t.db.insert(activityLog).values({ companyId, actorType: "agent", actorId: id, agentId: id, action: "agent.created", entityType: "agent", entityId: t.agentId, details: {} });
    await t.db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: id, status: "running", invocationSource: "on_demand", startedAt: new Date(),
      responsibleUserId: t.owner, contextSnapshot: {} });
    return { type: "agent", source: "agent_jwt", agentId: id, companyId, companyIds: [companyId], runId, onBehalfOfUserId: t.owner,
      onBehalfOfMemberships: [{ companyId, membershipRole: "owner", status: "active" }] };
  }
  const person = async () => ({ type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: false,
    memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }] });

  async function comment(body: string, actor: Record<string, unknown>, interrupt: boolean) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = actor as never; next(); });
    app.use("/api", issueRoutes(t.db, {} as never, { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    const answer = await request(app).post(`/api/issues/${t.issueId}/comments`).send({ body, ...(interrupt ? { interrupt } : {}) });
    expect(answer.status, JSON.stringify(answer.body)).toBeLessThan(300);
  }

  /** The person's plain Stop, by the board's own route. */
  async function stop(runId: string) {
    const app = express(), actor = await person();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = actor as never; next(); });
    app.use("/api", agentRoutes(t.db));
    app.use(errorHandler);
    const answer = await request(app).post(`/api/heartbeat-runs/${runId}/cancel`).send({});
    expect(answer.status, JSON.stringify(answer.body)).toBeLessThan(300);
  }

  /** Nothing of the task runs or starts for so long. */
  async function staysQuiet(ms: number) {
    const live = async () => (await t.runs()).filter(run => ["queued", "running", "scheduled_retry"].includes(run.status)).length;
    await expect.poll(live, { timeout: 90_000 }).toBe(0);
    const before = (await t.runs()).length, until = Date.now() + ms;
    while (Date.now() < until) {
      expect((await t.runs()).length, `a run started after the Stop\n${await report()}`).toBe(before);
      await new Promise(resolve => setTimeout(resolve, 500));
    }
  }

  const breakOff = (body: string, actor: Record<string, unknown>) => comment(body, actor, true);

  const wakes = () => t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, t.agentId));
  const waiting = async () => (await wakes()).filter(wake => ["queued", "claimed", "deferred_issue_execution"].includes(wake.status)).length;
  const report = async () => JSON.stringify({ runs: (await t.runs()).map(run => [run.status, run.errorCode, run.error]),
    wakes: (await wakes()).map(wake => [wake.requestedByActorType, wake.status, wake.error, wake.reason]),
    holds: (await t.db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, t.issueId))).map(hold => [hold.cause, hold.status, hold.outcome]) });

  const turnStarted = (runId: string) => expect.poll(async () => (await t.db.select({ type: heartbeatRunEvents.eventType }).from(heartbeatRunEvents)
    .where(eq(heartbeatRunEvents.runId, runId))).map(event => event.type), { timeout: 30_000 }).toContain("turn.started");

  /** The model is in the middle of its second turn. */
  async function turnRunning() {
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await startServer();
    await t.endlessTurns(true);
    await t.answersStop();
    await t.say("Check May.");
    void t.heartbeat.resumeQueuedRuns();
    await expect.poll(async () => (await t.turns()).length, { timeout: 90_000 }).toBe(2);
    const run = (await t.runs()).at(-1)!;
    await turnStarted(run.id);
    await t.endlessTurns(false);
    return run;
  }

  boxIt.each([["a person", person, false], ["the hiring agent", manager, false], ["the hiring agent, while the Runner hangs", manager, true]] as const)(
    "is heard once by itself, from %s", async (_who, actor, hangs) => {
      const run = await turnRunning(), author = await actor();
      if (hangs) for (const box of t.boxes.values()) box.signalRunners("SIGSTOP");
      await breakOff("Only April, please.", author);
      expect((await t.runs()).find(each => each.id === run.id)).toMatchObject({ status: "cancelled", errorCode: "operator_interrupted" });
      if (hangs) for (const box of t.boxes.values()) box.signalRunners("SIGCONT");
      await expect.poll(async () => [(await t.runs()).at(-1)!.status, await t.heard("Only April, please.")], { timeout: 200_000, interval: 250 })
        .toEqual(["succeeded", 1]).catch(async error => { throw new Error(`${error.message}\n${await report()}`); });
      await expect.poll(waiting, { timeout: 60_000, message: "nothing of it waits any more" }).toBe(0);
      expect(await t.heard("Only April, please."), await report()).toBe(1);
    }, 500_000);

  // The direction's run takes the waiting message along, and is taken back with it. The message is written as the turn is broken off: a turn that
  // goes on takes it in by itself.
  boxIt.each(["before", "after"] as const)("loses no message a person wrote %s the hiring agent broke the turn off", async when => {
    await turnRunning();
    const lead = await manager(), writer = await person();
    const stored = async (body: string) => (await t.db.select().from(issueComments).where(and(eq(issueComments.issueId, t.issueId), eq(issueComments.body, body))))[0];
    if (when === "before") {
      const written = comment("Also check June.", writer, false);
      await expect.poll(() => stored("Also check June."), { interval: 5 }).toBeTruthy();
      await breakOff("Only April, please.", lead);
      await written;
    } else {
      await breakOff("Only April, please.", lead);
      await comment("Also check June.", writer, false);
    }
    const [june, april] = [(await stored("Also check June."))!.id, (await stored("Only April, please."))!.id];
    /** What reached the agent as a message of its own. In the task's history alone it could be left out. */
    const received = async () => {
      const runs = await t.runs();
      const inputs = runs.filter(run => run.status === "succeeded").flatMap(run => (run.contextSnapshot?.wakeCommentIds ?? []) as string[]);
      const taken = runs.flatMap(run => Object.keys(run.resultJson?.queuedSteeringAcknowledgements ?? {}));
      return [june, april].map(id => [...inputs, ...taken].filter(each => each === id).length);
    };
    await expect.poll(received, { timeout: 200_000, interval: 250 }).toEqual([1, 1]).catch(async error => { throw new Error(`${error.message}\n${await report()}`); });
    await expect.poll(waiting, { timeout: 60_000, message: "nothing of it waits any more" }).toBe(0);
    expect(await received(), await report()).toEqual([1, 1]);
    expect(await t.heard("Only April, please."), await report()).toBe(1);
  }, 500_000);

  // The person's Stop is the newer word. The direction is not lost: their next message takes it along.
  boxIt("starts nothing after a person's Stop on the run that carries the direction", async () => {
    await turnRunning();
    await t.holdNextResume();
    const opened = (await t.opens()).length;
    await breakOff("Only April, please.", await manager());
    await expect.poll(async () => (await t.opens()).length, { timeout: 120_000 }).toBeGreaterThan(opened);
    const carrier = (await t.runs()).at(-1)!;
    // The carrier goes on in the conversation of the broken-off turn, and that is still being opened: the Stop is recorded and waits for it.
    await stop(carrier.id).catch(error => expect(String(error)).toContain("native_stop_pending"));
    await staysQuiet(90_000);
    expect(await t.turns(), await report()).toHaveLength(2);
    expect(await t.heard("Only April, please."), await report()).toBe(0);
  }, 500_000);

  // The hiring agent breaks a turn off, and its comment is saved until that turn has settled. By then the person has stopped a later turn. That
  // is the newer word, whichever of the two runs the server looks at.
  boxIt("starts nothing from an old direction once a person has stopped a later turn", async () => {
    const broken = await turnRunning(), lead = await manager();
    await breakOff("Only April, please.", lead);
    await expect.poll(async () => [(await t.runs()).at(-1)!.status, await t.heard("Only April, please.")], { timeout: 200_000 }).toEqual(["succeeded", 1]);
    await t.endlessTurns(true);
    await t.say("Check June.");
    void t.heartbeat.resumeQueuedRuns();
    await expect.poll(() => t.heard("Check June."), { timeout: 90_000 }).toBe(1);
    const later = (await t.runs()).at(-1)!, written = new Date();
    await turnStarted(later.id);
    await t.endlessTurns(false);
    await stop(later.id);
    await staysQuiet(10_000);
    // A second direction of that same break-off, as the gate saves one: written before the Stop, its wake still waiting after it.
    const [first] = (await wakes()).filter(wake => wake.requestedByActorType === "agent" && wake.payload?.interruptedRunId === broken.id);
    const [april] = await t.db.select().from(issueComments).where(eq(issueComments.id, String(first!.payload!.commentId)));
    const { id: _comment, body: _body, ...rest } = april!;
    const [old] = await t.db.insert(issueComments).values({ ...rest, body: "Only May, please.", createdAt: written, updatedAt: written }).returning();
    const { id: _wake, ...wake } = first!, payload = JSON.parse(JSON.stringify(wake.payload).replaceAll(april!.id, old!.id));
    payload._paperclipWakeContext ??= { issueId: t.issueId, taskId: t.issueId, wakeCommentId: old!.id, wakeCommentIds: [old!.id], wakeReason: "issue_commented" };
    const [saved] = await t.db.insert(agentWakeupRequests).values({ ...wake, payload, idempotencyKey: null, runId: null, claimedAt: null, finishedAt: null, error: null,
      status: "deferred_issue_execution" }).returning();
    for (const id of [later.id, broken.id]) {
      const run = (await t.runs()).find(each => each.id === id)!;
      await t.heartbeat.resumeRemoteStopComments(run as never);
      await t.heartbeat.resumeRemoteStopComments(run as never, saved!.id);
    }
    // The ordinary pass over saved wakes, too: the stopped turn left the task free, so nothing else would hold this one back.
    for (let i = 0; i < 3; i++) await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId, requestId: saved!.id });
    await staysQuiet(60_000);
    expect(await t.turns(), await report()).toHaveLength(4);
    expect(await t.heard("Only May, please."), await report()).toBe(0);
    // It is kept: the person's next word takes it along.
    await comment("Go on.", await person(), false);
    await expect.poll(() => t.heard("Go on."), { timeout: 90_000 }).toBe(1).catch(async error => { throw new Error(`${error.message}\n${await report()}`); });
    await expect.poll(async () => (await t.runs()).at(-1)!.status, { timeout: 60_000 }).toBe("succeeded");
    await expect.poll(waiting, { timeout: 60_000 }).toBe(0).catch(async error => { throw new Error(`${error.message}\n${await report()}`); });
    expect(await t.heard("Only May, please."), await report()).toBe(1);
  }, 700_000);

  // The turn took the person's message in, and was broken off after that. The direction's run is taken back with what is still owed, not with this.
  boxIt("does not say a message again that the broken-off turn had taken in", async () => {
    const broken = await turnRunning(), lead = await manager();
    await comment("Also check June.", await person(), false);
    const [june] = await t.db.select().from(issueComments).where(and(eq(issueComments.issueId, t.issueId), eq(issueComments.body, "Also check June.")));
    const taken = async (runId: string) => Object.keys((await t.runs()).find(run => run.id === runId)!.resultJson?.queuedSteeringAcknowledgements ?? {});
    await expect.poll(() => taken(broken.id), { timeout: 60_000 }).toContain(june!.id).catch(async error => { throw new Error(`${error.message}\n${await report()}`); });
    await breakOff("Only April, please.", lead);
    await expect.poll(async () => [(await t.runs()).at(-1)!.status, await t.heard("Only April, please.")], { timeout: 200_000, interval: 250 })
      .toEqual(["succeeded", 1]).catch(async error => { throw new Error(`${error.message}\n${await report()}`); });
    await expect.poll(waiting, { timeout: 60_000 }).toBe(0);
    const again = (await t.runs()).filter(run => run.id !== broken.id).flatMap(run => (run.contextSnapshot?.wakeCommentIds ?? []) as string[]);
    expect(again, await report()).not.toContain(june!.id);
  }, 500_000);

  // The broken-off run's files are still on their way out, so the folder is not free. The message waits for that and for nothing else.
  boxIt.each([["a person", person], ["the hiring agent", manager]] as const)("is the next thing heard once the broken-off run's save lets the folder go, from %s", async (_who, actor) => {
    await turnRunning();
    const author = await actor();
    let free!: () => void, held = 0;
    const freed = new Promise<void>(resolve => { free = resolve; });
    // The conversation gets out at once. The task's own files take their time.
    t.provider.refuse = async ({ direction, from, to }) => {
      if (direction === "out" && !to.includes("/failover-backups/") && !from.endsWith("/codex-provider-state.json")) { held += 1; await freed; }
      return false;
    };
    try {
      await breakOff("Only April, please.", author);
      // The save has begun, and the message's own run was refused for it, by whichever gate asked first.
      await expect.poll(async () => held > 0 && (await t.runs()).some(run => run.status === "scheduled_retry" && run.scheduledRetryReason === "workspace_busy"
        || run.status === "cancelled" && !run.startedAt && run.errorCode === "execution_reconciliation_required"), { timeout: 240_000 }).toBe(true).catch(async error => { throw new Error(`no run waits for the folder, ${held} transfers held: ${error.message}\n${await report()}`); });
    } finally { free(); }
    const since = Date.now();
    await expect.poll(async () => [(await t.runs()).at(-1)!.status, await t.heard("Only April, please.")], { timeout: 400_000, interval: 250 })
      .toEqual(["succeeded", 1]).catch(async error => { throw new Error(`${error.message}\n${await report()}`); });
    expect(Date.now() - since, "within seconds, not at the retry's own time").toBeLessThan(45_000);
    await expect.poll(waiting, { timeout: 60_000 }).toBe(0);
    expect(await t.heard("Only April, please."), await report()).toBe(1);
  }, 800_000);

  // A stop that hands the task on stays a stop: the direction was written to the agent that no longer has it.
  boxIt("is not given to an agent that no longer has the task", async () => {
    await turnRunning();
    const lead = await manager();
    await breakOff("Stop. Another agent takes this over.", lead);
    await t.db.update(issues).set({ assigneeAgentId: lead.agentId }).where(eq(issues.id, t.issueId));
    await expect.poll(waiting, { timeout: 120_000, message: "nothing waits for the former agent" }).toBe(0);
    expect(await t.heard("Another agent takes this over."), await report()).toBe(0);
  }, 400_000);
});
