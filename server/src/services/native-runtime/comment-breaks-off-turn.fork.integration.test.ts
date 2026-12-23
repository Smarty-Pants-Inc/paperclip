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

  const breakOff = (body: string, actor: Record<string, unknown>) => comment(body, actor, true);

  const wakes = () => t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, t.agentId));
  const waiting = async () => (await wakes()).filter(wake => ["queued", "claimed", "deferred_issue_execution"].includes(wake.status)).length;
  const report = async () => JSON.stringify({ runs: (await t.runs()).map(run => [run.status, run.errorCode, run.error]),
    wakes: (await wakes()).map(wake => [wake.requestedByActorType, wake.status, wake.error]),
    holds: (await t.db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, t.issueId))).map(hold => [hold.cause, hold.status, hold.outcome]) });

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
    await expect.poll(async () => (await t.db.select({ type: heartbeatRunEvents.eventType }).from(heartbeatRunEvents)
      .where(eq(heartbeatRunEvents.runId, run.id))).map(event => event.type), { timeout: 30_000 }).toContain("turn.started");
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
