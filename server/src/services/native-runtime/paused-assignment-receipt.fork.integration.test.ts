import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, budgetIncidents, companies, companyMemberships, costEvents, createDb,
  heartbeatRuns, issues, projects, type Db,
} from "@paperclipai/db";
import { startRecoveryPostgres } from "../../__tests__/helpers/recovery-postgres-fixture.js";
import { configureAgentLifecycle, createAgentLifecycle } from "../agent-lifecycle.js";
import { createLifecycleDriver } from "../agent-lifecycle-driver.js";
import { agentService } from "../agents.js";
import { budgetService, flushBudgetEvaluationWork } from "../budgets.js";
import { heartbeatService } from "../heartbeat.js";
import { createPluginWorkerManager } from "../plugin-worker-manager.js";
import { settleLiveRunnerGoalBeforeInterrupt } from "../runner-goals.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";

let postgres: Awaited<ReturnType<typeof startRecoveryPostgres>>;
let db: Db;
const plugins = createPluginWorkerManager();
let worker: ReturnType<typeof configureAgentLifecycle>;

beforeAll(async () => {
  postgres = await startRecoveryPostgres("assignment-receipts-");
  db = createDb(postgres.connectionString);
  worker = configureAgentLifecycle(db, createLifecycleDriver(db, plugins));
}, 120_000);

afterAll(async () => {
  // Admitted runs start in the background. Let them end before the database goes.
  if (db) await heartbeatService(db).drainActiveRunExecutions();
  await worker?.stop();
  await plugins.stopAll();
  await db?.$client.end({ timeout: 1 });
  await postgres?.cleanup();
});

type Receipt = {
  entityRefs: string[];
  stateRevision: number;
  scheduledWakeIds: string[];
  task: { id: string; assigneeActorId: string };
  wake?: { status: string; reason: string };
};

async function fixture() {
  const companyId = randomUUID();
  const userId = randomUUID();
  const manager = randomUUID();
  const paused = randomUUID();
  const active = randomUUID();
  const issueId = randomUUID();
  const target = randomUUID();
  const runId = randomUUID();
  const prefix = `P${companyId.slice(0, 6)}`;
  const now = new Date();
  await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.test`, createdAt: now, updatedAt: now });
  await db.insert(companies).values({
    id: companyId, name: "Assignments", issuePrefix: prefix, issueCounter: 2, defaultResponsibleUserId: userId,
  });
  await db.insert(companyMemberships).values({
    companyId, principalType: "user", principalId: userId, membershipRole: "operator", status: "active",
  });
  const runtimeConfig = { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } };
  const agent = { companyId, adapterType: "paperclip_runner", runtimeConfig };
  await db.insert(agents).values([
    { ...agent, id: manager, name: "Manager", role: "ceo", status: "running" },
    { ...agent, id: active, name: "Available", role: "engineer", status: "active" },
    { ...agent, id: paused, name: "Paused", role: "engineer", status: "paused",
      lifecycleState: "paused", lifecycleHolds: ["manual"], pauseReason: "manual", pausedAt: now },
  ]);
  await db.insert(issues).values([
    { companyId, id: issueId, issueNumber: 1, identifier: `${prefix}-1`, title: "Plan", status: "in_progress", assigneeAgentId: manager },
    { companyId, id: target, issueNumber: 2, identifier: `${prefix}-2`, title: "Review", status: "todo", assigneeAgentId: manager },
  ]);
  await db.insert(heartbeatRuns).values({
    id: runId, companyId, agentId: manager, status: "running", runtimeMode: "native",
    nativeIssueId: issueId, invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId },
  });
  await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
  const heartbeat = heartbeatService(db);
  const authority = new PaperclipRunnerToolAuthority(db, {
    companyId, agentId: manager, issueId, runId, enqueueWakeup: heartbeat.wakeup,
    stopTaskForReassignment: async (binding) => {
      await settleLiveRunnerGoalBeforeInterrupt(db, binding);
      if (binding.runId) await heartbeat.cancelRun(binding.runId, "Cancelled for task reassignment", {
        errorCode: "issue_reassigned", suppressImmediateRecovery: true, resultJson: { reassignmentStopConfirmed: true },
      });
    },
  });
  const create = (assigneeActorId = paused, projectId?: string) => ({
    tool: "create_task", callId: randomUUID(),
    arguments: { title: "Check the draft", idempotencyKey: randomUUID(), assigneeActorId, ...(projectId ? { projectId } : {}) },
  });
  const task = async (id: string) => {
    const [row] = await db.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, id)));
    return row!;
  };
  const assign = async (taskId: string = target, assigneeActorId = paused) => {
    const row = await task(taskId);
    return {
      tool: "reassign_task", callId: randomUUID(),
      arguments: { taskId, assigneeActorId, idempotencyKey: randomUUID(), reason: "Hand over the draft",
        expectedAssigneeActorId: row.assigneeAgentId, expectedAssigneeUserId: null, expectedStatusVersion: row.statusVersion },
    };
  };
  const execute = (call: ReturnType<typeof create> | Awaited<ReturnType<typeof assign>>) => authority.execute(call) as Promise<Receipt>;
  const runs = async (agentId = paused) => db.select().from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId),
  ));
  const wakes = async () => db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, paused),
  ));
  async function recover(id: string) {
    for (let pass = 0; pass < 2; pass++) {
      await heartbeat.resumeDeferredExecutionReceipts({ companyId });
      await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId: id });
    }
  }
  async function resume(id: string) {
    await createAgentLifecycle(db).resumeAgent(paused);
    await worker.process(paused);
    expect(await agentService(db).getById(paused)).toMatchObject({ lifecycleState: "ready", lifecycleHolds: [] });
    await recover(id);
  }
  // The caller's own task is outside this project, so its tools keep working.
  async function usedUpProject() {
    const projectId = randomUUID();
    await db.insert(projects).values({ id: projectId, companyId, name: "Used up", status: "in_progress" });
    await db.insert(costEvents).values({
      companyId, agentId: manager, projectId, provider: "test", model: "test", costCents: 200, occurredAt: new Date(),
    });
    await budgetService(db).upsertPolicy(companyId, {
      scopeType: "project", scopeId: projectId, amount: 100, metric: "billed_cents",
      windowKind: "lifetime", hardStopEnabled: true, notifyEnabled: false,
    }, userId);
    await flushBudgetEvaluationWork(db, { companyId });
    await db.update(issues).set({ projectId }).where(eq(issues.id, target));
    return projectId;
  }
  return { companyId, userId, manager, paused, active, target, issueId, runId, authority, heartbeat, create, assign, execute, task, runs, wakes, recover, resume, usedUpProject };
}

const pausedWake = { status: "not_started", reason: "assignee_paused" };
const budgetWake = { status: "not_started", reason: "budget_blocked" };

describe("assignment receipts through the runner and heartbeat queue", { timeout: 60_000 }, () => {
  it("returns one saved child, then admits one run on Resume even after receipt recovery", async () => {
    const f = await fixture();
    const call = f.create();
    const receipt = await f.execute(call);
    const id = receipt.task.id;
    expect(await f.task(id)).toMatchObject({ status: "todo", assigneeAgentId: f.paused, executionRunId: null });
    expect(await f.runs()).toHaveLength(0);
    expect(await f.execute({ ...call, callId: randomUUID() })).toEqual(receipt);
    expect(await f.authority.recover(call)).toEqual({ result: receipt });
    const reader = new PaperclipRunnerToolAuthority(db, {
      companyId: f.companyId, agentId: f.manager, issueId: f.issueId, runId: f.runId,
    });
    expect(await reader.recover(call)).toEqual({ result: receipt });
    const children = await db.select().from(issues).where(and(eq(issues.companyId, f.companyId), eq(issues.title, call.arguments.title)));
    expect(children.map(row => row.id)).toEqual([id]);
    expect(await f.wakes()).toMatchObject([{
      status: "skipped", reason: "agent.not_invokable", payload: { issueId: id, executionWait: { reason: "paused" } },
    }]);
    await f.resume(id);
    expect(await f.execute({ ...call, callId: randomUUID() })).toEqual(receipt);
    const runs = await f.runs();
    expect(runs).toHaveLength(1);
    expect((await f.wakes()).filter(row => row.runId)).toMatchObject([{ runId: runs[0]!.id, payload: { issueId: id } }]);
    expect(receipt).toMatchObject({ disposition: "applied", entityRefs: [id], task: { assigneeActorId: f.paused }, wake: pausedWake });
    expect(receipt.scheduledWakeIds).toEqual([]);
  });

  it("names the pause when the caller stopped between saving the task and asking for its start", async () => {
    const f = await fixture();
    const call = f.create();
    // Without a queue, the call ends where a crash after the commit would end it.
    const cutOff = new PaperclipRunnerToolAuthority(db, {
      companyId: f.companyId, agentId: f.manager, issueId: f.issueId, runId: f.runId,
    });
    const { task } = await cutOff.execute(call) as Receipt;
    expect(await f.wakes()).toHaveLength(0);
    const recovered = await f.authority.recover(call);
    expect(recovered).toMatchObject({ result: { task: { id: task.id, assigneeActorId: f.paused }, scheduledWakeIds: [], wake: pausedWake } });
    expect(await f.execute({ ...call, callId: randomUUID() })).toEqual(recovered!.result);
    expect(await f.wakes()).toHaveLength(1);
  });

  it("keeps its answer when the assignee is paused only after the call queued a run", async () => {
    const f = await fixture();
    // The holder's only slot is taken, so both tasks wait in its queue.
    await db.insert(heartbeatRuns).values({
      companyId: f.companyId, agentId: f.active, status: "running", runtimeMode: "legacy",
      invocationSource: "on_demand", triggerDetail: "system", contextSnapshot: {},
    });
    const calls = [f.create(f.active), await f.assign(f.target, f.active)];
    const first: Receipt[] = [];
    for (const call of calls) first.push(await f.execute(call));
    expect((await f.runs(f.active)).map(run => run.status).sort()).toEqual(["queued", "queued", "running"]);
    await createAgentLifecycle(db).pauseAgent(f.active);
    await worker.process(f.active);
    expect(await agentService(db).getById(f.active)).toMatchObject({ status: "paused", lifecycleHolds: ["manual"] });
    for (let retry = 0; retry < 2; retry++) {
      for (const [index, call] of calls.entries()) {
        expect(await f.execute({ ...call, callId: randomUUID() })).toEqual(first[index]);
      }
    }
    for (const receipt of first) {
      expect(receipt).not.toHaveProperty("wake");
      expect(receipt.scheduledWakeIds).toHaveLength(1);
    }
  });

  it("recovers a paused create in a later caller run without mixing in a new holder", async () => {
    const f = await fixture();
    const call = f.create();
    const first = await f.execute(call);
    const id = first.task.id;
    await f.execute(await f.assign(id, f.active));
    await db.update(heartbeatRuns).set({ status: "succeeded" }).where(eq(heartbeatRuns.id, f.runId));
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({
      id: runId, companyId: f.companyId, agentId: f.manager, status: "running", runtimeMode: "native",
      nativeIssueId: f.issueId, invocationSource: "automation", triggerDetail: "system", contextSnapshot: { issueId: f.issueId },
    });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, f.issueId));
    const next = new PaperclipRunnerToolAuthority(db, {
      companyId: f.companyId, agentId: f.manager, issueId: f.issueId, runId, enqueueWakeup: f.heartbeat.wakeup,
    });
    expect(await next.execute({ ...call, callId: randomUUID() })).toEqual(first);
    expect(await f.task(id)).toMatchObject({ assigneeAgentId: f.active });
    expect(await f.wakes()).toHaveLength(1);
  });

  it("returns the saved handoff for a task ID in capital letters, and still refuses the caller's own task", async () => {
    const f = await fixture();
    const base = await f.assign();
    const call = { ...base, arguments: { ...base.arguments, taskId: f.target.toUpperCase() } };
    const receipt = await f.execute(call);
    expect(receipt).toMatchObject({ task: { id: f.target, assigneeActorId: f.paused }, wake: pausedWake, scheduledWakeIds: [] });
    const saved = await f.wakes();
    expect(await f.execute({ ...call, callId: randomUUID() })).toEqual(receipt);
    expect(await f.wakes()).toEqual(saved);
    expect(await f.runs()).toHaveLength(0);
    expect(await f.task(f.target)).toMatchObject({ assigneeAgentId: f.paused, statusVersion: 1 });

    const own = await f.assign(f.issueId);
    const before = await f.task(f.issueId);
    await expect(f.execute({ ...own, arguments: { ...own.arguments, taskId: f.issueId.toUpperCase() } }))
      .rejects.toThrow("paperclip_runner_reassignment_current_task");
    expect(await f.task(f.issueId)).toEqual(before);
  });

  it("admits the reassigned task once after Resume, without a second handoff", async () => {
    const f = await fixture();
    const call = await f.assign();
    const receipt = await f.execute(call);
    expect(await f.runs()).toHaveLength(0);
    expect(await f.task(f.target)).toMatchObject({ assigneeAgentId: f.paused, statusVersion: 1 });
    await f.resume(f.target);
    expect(await f.execute({ ...call, callId: randomUUID() })).toEqual(receipt);
    expect(await f.runs()).toHaveLength(1);
    expect(receipt).toMatchObject({ task: { id: f.target, assigneeActorId: f.paused }, wake: pausedWake });
  });

  it("replays the first handoff after a later owner has taken the task, without another wake", async () => {
    const f = await fixture();
    const call = await f.assign();
    const first = await f.execute(call);
    await f.execute(await f.assign(f.target, f.active));
    const before = await f.wakes();
    const replay = await f.execute({ ...call, callId: randomUUID() });
    expect(await f.task(f.target)).toMatchObject({ assigneeAgentId: f.active });
    expect(replay.task.assigneeActorId).toBe(f.paused);
    expect(replay).toEqual(first);
    expect(replay).toMatchObject({ stateRevision: 1, task: { id: f.target }, wake: pausedWake });
    expect(await f.authority.recover(call)).toEqual({ result: first });
    expect(await f.wakes()).toEqual(before);
    expect(await f.runs()).toHaveLength(0);
    await expect(f.execute({ ...call, callId: randomUUID(), arguments: { ...call.arguments, reason: "Changed" } }))
      .rejects.toThrow("idempotency_conflict");
  });

  it("does not change its answer on retry after cancelling a checked-out run", async () => {
    const f = await fixture();
    // A checked-out legacy run, not a new dispatch racing its own startup.
    const id = f.target;
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({
      id: runId, companyId: f.companyId, agentId: f.active, status: "running", runtimeMode: "legacy",
      nativeIssueId: id, invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId: id },
    });
    await db.update(issues).set({ assigneeAgentId: f.active, status: "in_progress", executionRunId: runId }).where(eq(issues.id, id));
    const call = await f.assign(id);
    const first = await f.execute(call);
    const replay = await f.execute({ ...call, callId: randomUUID() });
    expect(await f.runs(f.active)).toMatchObject([{ id: runId, status: "cancelled", errorCode: "issue_reassigned" }]);
    expect(replay.wake).toEqual(first.wake);
    expect(first.wake).toEqual(pausedWake);
    await f.heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: id });
    await f.resume(id);
    expect(await f.task(id)).toMatchObject({ status: "blocked" });
    expect(await f.runs()).toHaveLength(0);
  });

  it("does not promise Resume for work queued behind a busy holder", async () => {
    const f = await fixture();
    const work = await f.execute(f.create(f.manager));
    const id = work.task.id;
    expect(await f.task(id)).toMatchObject({ executionRunId: null });
    expect(await f.runs(f.manager)).toContainEqual(expect.objectContaining({
      status: "queued", contextSnapshot: expect.objectContaining({ issueId: id }),
    }));
    const receipt = await f.execute(await f.assign(id));
    await f.heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: id });
    await f.resume(id);
    expect(await f.task(id)).toMatchObject({ status: "blocked" });
    expect(await f.runs()).toHaveLength(0);
    expect(receipt.wake).toEqual(pausedWake);
  });

  it("reports the pause, not a future start, when on-demand wakes are disabled", async () => {
    const f = await fixture();
    await agentService(db).update(f.paused, { runtimeConfig: { heartbeat: { wakeOnDemand: false } } });
    const receipt = await f.execute(f.create());
    await f.resume(receipt.task.id);
    expect(await f.runs()).toHaveLength(0);
    expect(await f.wakes()).toContainEqual(expect.objectContaining({ reason: "heartbeat.wakeOnDemand.disabled" }));
    expect(receipt.wake).toEqual(pausedWake);
  });

  it("does not mislabel a hard budget stop as a manual pause", async () => {
    const f = await fixture();
    await db.insert(costEvents).values({
      companyId: f.companyId, agentId: f.active, provider: "test", model: "test", costCents: 200, occurredAt: new Date(),
    });
    await budgetService(db).upsertPolicy(f.companyId, {
      scopeType: "agent", scopeId: f.active, amount: 100, metric: "billed_cents",
      windowKind: "lifetime", hardStopEnabled: true, notifyEnabled: false,
    }, f.userId);
    await flushBudgetEvaluationWork(db, { companyId: f.companyId });
    await worker.process(f.active);
    expect(await agentService(db).getById(f.active)).toMatchObject({ lifecycleHolds: ["budget"] });
    const call = f.create(f.active);
    const result = await f.execute(call);
    expect(await f.execute({ ...call, callId: randomUUID() })).toEqual(result);
    expect(result.wake).toEqual(budgetWake);
    expect(await f.runs(f.active)).toHaveLength(0);
    expect(await agentService(db).getById(f.active)).toMatchObject({ lifecycleHolds: ["budget"] });
  });

  it("answers with the saved task when the project's budget is used up, whether or not the assignee is paused", async () => {
    const f = await fixture();
    const projectId = await f.usedUpProject();
    const handoffs: { call: Awaited<ReturnType<typeof f.assign>>; first: Receipt }[] = [];
    for (const assignee of [f.paused, f.active]) {
      const call = f.create(assignee, projectId);
      const created = await f.execute(call);
      expect(created).toMatchObject({ task: { assigneeActorId: assignee, status: "todo" }, scheduledWakeIds: [], wake: budgetWake });
      expect(await f.task(created.task.id)).toMatchObject({ projectId, assigneeAgentId: assignee, status: "todo" });
      expect(await f.execute({ ...call, callId: randomUUID() })).toEqual(created);
      const handoff = await f.assign(f.target, assignee);
      const first = await f.execute(handoff);
      expect(first).toMatchObject({ task: { id: f.target, assigneeActorId: assignee }, scheduledWakeIds: [], wake: budgetWake });
      expect(await f.task(f.target)).toMatchObject({ assigneeAgentId: assignee, statusVersion: first.stateRevision });
      handoffs.push({ call: handoff, first });
    }
    for (const { call, first } of handoffs) expect(await f.execute({ ...call, callId: randomUUID() })).toEqual(first);
    // The caller's task, the handed-over one and one child for each assignee.
    expect(await db.select().from(issues).where(eq(issues.companyId, f.companyId))).toHaveLength(4);
    expect([...await f.runs(f.paused), ...await f.runs(f.active)]).toHaveLength(0);
  });

  it("admits one run for each tool's task after the project's budget is raised", async () => {
    for (const tool of ["create_task", "reassign_task"]) {
      const f = await fixture();
      const projectId = await f.usedUpProject();
      const call = tool === "create_task" ? f.create(f.active, projectId) : await f.assign(f.target, f.active);
      const receipt = await f.execute(call);
      const [incident] = await db.select().from(budgetIncidents).where(and(
        eq(budgetIncidents.companyId, f.companyId), eq(budgetIncidents.status, "open"),
      ));
      await budgetService(db).resolveIncident(f.companyId, incident!.id, { action: "raise_budget_and_resume", amount: 500 }, f.userId);
      await flushBudgetEvaluationWork(db, { companyId: f.companyId });
      await f.recover(receipt.task.id);
      expect(await f.execute({ ...call, callId: randomUUID() })).toEqual(receipt);
      expect(await f.runs(f.active)).toMatchObject([{ contextSnapshot: { issueId: receipt.task.id } }]);
      expect(receipt.wake).toEqual(budgetWake);
    }
  });

  it("keeps ordinary dispatch, invalid creates and stale handoff refusals unchanged", async () => {
    const f = await fixture();
    const valid = f.create(f.active);
    const receipt = await f.execute(valid);
    expect(receipt.task.assigneeActorId).toBe(f.active);
    expect(receipt).not.toHaveProperty("wake");
    expect(await f.runs(f.active)).toHaveLength(1);
    expect(await f.execute({ ...valid, callId: randomUUID() })).toEqual(receipt);
    const invalid = f.create();
    await expect(f.execute({ ...invalid, arguments: { ...invalid.arguments, title: "" } })).rejects.toThrow();
    const stale = await f.assign();
    await expect(f.execute({ ...stale, arguments: { ...stale.arguments, expectedStatusVersion: 4 } }))
      .rejects.toThrow("paperclip_runner_reassignment_conflict");
    expect(await db.select().from(issues).where(eq(issues.companyId, f.companyId))).toHaveLength(3);
    expect(await f.task(f.target)).toMatchObject({ assigneeAgentId: f.manager, statusVersion: 0 });
    expect(await f.wakes()).toHaveLength(0);
  });
});
