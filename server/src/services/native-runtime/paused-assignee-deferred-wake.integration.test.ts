import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  agentWakeupRequests,
  agents,
  authUsers,
  budgetIncidents,
  budgetPolicies,
  companies,
  companyMemberships,
  costEvents,
  createDb,
  heartbeatRuns,
  issueRecoveryActions,
  issues,
  type Db,
} from "@paperclipai/db";
import { startRecoveryPostgres } from "../../__tests__/helpers/recovery-postgres.js";
import { configureAgentLifecycle, createAgentLifecycle } from "../agent-lifecycle.js";
import { createLifecycleDriver } from "../agent-lifecycle-driver.js";
import { budgetService, flushBudgetEvaluationWork } from "../budgets.js";
import { heartbeatService } from "../heartbeat.js";
import { createReassignmentStop } from "../heartbeat/runtime-execution.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";

vi.setConfig({ testTimeout: 60_000 });

type Fixture = Awaited<ReturnType<typeof createFixture>>;

async function createFixture(db: Db, options: { enqueueWakeup?: (agentId: string, opts: unknown) => Promise<unknown> } = {}) {
  const companyId = randomUUID();
  const managerId = randomUUID();
  const pausedId = randomUUID();
  const activeId = randomUUID();
  const userId = randomUUID();
  const currentIssueId = randomUUID();
  const targetId = randomUUID();
  const runId = randomUUID();
  const prefix = `P${companyId.slice(0, 6)}`;
  const now = new Date();
  await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.test`, createdAt: now, updatedAt: now });
  await db.insert(companies).values({ id: companyId, name: "Paused assignees", issuePrefix: prefix, defaultResponsibleUserId: userId });
  await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "operator", status: "active" });
  await db.insert(agents).values([
    { id: managerId, companyId, name: "Manager", role: "ceo", status: "running", adapterType: "paperclip_runner", runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } },
    { id: pausedId, companyId, name: "Paused worker", role: "engineer", status: "paused", lifecycleState: "paused", lifecycleHolds: ["manual"], pauseReason: "manual", pausedAt: now, adapterType: "paperclip_runner", runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } },
    { id: activeId, companyId, name: "Active worker", role: "engineer", status: "active", adapterType: "paperclip_runner", runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } },
  ]);
  await db.insert(issues).values([
    { id: currentIssueId, companyId, issueNumber: 1, identifier: `${prefix}-1`, title: "Coordinate", status: "in_progress", assigneeAgentId: managerId },
    { id: targetId, companyId, issueNumber: 2, identifier: `${prefix}-2`, title: "Existing", status: "todo", assigneeAgentId: managerId },
  ]);
  await db.insert(heartbeatRuns).values({
    id: runId, companyId, agentId: managerId, status: "running", runtimeMode: "native", nativeIssueId: currentIssueId,
    invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId: currentIssueId },
  });
  await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, currentIssueId));
  const heartbeat = heartbeatService(db);
  const authority = new PaperclipRunnerToolAuthority(db, {
    companyId, agentId: managerId, issueId: currentIssueId, runId,
    enqueueWakeup: options.enqueueWakeup ?? ((agentId, opts) => heartbeat.wakeup(agentId, opts as never)),
    stopTaskForReassignment: createReassignmentStop(db, { getRun: heartbeat.getRun, cancelRunInternal: heartbeat.cancelRun }),
  });
  return { companyId, managerId, pausedId, activeId, userId, currentIssueId, targetId, runId, heartbeat, authority };
}

function createPausedCall(f: Pick<Fixture, "pausedId" | "currentIssueId">, callId = "create-paused", key = "paused-child") {
  return {
    tool: "create_task",
    callId,
    arguments: {
      idempotencyKey: key,
      title: "Delegated paused work",
      assigneeActorId: f.pausedId,
    },
  };
}

function reassignPausedCall(f: Pick<Fixture, "targetId" | "managerId" | "pausedId">, callId = "reassign-paused", key = "reassign-paused") {
  return {
    tool: "reassign_task",
    callId,
    arguments: {
      idempotencyKey: key,
      taskId: f.targetId,
      assigneeActorId: f.pausedId,
      expectedAssigneeActorId: f.managerId,
      expectedAssigneeUserId: null,
      expectedStatusVersion: 0,
      reason: "Move this task to the paused teammate",
    },
  };
}

describe("paused assignee wake deferral through the runner tool authority", () => {
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>>;
  let db: Db;
  let lifecycleWorker: ReturnType<typeof configureAgentLifecycle>;

  beforeAll(async () => {
    temporary = await startRecoveryPostgres("paused-assignee-");
    db = createDb(temporary.connectionString);
    lifecycleWorker = configureAgentLifecycle(db, createLifecycleDriver(db, {
      call: async () => { throw new Error("unexpected plugin call"); },
    } as never));
  }, 120_000);

  afterAll(async () => {
    await lifecycleWorker?.stop();
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  it("returns the committed task with a deferred wake instead of refusing", async () => {
    const f = await createFixture(db);
    const result = await f.authority.execute(createPausedCall(f)) as Record<string, any>;
    expect(result.wake).toMatchObject({ status: "deferred", reason: "agent.not_invokable" });
    expect(result.task.id).toBeTruthy();
    expect(result.task.identifier).toBeTruthy();
    expect(result.task.assigneeActorId).toBe(f.pausedId);
    const created = await db.select().from(issues).where(and(eq(issues.companyId, f.companyId), eq(issues.id, result.task.id)));
    expect(created).toHaveLength(1);
    expect(created[0]).toMatchObject({ id: result.task.id, identifier: result.task.identifier, assigneeAgentId: f.pausedId, status: "todo" });
    const waits = await db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.agentId, f.pausedId),
    ));
    expect(waits.some(wake => wake.status === "skipped" && wake.reason === "agent.not_invokable"
      && (wake.payload as any)?.issueId === result.task.id
      && (wake.payload as any)?.executionWait?.reason === "paused")).toBe(true);
  });

  it("returns the same committed task for a same-key replay while paused", async () => {
    const f = await createFixture(db);
    const call = createPausedCall(f);
    const first = await f.authority.execute(call) as Record<string, any>;
    const second = await f.authority.execute(call) as Record<string, any>;
    expect(second.wake).toMatchObject({ status: "deferred", reason: "agent.not_invokable" });
    expect(second.task.id).toBe(first.task.id);
    expect(second.task.identifier).toBe(first.task.identifier);
    const created = await db.select().from(issues).where(and(
      eq(issues.companyId, f.companyId),
      eq(issues.originId, `paperclip-runner:create-task:${f.currentIssueId}:paused-child`),
    ));
    expect(created).toHaveLength(1);
  });

  it("reassigns to a paused agent with the committed task and a deferred wake", async () => {
    const f = await createFixture(db);
    const call = reassignPausedCall(f);
    const result = await f.authority.execute(call) as Record<string, any>;
    expect(result.wake).toMatchObject({ status: "deferred", reason: "agent.not_invokable" });
    expect(result.task).toMatchObject({ id: f.targetId, identifier: expect.stringContaining("-"), assigneeActorId: f.pausedId });
    expect(result.entityRefs).toContain(f.targetId);
    const [target] = await db.select().from(issues).where(eq(issues.id, f.targetId));
    expect(target).toMatchObject({ assigneeAgentId: f.pausedId, status: "todo", statusVersion: 1 });
    const replay = await f.authority.execute({ ...call, callId: "reassign-paused-replay" }) as Record<string, any>;
    expect(replay.wake).toMatchObject({ status: "deferred", reason: "agent.not_invokable" });
    expect(replay.task.id).toBe(f.targetId);
    expect(replay.stateRevision).toBe(1);
    const [afterReplay] = await db.select().from(issues).where(eq(issues.id, f.targetId));
    expect(afterReplay).toMatchObject({ assigneeAgentId: f.pausedId, statusVersion: 1 });
  });

  it("keeps invokable assignment and pre-commit refusals unchanged", async () => {
    const f = await createFixture(db);
    const result = await f.authority.execute({
      tool: "create_task",
      callId: "create-active",
      arguments: { idempotencyKey: "active-child", title: "Delegated active work", assigneeActorId: f.activeId },
    }) as Record<string, any>;
    expect(result.wake).toBeUndefined();
    expect(result.task.assigneeActorId).toBe(f.activeId);

    const before = await db.select().from(issues).where(eq(issues.companyId, f.companyId));
    await expect(f.authority.execute({
      tool: "create_task",
      callId: "create-invalid",
      arguments: { idempotencyKey: "invalid-child", title: "", assigneeActorId: f.pausedId },
    })).rejects.toThrow();
    const after = await db.select().from(issues).where(eq(issues.companyId, f.companyId));
    expect(after).toHaveLength(before.length);

    const unsaved = await createFixture(db, { enqueueWakeup: async () => { throw new Error("refused before a wait was saved"); } });
    await expect(unsaved.authority.execute(createPausedCall(unsaved))).rejects.toThrow("refused before a wait was saved");
    const unsavedCreated = await db.select().from(issues).where(and(
      eq(issues.companyId, unsaved.companyId),
      eq(issues.originId, `paperclip-runner:create-task:${unsaved.currentIssueId}:paused-child`),
    ));
    expect(unsavedCreated).toHaveLength(1);
  });

  it("releases the paused-agent create through lifecycle Resume exactly once without replaying the tool", async () => {
    const f = await createFixture(db);
    const call = createPausedCall(f);
    const result = await f.authority.execute(call) as Record<string, any>;
    expect(result.wake).toMatchObject({ status: "deferred", reason: "agent.not_invokable" });
    // A recovery pass while the agent is manually paused leaves the new task alone.
    const held = await f.heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: result.task.id });
    expect(held.escalated).toBe(0);
    const [heldTask] = await db.select().from(issues).where(eq(issues.id, result.task.id));
    expect(heldTask).toMatchObject({ status: "todo", assigneeAgentId: f.pausedId });
    const pausedRuns = await db.select().from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.agentId, f.pausedId),
    ));
    expect(pausedRuns).toHaveLength(0);

    const lifecycle = createAgentLifecycle(db);
    await lifecycle.resumeAgent(f.pausedId);
    await lifecycleWorker.process(f.pausedId);
    const [resumedAgent] = await db.select().from(agents).where(eq(agents.id, f.pausedId));
    expect(resumedAgent).toMatchObject({ lifecycleState: "ready", lifecycleHolds: [] });
    expect(["active", "idle"]).toContain(resumedAgent!.status);

    // Production's post-Resume passes: deferred receipt work and stranded recovery.
    await f.heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    await f.heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: result.task.id });
    await f.heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: result.task.id });
    await f.heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });

    const created = await db.select().from(issues).where(and(eq(issues.companyId, f.companyId), eq(issues.id, result.task.id)));
    expect(created).toHaveLength(1);
    expect(created[0]!.assigneeAgentId).toBe(f.pausedId);
    expect(["todo", "in_progress"]).toContain(created[0]!.status);
    const runs = (await db.select().from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.agentId, f.pausedId),
    ))).filter(run => (run.contextSnapshot as any)?.issueId === result.task.id || run.nativeIssueId === result.task.id);
    expect(runs).toHaveLength(1);
    const wakes = (await db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.agentId, f.pausedId),
    ))).filter(wake => (wake.payload as any)?.issueId === result.task.id && wake.status !== "skipped");
    expect(wakes).toHaveLength(1);
    expect(wakes[0]?.runId).toBe(runs[0]?.id);
  });

  it("reports a create to a budget-stopped agent as needing intervention, not deferred", async () => {
    const f = await createFixture(db);
    const budgets = budgetService(db);
    await db.insert(costEvents).values({
      companyId: f.companyId, agentId: f.activeId, provider: "test", model: "paused-assignee",
      costCents: 200, occurredAt: new Date(),
    });
    await budgets.upsertPolicy(f.companyId, {
      scopeType: "agent", scopeId: f.activeId, amount: 100, metric: "billed_cents",
      windowKind: "lifetime", hardStopEnabled: true, notifyEnabled: false,
    }, f.userId);
    await flushBudgetEvaluationWork(db, { companyId: f.companyId });
    await lifecycleWorker.process(f.activeId);
    const [stoppedAgent] = await db.select().from(agents).where(eq(agents.id, f.activeId));
    expect(stoppedAgent).toMatchObject({ lifecycleState: "paused", lifecycleHolds: ["budget"] });

    const result = await f.authority.execute({
      tool: "create_task", callId: "create-budget-stopped",
      arguments: { idempotencyKey: "budget-child", title: "Budget-stopped work", assigneeActorId: f.activeId },
    }) as Record<string, any>;
    expect(result.task).toMatchObject({ assigneeActorId: f.activeId, status: "todo" });

    // What really happens after recovery and a board budget raise: recovery
    // blocks the task because no cancelled run exists to restore.
    const recovery = await f.heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: result.task.id });
    expect(recovery.escalated).toBe(1);
    const [blocked] = await db.select().from(issues).where(eq(issues.id, result.task.id));
    expect(blocked).toMatchObject({ status: "blocked", assigneeAgentId: f.activeId });
    const actions = await db.select().from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, f.companyId), eq(issueRecoveryActions.sourceIssueId, result.task.id),
    ));
    expect(actions).toHaveLength(1);

    const [incident] = await db.select().from(budgetIncidents).where(and(
      eq(budgetIncidents.companyId, f.companyId), eq(budgetIncidents.status, "open"),
    ));
    expect(incident).toMatchObject({ thresholdType: "hard" });
    await budgets.resolveIncident(f.companyId, incident!.id, { action: "raise_budget_and_resume", amount: 500 }, f.userId, "test");
    await lifecycleWorker.process(f.activeId);
    await f.heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    await f.heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: result.task.id });

    const [afterRaise] = await db.select().from(issues).where(eq(issues.id, result.task.id));
    expect(afterRaise).toMatchObject({ status: "blocked", assigneeAgentId: f.activeId });
    const wakes = (await db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.agentId, f.activeId),
    ))).filter(wake => (wake.payload as any)?.issueId === result.task.id && wake.status !== "skipped");
    expect(wakes).toEqual([]);
    const runs = (await db.select().from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.agentId, f.activeId),
    ))).filter(run => (run.contextSnapshot as any)?.issueId === result.task.id || run.nativeIssueId === result.task.id);
    expect(runs).toEqual([]);

    // The committed receipt still comes back, but names the intervention it needs.
    expect(result.wake).toMatchObject({ status: "needs_intervention", reason: "budget.blocked" });
    expect(result.wake.message).toEqual(expect.any(String));
  });

  it("reports reassigning running work to a manually paused agent as needing intervention, not deferred", async () => {
    const f = await createFixture(db);
    const priorRunId = randomUUID();
    await db.insert(heartbeatRuns).values({
      id: priorRunId, companyId: f.companyId, agentId: f.managerId, status: "running",
      runtimeMode: "legacy", nativeIssueId: f.targetId, invocationSource: "assignment",
      triggerDetail: "system", contextSnapshot: { issueId: f.targetId },
    });
    await db.update(issues).set({
      assigneeAgentId: f.managerId, status: "in_progress", executionRunId: priorRunId,
    }).where(eq(issues.id, f.targetId));
    const [preparedTarget] = await db.select({ statusVersion: issues.statusVersion }).from(issues).where(eq(issues.id, f.targetId));

    const result = await f.authority.execute({
      ...reassignPausedCall(f),
      arguments: { ...reassignPausedCall(f).arguments, expectedStatusVersion: preparedTarget!.statusVersion },
    }) as Record<string, any>;
    expect(result.task).toMatchObject({ id: f.targetId, assigneeActorId: f.pausedId });
    const [priorRun] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, priorRunId));
    expect(priorRun).toMatchObject({ status: "cancelled", errorCode: "issue_reassigned" });

    // Recovery sees a stopped run owned by the previous agent, not the paused
    // assignee, so it blocks instead of waiting for the pause.
    const recovery = await f.heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: f.targetId });
    expect(recovery.escalated).toBe(1);
    const [blocked] = await db.select().from(issues).where(eq(issues.id, f.targetId));
    expect(blocked).toMatchObject({ status: "blocked", assigneeAgentId: f.pausedId });
    const actions = await db.select().from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, f.companyId), eq(issueRecoveryActions.sourceIssueId, f.targetId),
    ));
    expect(actions).toHaveLength(1);

    // Resume of the paused assignee promotes held intents, but nothing reopens
    // or wakes this blocked task without replaying the tool call.
    const lifecycle = createAgentLifecycle(db);
    await lifecycle.resumeAgent(f.pausedId);
    await lifecycleWorker.process(f.pausedId);
    await f.heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    await f.heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: f.targetId });
    const [afterResume] = await db.select().from(issues).where(eq(issues.id, f.targetId));
    expect(afterResume).toMatchObject({ status: "blocked", assigneeAgentId: f.pausedId });
    const wakes = (await db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.agentId, f.pausedId),
    ))).filter(wake => (wake.payload as any)?.issueId === f.targetId);
    expect(wakes.filter(wake => wake.status !== "skipped")).toEqual([]);
    const runs = (await db.select().from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.agentId, f.pausedId),
    ))).filter(run => (run.contextSnapshot as any)?.issueId === f.targetId || run.nativeIssueId === f.targetId);
    expect(runs).toEqual([]);

    // The committed reassignment receipt still comes back, but names the intervention.
    expect(result.wake).toMatchObject({ status: "needs_intervention", reason: "agent.not_invokable" });
    expect(result.wake.message).toEqual(expect.any(String));
  });
});
