import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  agentWakeupRequests,
  agents,
  authUsers,
  companies,
  companyMemberships,
  createDb,
  heartbeatRuns,
  issues,
  type Db,
} from "@paperclipai/db";
import { startRecoveryPostgres } from "../../__tests__/helpers/recovery-postgres.js";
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
    { id: pausedId, companyId, name: "Paused worker", role: "engineer", status: "paused", adapterType: "paperclip_runner", runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } },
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

  beforeAll(async () => {
    temporary = await startRecoveryPostgres("paused-assignee-");
    db = createDb(temporary.connectionString);
  }, 120_000);

  afterAll(async () => {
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

  it("releases the saved wait for the committed task when the agent is resumed", async () => {
    const f = await createFixture(db);
    const call = createPausedCall(f);
    const result = await f.authority.execute(call) as Record<string, any>;
    expect(result.wake).toMatchObject({ status: "deferred", reason: "agent.not_invokable" });
    await db.update(agents).set({ status: "active" }).where(eq(agents.id, f.pausedId));
    const released = await f.authority.execute({ ...call, callId: "create-paused-resumed" }) as Record<string, any>;
    expect(released.wake).toBeUndefined();
    expect(released.task.id).toBe(result.task.id);
    const wakes = await db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.agentId, f.pausedId),
    ));
    const releasedWake = wakes.find(wake => wake.status !== "skipped" && (wake.payload as any)?.issueId === result.task.id);
    expect(releasedWake).toBeTruthy();
    const runs = await db.select().from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.agentId, f.pausedId),
    ));
    expect(runs.some(run => run.wakeupRequestId === releasedWake!.id)).toBe(true);
    const created = await db.select().from(issues).where(and(eq(issues.companyId, f.companyId), eq(issues.id, result.task.id)));
    expect(created).toHaveLength(1);
  });
});
