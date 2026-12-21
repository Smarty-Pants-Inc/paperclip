import { spawn, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { and, asc, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import {
  agentWakeupRequests,
  agents,
  authUsers,
  companies,
  companyMemberships,
  createDb,
  heartbeatRuns,
  issueComments,
  issues,
} from "@paperclipai/db";
import { runningProcesses } from "../adapters/index.js";
import { createWakeQueue, type WakeQueueDeps } from "../modules/wake-queue/index.js";
import { filterZombieCoalesceTarget, heartbeatService } from "../services/heartbeat.js";
import { createHeartbeatRunState } from "../services/heartbeat/run-state.js";
import { mergeCoalescedContextSnapshot } from "../services/heartbeat/run-preparation.js";
import { shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake } from "../services/heartbeat/queue.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// A person's plain task comment and an unstarted system follow-up (a chat
// completion report or a monitor check) may wait on the same task and agent.
// The comment must keep its own deferred wake and dispatch first; the system
// follow-up stays deferred and still runs afterwards. Once a system follow-up
// is already deferred, at most one person-comment run may pass it: a newer
// comment waits for the older system wake, so continuous comments do not
// starve it.
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("a person's comment and a deferred system follow-up on the same task", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("person-comment-system-wake-");
    db = createDb(temporary.connectionString);
  }, 120_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
  });

  beforeEach(async () => {
    await db.execute(sql`truncate table companies cascade`);
  });

  afterEach(async () => {
    for (const [id, entry] of [...runningProcesses.entries()]) {
      runningProcesses.delete(id);
      const child = entry.child as ChildProcess | null | undefined;
      const closed = child && !child.killed ? once(child, "close").catch(() => undefined) : null;
      try { child?.stdin?.end(); } catch { /* already closed */ }
      if (closed) await Promise.race([closed, new Promise(resolve => setTimeout(resolve, 2_000))]);
    }
  });

  async function fixture() {
    const companyId = randomUUID();
    const userId = `user-${randomUUID()}`;
    const agentId = randomUUID();
    const issueId = randomUUID();
    const liveRunId = randomUUID();
    const liveStartedAt = new Date(Date.now() - 60_000);
    await db.insert(authUsers).values({
      id: userId, name: "Person", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date(),
    }).onConflictDoNothing();
    await db.insert(companies).values({
      id: companyId, name: "Wake order", issuePrefix: `WO${companyId.replaceAll("-", "").slice(0, 6)}`,
      defaultResponsibleUserId: userId, requireBoardApprovalForNewAgents: false,
    });
    await db.insert(companyMemberships).values({
      companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner",
    });
    await db.insert(agents).values({
      id: agentId, companyId, name: "Task worker", role: "engineer", status: "idle",
      adapterType: "process", adapterConfig: {}, runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } }, permissions: {},
    });
    await db.insert(issues).values({
      id: issueId, companyId, title: "Comment behind a system follow-up", status: "in_progress",
      assigneeAgentId: agentId,
    });
    await db.insert(heartbeatRuns).values({
      id: liveRunId, companyId, agentId, issueId, nativeIssueId: issueId, status: "running", runtimeMode: "process",
      invocationSource: "on_demand", startedAt: liveStartedAt,
      contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_commented" },
    });
    await db.update(issues).set({ executionRunId: liveRunId }).where(eq(issues.id, issueId));
    const child = spawn(process.execPath, ["-e", "process.stdin.resume()"], { stdio: ["pipe", "ignore", "ignore"] });
    runningProcesses.set(liveRunId, { child, graceSec: 1, processGroupId: null });

    const resolveSessionBeforeForWakeup: WakeQueueDeps["resolveSessionBeforeForWakeup"] = async ({ companyId: c, agentId: a, taskKey }) => {
      const [agent] = await db.select().from(agents).where(and(eq(agents.companyId, c), eq(agents.id, a)));
      return agent && taskKey ? createHeartbeatRunState(db).resolveSessionBeforeForWakeup(agent, taskKey) : null;
    };
    const wakeQueue = createWakeQueue(db, {
      resolveResponsibleUserId: async () => userId,
      getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }),
      resolveSessionBeforeForWakeup,
      wakeAdmissionHelpers: {
        filterZombieCoalesceTarget,
        mergeCoalescedContextSnapshot,
        shouldDeferFollowupWakeForSameIssue,
        shouldQueueFollowupForRunningIssueWake,
      },
      recovery: {
        escalateStrandedAssignedIssue: async () => undefined,
        escalateStrandedRecoveryIssueInPlace: async () => undefined,
      },
    });
    const heartbeat = heartbeatService(db);
    // Order by payload issueId without relying on the jsonb operator overload.
    const wakes = () => db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.agentId, agentId),
    )).orderBy(asc(agentWakeupRequests.requestedAt), asc(agentWakeupRequests.id)).then(rows =>
      rows.filter(row => (row.payload as Record<string, unknown> | null)?.issueId === issueId));
    const deferred = async () => (await wakes()).filter(row => row.status === "deferred_issue_execution");

    async function submitSystem(label: string, at?: Date) {
      const deliveryId = randomUUID();
      await heartbeat.wakeup(agentId, {
        source: "automation", triggerDetail: "system", reason: "chat_task_completed",
        idempotencyKey: `chat-completion:${deliveryId}:0`, allowRunCoalescing: false,
        requestedByActorType: "system", requestedByActorId: "chat_completion_delivery",
        payload: { issueId, chatCompletionDeliveryIds: [deliveryId] },
        contextSnapshot: {
          issueId, taskId: issueId, wakeReason: "chat_task_completed", chatCompletionDeliveryIds: [deliveryId],
        },
      });
      const [wake] = (await wakes()).filter(row => row.requestedByActorType === "system" &&
        JSON.stringify(row.payload).includes(deliveryId));
      if (!wake) throw new Error(`system follow-up ${label} was not saved`);
      if (at) {
        await db.update(agentWakeupRequests).set({ requestedAt: at }).where(eq(agentWakeupRequests.id, wake.id));
      }
      return { deliveryId, wakeId: wake.id };
    }

    async function submitPersonComment(body: string) {
      const commentId = randomUUID();
      await db.insert(issueComments).values({
        id: commentId, companyId, issueId, authorType: "user", authorUserId: userId,
        body, createdAt: new Date(), updatedAt: new Date(),
      });
      await heartbeat.wakeup(agentId, {
        source: "automation", triggerDetail: "system", reason: "issue_commented",
        payload: { issueId, commentId, mutation: "comment" },
        requestedByActorType: "user", requestedByActorId: userId,
        contextSnapshot: {
          issueId, taskId: issueId, commentId, wakeCommentId: commentId, wakeCommentIds: [commentId],
          source: "issue.comment", wakeReason: "issue_commented",
        },
      });
      const wake = (await wakes()).find(row => JSON.stringify(row.payload).includes(commentId) &&
        (row.payload as Record<string, unknown>)._paperclipWakeContext !== undefined &&
        Array.isArray(((row.payload as Record<string, unknown>)._paperclipWakeContext as Record<string, unknown>).wakeCommentIds) &&
        (((row.payload as Record<string, unknown>)._paperclipWakeContext as Record<string, unknown>).wakeCommentIds as string[]).includes(commentId));
      if (!wake) throw new Error("person comment wake was not saved");
      return { commentId, wakeId: wake.id };
    }

    async function finishLiveRun() {
      runningProcesses.delete(liveRunId);
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() })
        .where(eq(heartbeatRuns.id, liveRunId));
    }
    async function finishRun(runId: string) {
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() })
        .where(eq(heartbeatRuns.id, runId));
    }
    const release = (runId: string) => wakeQueue.releaseIssueExecution({
      companyId, runId, now: new Date(), suppressImmediateRecovery: true,
    });
    const run = async (runId: string) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!;

    return { companyId, userId, agentId, issueId, liveRunId, liveStartedAt, submitSystem, submitPersonComment, deferred,
      finishLiveRun, finishRun, release, run };
  }

  it("gives a person's comment its own wake, dispatches it first, and still runs the system follow-up after", async () => {
    const f = await fixture();
    const system = await f.submitSystem("report");
    const comment = await f.submitPersonComment("Please also check the second case.");

    const before = await f.deferred();
    expect(before.map(w => w.id).sort()).toEqual([system.wakeId, comment.wakeId].sort());
    const systemWake = before.find(w => w.id === system.wakeId)!;
    const commentWake = before.find(w => w.id === comment.wakeId)!;
    expect(systemWake.payload).toMatchObject({
      issueId: f.issueId,
      chatCompletionDeliveryIds: [system.deliveryId],
      _paperclipWakeContext: { wakeReason: "chat_task_completed" },
    });
    expect((systemWake.payload as any)._paperclipWakeContext.wakeCommentIds).toBeUndefined();
    expect(commentWake.payload).toMatchObject({
      issueId: f.issueId,
      commentId: comment.commentId,
      _paperclipWakeContext: { wakeReason: "issue_commented", wakeCommentIds: [comment.commentId] },
    });
    expect((commentWake.payload as any).chatCompletionDeliveryIds).toBeUndefined();

    await f.finishLiveRun();
    const first = await f.release(f.liveRunId);
    expect(first.outcome.kind).toBe("promoted");
    const firstRunId = first.outcome.kind === "promoted" ? first.outcome.run.id : "";
    const firstRun = await f.run(firstRunId);
    expect(firstRun.wakeupRequestId).toBe(comment.wakeId);
    expect(firstRun.contextSnapshot).toMatchObject({
      wakeReason: "issue_commented", wakeCommentIds: [comment.commentId],
    });
    expect(firstRun.contextSnapshot?.chatCompletionDeliveryIds).toBeUndefined();
    expect((await f.deferred()).map(w => w.id)).toEqual([system.wakeId]);

    await f.finishRun(firstRunId);
    const second = await f.release(firstRunId);
    expect(second.outcome.kind).toBe("promoted");
    const secondRunId = second.outcome.kind === "promoted" ? second.outcome.run.id : "";
    const secondRun = await f.run(secondRunId);
    expect(secondRun.wakeupRequestId).toBe(system.wakeId);
    expect(secondRun.contextSnapshot).toMatchObject({
      wakeReason: "chat_task_completed", chatCompletionDeliveryIds: [system.deliveryId],
    });
    expect(await f.deferred()).toEqual([]);
  }, 60_000);

  it("control: a second person comment joins the first person wake, not the system wake", async () => {
    const f = await fixture();
    const system = await f.submitSystem("report");
    const first = await f.submitPersonComment("First note.");
    const second = await f.submitPersonComment("Second note.");

    const before = await f.deferred();
    expect(before.map(w => w.id).sort()).toEqual([system.wakeId, first.wakeId].sort());
    const systemWake = before.find(w => w.id === system.wakeId)!;
    const personWake = before.find(w => w.id === first.wakeId)!;
    expect((systemWake.payload as any)._paperclipWakeContext).toMatchObject({ wakeReason: "chat_task_completed" });
    expect((systemWake.payload as any)._paperclipWakeContext.wakeCommentIds).toBeUndefined();
    expect((personWake.payload as any)._paperclipWakeContext.wakeCommentIds).toEqual([first.commentId, second.commentId]);
    expect(personWake.status).toBe("deferred_issue_execution");
    expect(personWake.coalescedCount).toBeGreaterThanOrEqual(1);
  }, 60_000);

  it("control: two system wakes keep their arrival order", async () => {
    const f = await fixture();
    const first = await f.submitSystem("first", new Date(Date.now() - 20_000));
    const second = await f.submitSystem("second", new Date(Date.now() - 10_000));
    expect((await f.deferred()).map(w => w.id)).toEqual([first.wakeId, second.wakeId]);

    await f.finishLiveRun();
    const one = await f.release(f.liveRunId);
    expect(one.outcome.kind).toBe("promoted");
    const oneRunId = one.outcome.kind === "promoted" ? one.outcome.run.id : "";
    expect((await f.run(oneRunId)).wakeupRequestId).toBe(first.wakeId);
    expect((await f.deferred()).map(w => w.id)).toEqual([second.wakeId]);

    await f.finishRun(oneRunId);
    const two = await f.release(oneRunId);
    expect(two.outcome.kind).toBe("promoted");
    const twoRunId = two.outcome.kind === "promoted" ? two.outcome.run.id : "";
    expect((await f.run(twoRunId)).wakeupRequestId).toBe(second.wakeId);
    expect(await f.deferred()).toEqual([]);
  }, 60_000);

  it("control: once one person-comment run passed a deferred system wake, the next release runs the system wake before newer comments", async () => {
    const f = await fixture();
    // The system follow-up was deferred before the live person-comment run
    // started, so that run already passed it. A newer comment stays behind it.
    const system = await f.submitSystem("report", new Date(f.liveStartedAt.getTime() - 10_000));
    const newer = await f.submitPersonComment("Newer note.");
    expect((await f.deferred()).map(w => w.id).sort()).toEqual([system.wakeId, newer.wakeId].sort());

    await f.finishLiveRun();
    const next = await f.release(f.liveRunId);
    expect(next.outcome.kind).toBe("promoted");
    const nextRunId = next.outcome.kind === "promoted" ? next.outcome.run.id : "";
    expect((await f.run(nextRunId)).wakeupRequestId).toBe(system.wakeId);
    expect((await f.deferred()).map(w => w.id)).toEqual([newer.wakeId]);
  }, 60_000);
});
