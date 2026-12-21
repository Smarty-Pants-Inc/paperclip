import { spawn, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { and, asc, eq } from "drizzle-orm";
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
import { createWakeAdmissionReader, createWakeAdmissionWriter } from "../modules/wake-queue/adapters/postgres.js";
import { createAdmitWakeBehindIssueExecution } from "../modules/wake-queue/application/use-cases.js";
import { createWakeQueue, type WakeQueueDeps } from "../modules/wake-queue/index.js";
import { filterZombieCoalesceTarget, heartbeatService } from "../services/heartbeat.js";
import { createHeartbeatRunState } from "../services/heartbeat/run-state.js";
import { mergeCoalescedContextSnapshot } from "../services/heartbeat/run-preparation.js";
import { shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake } from "../services/heartbeat/queue.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// Fork: a person's comment wake ahead of deferred system follow-ups must not
// lose a child completion report, must bound starvation per receipt, and must
// keep card answers at person priority. The fixture is a chat task on real
// PostgreSQL with no mocks and no fixed sleeps.
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("person comment wake rework on a chat task", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("person-comment-wake-rework-");
    db = createDb(temporary.connectionString);
  }, 120_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
  });

  beforeEach(async () => {
    await db.execute(`truncate table companies cascade`);
  });

  afterEach(async () => {
    for (const [id, entry] of [...runningProcesses.entries()]) {
      runningProcesses.delete(id);
      const child = entry.child as ChildProcess | null | undefined;
      if (!child || child.exitCode !== null) continue;
      const closed = once(child, "close").catch(() => undefined);
      try { child.stdin?.end(); } catch { /* already closed */ }
      if (!child.killed) child.kill();
      await closed;
    }
  });

  async function fixture() {
    const companyId = randomUUID();
    const userId = `user-${randomUUID()}`;
    const agentId = randomUUID();
    const issueId = randomUUID();
    await db.insert(authUsers).values({
      id: userId, name: "Person", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date(),
    }).onConflictDoNothing();
    await db.insert(companies).values({
      id: companyId, name: "Wake rework", issuePrefix: `WR${companyId.replaceAll("-", "").slice(0, 6)}`,
      defaultResponsibleUserId: userId, requireBoardApprovalForNewAgents: false,
    });
    await db.insert(companyMemberships).values({
      companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner",
    });
    await db.insert(agents).values({
      id: agentId, companyId, name: "Task worker", role: "engineer", status: "idle",
      adapterType: "process", adapterConfig: {},
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } }, permissions: {},
    });
    await db.insert(issues).values({
      id: issueId, companyId, title: "Chat task with a comment and a system follow-up", status: "in_progress",
      assigneeAgentId: agentId, scope: "chat",
      // A real CHAT task.
      conversationAgentId: agentId, conversationUserId: userId, conversationState: "active",
    });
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

    async function insertRunningRun(input: { contextSnapshot: Record<string, unknown>; startedAt: Date; wakeupRequestId?: string | null }) {
      const runId = randomUUID();
      await db.insert(heartbeatRuns).values({
        id: runId, companyId, agentId, issueId, nativeIssueId: issueId, status: "running", runtimeMode: "process",
        invocationSource: "on_demand", startedAt: input.startedAt, wakeupRequestId: input.wakeupRequestId ?? null,
        contextSnapshot: input.contextSnapshot,
      });
      await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
      const child = spawn(process.execPath, ["-e", "process.stdin.resume()"], { stdio: ["pipe", "ignore", "ignore"] });
      runningProcesses.set(runId, { child, graceSec: 1, processGroupId: null });
      return runId;
    }

    async function finishRun(runId: string) {
      const entry = runningProcesses.get(runId);
      if (entry) {
        runningProcesses.delete(runId);
        const child = entry.child as ChildProcess | null | undefined;
        try { child?.stdin?.end(); } catch { /* already closed */ }
      }
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() })
        .where(eq(heartbeatRuns.id, runId));
    }

    async function closeIssue(runId: string) {
      await finishRun(runId);
      await db.update(issues).set({
        // The schema only allows a chat identity on an open task; closing a
        // chat task releases the conversation identity with the completion.
        status: "done", completedAt: new Date(), executionRunId: null, executionAgentNameKey: null,
        executionLockedAt: null, updatedAt: new Date(),
        conversationAgentId: null, conversationUserId: null, conversationState: null,
      }).where(eq(issues.id, issueId));
    }

    async function insertComment(body: string, authorUserId = userId) {
      const id = randomUUID();
      await db.insert(issueComments).values({
        id, companyId, issueId, authorType: "user", authorUserId,
        body, createdAt: new Date(), updatedAt: new Date(),
      });
      return id;
    }

    async function insertDeferred(input: {
      id?: string;
      requestedAt?: Date;
      requestedByActorType: string;
      requestedByActorId: string;
      reason: string;
      payload: Record<string, unknown>;
      source?: string;
    }) {
      const id = input.id ?? randomUUID();
      await db.insert(agentWakeupRequests).values({
        id, companyId, agentId, source: input.source ?? "automation", triggerDetail: "system",
        reason: input.reason, status: "deferred_issue_execution",
        requestedByActorType: input.requestedByActorType, requestedByActorId: input.requestedByActorId,
        requestedAt: input.requestedAt ?? new Date(), payload: input.payload,
      });
      return id;
    }

    const release = (runId: string) => wakeQueue.releaseIssueExecution({
      companyId, runId, now: new Date(), suppressImmediateRecovery: true,
    });
    const run = async (runId: string) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!;
    const wake = async (wakeId: string) => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wakeId)))[0]!;
    const deferredWakes = () => db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId),
      eq(agentWakeupRequests.status, "deferred_issue_execution"),
    )).orderBy(asc(agentWakeupRequests.requestedAt), asc(agentWakeupRequests.id));

    return { companyId, userId, agentId, issueId, wakeQueue, heartbeat, insertRunningRun, finishRun, closeIssue,
      insertComment, insertDeferred, release, run, wake, deferredWakes };
  }

  it("keeps a child completion report queued behind a person comment instead of cancelling it unread", async () => {
    const f = await fixture();
    const childId = randomUUID();
    const decisionId = randomUUID();
    const priorComment = await f.insertComment("Start the child work.");
    const childWakeId = await f.insertDeferred({
      requestedAt: new Date(Date.now() - 5_000),
      requestedByActorType: "system",
      requestedByActorId: `native-status-wake-dispatch:${randomUUID()}`,
      reason: "issue_execution_deferred",
      payload: {
        issueId: f.issueId, taskId: f.issueId,
        _paperclipWakeContext: {
          issueId: f.issueId, taskId: f.issueId, wakeReason: "issue_children_completed",
          nativeChildCompletionDecisionId: decisionId, completedChildIssueId: childId,
        },
      },
    });
    // The finishing run is a person-comment run that started after the child
    // report was saved. A split chat comment wake must not let this report die.
    const activeRunId = await f.insertRunningRun({
      startedAt: new Date(Date.now() - 1_000),
      contextSnapshot: {
        issueId: f.issueId, taskId: f.issueId, wakeReason: "issue_commented",
        wakeCommentId: priorComment, wakeCommentIds: [priorComment], source: "issue.comment",
      },
    });
    const commentId = await f.insertComment("Please include the child summary.");
    expect(await f.heartbeat.wakeup(f.agentId, {
      source: "automation", triggerDetail: "system", reason: "issue_commented",
      payload: { issueId: f.issueId, commentId },
      contextSnapshot: {
        issueId: f.issueId, taskId: f.issueId, commentId, wakeCommentId: commentId, wakeCommentIds: [commentId],
        source: "issue.comment", wakeReason: "issue_commented",
      },
      requestedByActorType: "user", requestedByActorId: f.userId,
    })).toBeNull();

    await f.closeIssue(activeRunId);
    const first = await f.release(activeRunId);
    expect(first.outcome.kind).toBe("promoted");
    const commentRunId = first.outcome.kind === "promoted" ? first.outcome.run.id : "";
    // On the old head, the child report is cancelled unread before the comment
    // wake can reopen the finished task. The report stays queued here.
    expect((await f.wake(childWakeId)).status).toBe("deferred_issue_execution");
    const issueAfter = (await db.select({ status: issues.status }).from(issues).where(eq(issues.id, f.issueId)))[0]!;
    expect(issueAfter.status).not.toBe("done");

    await f.finishRun(commentRunId);
    const second = await f.release(commentRunId);
    expect(second.outcome.kind).toBe("promoted");
    const reportRunId = second.outcome.kind === "promoted" ? second.outcome.run.id : "";
    const promotedRun = await f.run(reportRunId);
    expect(promotedRun.wakeupRequestId).toBe(childWakeId);
    expect((await f.wake(childWakeId)).status).not.toBe("cancelled");
    expect(promotedRun.contextSnapshot).toMatchObject({
      nativeChildCompletionDecisionId: decisionId,
      completedChildIssueId: childId,
    });
  }, 60_000);

  it("bounds system follow-up starvation per receipt: one person comment receipt may pass it, then it goes first", async () => {
    const f = await fixture();
    const deliveryId = randomUUID();
    const systemWakeId = await f.insertDeferred({
      requestedAt: new Date(Date.now() - 10_000),
      requestedByActorType: "system",
      requestedByActorId: "chat_completion_delivery",
      reason: "issue_execution_deferred",
      payload: {
        issueId: f.issueId, chatCompletionDeliveryIds: [deliveryId],
        _paperclipWakeContext: {
          issueId: f.issueId, taskId: f.issueId, wakeReason: "chat_task_completed",
          chatCompletionDeliveryIds: [deliveryId],
        },
      },
    });
    const firstComment = await f.insertComment("First follow-up note.");
    const firstWakeId = await f.insertDeferred({
      requestedAt: new Date(Date.now() - 5_000),
      requestedByActorType: "user", requestedByActorId: f.userId,
      reason: "issue_execution_deferred",
      payload: {
        issueId: f.issueId, commentId: firstComment, mutation: "comment",
        _paperclipWakeContext: {
          issueId: f.issueId, taskId: f.issueId, commentId: firstComment,
          wakeCommentId: firstComment, wakeCommentIds: [firstComment],
        },
      },
    });
    const activeRunId = await f.insertRunningRun({
      startedAt: new Date(Date.now() - 20_000), contextSnapshot: { issueId: f.issueId, taskId: f.issueId },
    });
    await f.finishRun(activeRunId);
    const first = await f.release(activeRunId);
    expect(first.outcome.kind).toBe("promoted");
    const firstRunId = first.outcome.kind === "promoted" ? first.outcome.run.id : "";
    expect((await f.run(firstRunId)).wakeupRequestId).toBe(firstWakeId);

    const secondComment = await f.insertComment("Second follow-up note.");
    const secondWakeId = await f.insertDeferred({
      requestedAt: new Date(Date.now() - 1_000),
      requestedByActorType: "user", requestedByActorId: f.userId,
      reason: "issue_execution_deferred",
      payload: {
        issueId: f.issueId, commentId: secondComment, mutation: "comment",
        _paperclipWakeContext: {
          issueId: f.issueId, taskId: f.issueId, commentId: secondComment,
          wakeCommentId: secondComment, wakeCommentIds: [secondComment],
        },
      },
    });
    await f.finishRun(firstRunId);
    const second = await f.release(firstRunId);
    expect(second.outcome.kind).toBe("promoted");
    const secondRunId = second.outcome.kind === "promoted" ? second.outcome.run.id : "";
    expect((await f.run(secondRunId)).wakeupRequestId).toBe(systemWakeId);
    expect((await f.deferredWakes()).map(row => row.id)).toEqual([secondWakeId]);
  }, 60_000);

  it("keeps a card answer ahead of an older deferred system follow-up when a card answer run finishes", async () => {
    const f = await fixture();
    const deliveryId = randomUUID();
    const systemWakeId = await f.insertDeferred({
      requestedAt: new Date(Date.now() - 10_000),
      requestedByActorType: "system",
      requestedByActorId: "chat_completion_delivery",
      reason: "issue_execution_deferred",
      payload: {
        issueId: f.issueId, chatCompletionDeliveryIds: [deliveryId],
        _paperclipWakeContext: {
          issueId: f.issueId, taskId: f.issueId, wakeReason: "chat_task_completed",
          chatCompletionDeliveryIds: [deliveryId],
        },
      },
    });
    const cardId = randomUUID();
    const finishingCardId = randomUUID();
    const cardAnswerWakeId = await f.insertDeferred({
      requestedAt: new Date(Date.now() - 3_000),
      requestedByActorType: "user", requestedByActorId: f.userId,
      reason: "issue_execution_deferred",
      payload: {
        issueId: f.issueId, mutation: "interaction", interactionId: cardId,
        interactionKind: "request_question", interactionStatus: "answered",
        _paperclipWakeContext: {
          issueId: f.issueId, taskId: f.issueId, wakeReason: "issue_commented",
          source: "issue.interaction.respond", interactionId: cardId,
          interactionKind: "request_question", interactionStatus: "answered",
        },
      },
    });
    // A card answer run shares issue_commented but is not a plain comment run.
    const finishingRunId = await f.insertRunningRun({
      startedAt: new Date(Date.now() - 5_000),
      contextSnapshot: {
        issueId: f.issueId, taskId: f.issueId, wakeReason: "issue_commented",
        source: "issue.interaction.respond", interactionId: finishingCardId,
        interactionKind: "request_question", interactionStatus: "answered",
      },
    });
    await f.finishRun(finishingRunId);
    const released = await f.release(finishingRunId);
    expect(released.outcome.kind).toBe("promoted");
    const runId = released.outcome.kind === "promoted" ? released.outcome.run.id : "";
    expect((await f.run(runId)).wakeupRequestId).toBe(cardAnswerWakeId);
    expect((await f.deferredWakes()).map(row => row.id)).toEqual([systemWakeId]);
  }, 60_000);

  it("partitions durable admission by exact actor before a deferred merge on real postgres", async () => {
    const f = await fixture();
    const activeActorId = `owner-${randomUUID()}`;
    const otherActorId = `other-${randomUUID()}`;
    const activeWakeId = randomUUID();
    await db.insert(agentWakeupRequests).values({
      id: activeWakeId, companyId: f.companyId, agentId: f.agentId,
      source: "automation", reason: "issue_commented", status: "claimed",
      requestedByActorType: "user", requestedByActorId: activeActorId,
      payload: { issueId: f.issueId },
    });
    const activeRunId = await f.insertRunningRun({
      startedAt: new Date(Date.now() - 1_000), wakeupRequestId: activeWakeId,
      contextSnapshot: { issueId: f.issueId, taskKey: f.issueId, taskId: f.issueId },
    });
    const existingDeferredId = await f.insertDeferred({
      requestedAt: new Date(Date.now() - 5_000),
      requestedByActorType: "user", requestedByActorId: activeActorId,
      reason: "issue_execution_deferred",
      payload: { issueId: f.issueId },
    });
    const durableReceiptId = randomUUID();
    const result = await db.transaction(async (tx) => {
      const admit = createAdmitWakeBehindIssueExecution({
        reader: createWakeAdmissionReader(tx as never, f.companyId),
        writer: createWakeAdmissionWriter(tx as never, f.companyId),
        helpers: {
          filterZombieCoalesceTarget,
          mergeCoalescedContextSnapshot,
          shouldDeferFollowupWakeForSameIssue,
          shouldQueueFollowupForRunningIssueWake,
        },
      });
      return admit({
        companyId: f.companyId, issueId: f.issueId, agentId: f.agentId,
        agentNameKey: "task worker", issueExecutionAgentNameKey: null,
        activeExecutionRun: {
          id: activeRunId, agentId: f.agentId, status: "running",
          wakeupRequestId: activeWakeId,
          contextSnapshot: { issueId: f.issueId, taskKey: f.issueId, taskId: f.issueId },
        },
        liveRunExecutions: { has: () => true },
        durableReceipt: { id: durableReceiptId, requestedAt: new Date() },
        wakeCommentId: null, forceFreshSession: false,
        contextSnapshot: { issueId: f.issueId, taskId: f.issueId, wakeReason: "issue_commented" },
        source: "automation", triggerDetail: "system", payload: { issueId: f.issueId },
        requestedByActorType: "user", requestedByActorId: otherActorId,
        idempotencyKey: `durable:${durableReceiptId}`,
      });
    });
    expect(result).toEqual({ kind: "deferred" });
    const saved = await f.wake(durableReceiptId);
    expect(saved).toMatchObject({ status: "deferred_issue_execution", requestedByActorId: otherActorId });
    const untouched = await f.wake(existingDeferredId);
    expect(untouched.coalescedCount).toBe(0);
    const activeRun = await f.run(activeRunId);
    expect(activeRun.contextSnapshot).toMatchObject({ issueId: f.issueId, taskKey: f.issueId });
    expect(activeRun.contextSnapshot).not.toHaveProperty("wakeReason", "issue_commented");
  }, 60_000);
});
