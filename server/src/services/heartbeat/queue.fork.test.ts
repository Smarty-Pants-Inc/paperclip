import type { Db } from "@paperclipai/db";
import { activityLog, authUsers, agents, agentTaskSessions, agentWakeupRequests, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { resolveExternalTestDatabaseUrl } from "../../__tests__/helpers/external-test-database.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createHeartbeatQueue, shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake } from "./queue.js";
import { createWakeQueue } from "../../modules/wake-queue/index.js";
import { mergeCoalescedContextSnapshot } from "./run-preparation.js";
import { withQueuedCommentIdsInWakePayload } from "../issue-queued-comment-queue.js";
import { prepareConversationTurn } from "../agent-conversations.js";
import { instanceSettingsService } from "../instance-settings.js";

import { createHeartbeatQueueTestDependencies as callbacks } from "../../__tests__/helpers/heartbeat-queue.js";

// Fork-only cases moved out of queue.test.ts, which stays byte-equal to upstream
// paperclipai/paperclip. Setup and helpers are copied from that file.

// Only the provider transport is substituted; admission, locks, identity, ACKs
// and deferred wake consumption below all execute against real PostgreSQL.
const automaticSteering = vi.hoisted(() => ({ available: false, closing: false, sent: [] as string[] }));
vi.mock("../native-runtime/native-session-executor.js", async importOriginal => {
  const actual = await importOriginal<typeof import("../native-runtime/native-session-executor.js")>();
  return { ...actual,
    getNativeSessionSteeringState: async () => ({ disposition: automaticSteering.available ? "available" : "temporarily_unavailable" }),
    steerNativeSession: async (input: { correlationId: string }) => {
      if (automaticSteering.closing) throw new actual.NativeSessionSteeringError("steering_stale_turn", "Held turn is closing");
      automaticSteering.sent.push(input.correlationId);
      return { turnId: "automatic-comment-turn" };
    },
  };
});

const external = resolveExternalTestDatabaseUrl("PAPERCLIP_QUEUE_TEST_DATABASE_URL");
const support = external ? { supported: true, reason: undefined } : await getEmbeddedPostgresTestSupport();
if (!support.supported) console.warn(`Skipping queue module database tests: ${support.reason}`);
describe.skipIf(!support.supported)("heartbeat queue database wiring", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: Db;
  beforeAll(async () => {
    if (!external) database = await startEmbeddedPostgresTestDatabase("paperclip-heartbeat-queue-module");
    db = createDb(external ?? database!.connectionString, { maxConnections: 4 });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    await db?.$client.end();
    await database?.cleanup();
  });
  beforeEach(async () => {
    await db.execute(sql`truncate table companies restart identity cascade`);
  });

  async function waitingConversationFixture() {
    const [user] = await db.insert(authUsers).values({ id: "queue-conversation-owner", name: "Owner",
      email: "queue-owner@paperclip.test", createdAt: new Date(), updatedAt: new Date() })
      .onConflictDoUpdate({ target: authUsers.id, set: { name: "Owner" } }).returning();
    const [company] = await db.insert(companies).values({ name: "Waiting conversation", issuePrefix: "WC" }).returning();
    const [agent] = await db.insert(agents).values({ companyId: company.id, name: "Chat agent", status: "idle", adapterType: "process" }).returning();
    const [issue] = await db.insert(issues).values({ companyId: company.id, title: "Waiting for input",
      assigneeAgentId: agent.id, responsibleUserId: user.id, conversationAgentId: agent.id,
      conversationUserId: user.id, conversationState: "waiting", status: "in_review" }).returning();
    const deps = callbacks(db);
    deps.getAgent.mockResolvedValue(agent);
    deps.instanceSettings.getExperimental.mockResolvedValue({ enableAgentChat: true } as Awaited<ReturnType<typeof deps.instanceSettings.getExperimental>>);
    deps.getSchedulingSuppression.mockResolvedValue({ suppressed: true, reason: "task_drain" });
    deps.getSchedulingSuppression.mockResolvedValueOnce({ suppressed: false, reason: null });
    await instanceSettingsService(db).updateExperimental({ enableAgentChat: true });
    return { user, company, agent, issue, deps, queue: createHeartbeatQueue(db, deps) };
  }

  it.each(["agent", "self", "person", "unavailable", "stopped", "reset", "fresh", "closing", "chat-disabled", "chat-enabled",
    "system", "notice", "presentation", "completion", "stage", "unsupported"] as const)(
    "automatically steers committed comments through the existing ACK path (%s)", async scenario => {
      const f = await waitingConversationFixture();
      const [recipient] = await db.update(agents).set({ adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", sessionContinuity: "continuous" } })
        .where(eq(agents.id, f.agent.id)).returning();
      f.deps.getAgent.mockResolvedValue(recipient);
      const [sender] = await db.insert(agents).values({ companyId: f.company.id, name: "Agent A", status: "idle", adapterType: "process" }).returning();
      await db.update(issues).set({ conversationAgentId: scenario.startsWith("chat-") ? recipient.id : null,
        conversationUserId: scenario.startsWith("chat-") ? f.user.id : null,
        conversationState: scenario.startsWith("chat-") ? "active" : null, status: "in_progress" }).where(eq(issues.id, f.issue.id));
      const [run] = await db.insert(heartbeatRuns).values({ companyId: f.company.id, agentId: recipient.id, nativeIssueId: f.issue.id,
        status: "running", runtimeMode: scenario === "unsupported" ? "legacy" : "native", contextSnapshot: { issueId: f.issue.id },
        resultJson: scenario === "stopped" ? { personStop: { requestedAt: new Date().toISOString() } } : {},
      }).returning();
      await db.update(issues).set({ executionRunId: run.id }).where(eq(issues.id, f.issue.id));
      const person = scenario === "person";
      const actorId = person ? f.user.id : scenario === "self" ? recipient.id : sender.id;
      const [comment] = await db.insert(issueComments).values({ companyId: f.company.id, issueId: f.issue.id,
        authorType: scenario === "system" ? "system" : person ? "user" : "agent",
        authorAgentId: person ? null : actorId, authorUserId: person ? actorId : null,
        body: scenario === "reset" ? "/new" : "Please use this update in your current run.",
        ...(scenario === "notice" ? { presentation: { kind: "system_notice" as const, tone: "info" as const, detailsDefaultOpen: false } } : {}),
        ...(scenario === "presentation" ? { metadata: { version: 1 as const, authorizationReason: "allow_chat_run_presentation", sections: [] } } : {}),
      }).returning();
      const flag = process.env.PAPERCLIP_AGENT_CHAT_STEERING;
      if (scenario === "chat-enabled") process.env.PAPERCLIP_AGENT_CHAT_STEERING = "true";
      else delete process.env.PAPERCLIP_AGENT_CHAT_STEERING;
      automaticSteering.available = scenario !== "unavailable";
      automaticSteering.closing = scenario === "closing";
      automaticSteering.sent = [];
      try {
        await f.queue.enqueueWakeup(recipient.id, { source: "on_demand",
          reason: scenario === "completion" ? "issue_children_completed" : scenario === "stage" ? "execution_review_requested" : "issue_commented",
          requestedByActorType: person ? "user" : "agent", requestedByActorId: actorId,
          payload: { issueId: f.issue.id, commentId: comment.id },
          contextSnapshot: { issueId: f.issue.id, wakeCommentId: comment.id, wakeCommentIds: [comment.id],
            ...(scenario === "fresh" ? { forceFreshSession: true } : {}) },
        });
        const expected = scenario === "agent" || scenario === "chat-enabled";
        const [saved] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id));
        const wakes = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, recipient.id));
        expect(automaticSteering.sent).toEqual(expected ? [comment.id] : []);
        expect(wakes).toHaveLength(1);
        expect(wakes[0].status).toBe(expected ? "cancelled" : "deferred_issue_execution");
        if (expected) {
          expect(saved.resultJson?.queuedSteeringAcknowledgements).toMatchObject({ [comment.id]: {
            status: "acknowledged", queueId: wakes[0].id, turnId: "automatic-comment-turn",
          } });
          expect(wakes.filter(wake => wake.status === "deferred_issue_execution")).toEqual([]);
          expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, recipient.id))).toHaveLength(1);
          const activities = await db.select().from(activityLog).where(eq(activityLog.action, "issue.queued_comment_steered"));
          expect(activities).toEqual([expect.objectContaining({ actorType: "agent", actorId })]);
          expect(await db.select().from(issueComments).where(eq(issueComments.issueId, f.issue.id))).toHaveLength(1);
        } else expect(saved.resultJson?.queuedSteeringAcknowledgements).toBeUndefined();
        process.stdout.write(`AUTO_STEER_PG ${JSON.stringify({ scenario, runId: run.id, commentId: comment.id,
          wakeId: wakes[0].id, wakeStatus: wakes[0].status, acknowledged: saved.resultJson?.queuedSteeringAcknowledgements ?? null,
          providerTurns: automaticSteering.sent.length })}\n`);
      } finally {
        automaticSteering.available = false; automaticSteering.closing = false;
        if (flag === undefined) delete process.env.PAPERCLIP_AGENT_CHAT_STEERING;
        else process.env.PAPERCLIP_AGENT_CHAT_STEERING = flag;
      }
    });

  // FIFO admission: real issue locking, receipt adoption and stock release on disposable PostgreSQL.
  async function fifoFixture(bodies: string[]) {
    const f = await waitingConversationFixture();
    await db.update(issues).set({ conversationState: "active", status: "in_progress" }).where(eq(issues.id, f.issue.id));
    f.deps.getSchedulingSuppression.mockResolvedValue({ suppressed: false, reason: null });
    // Provider execution is held; admission, reset preparation and release are real.
    f.deps.isRunAdmissionClosed = () => true;
    const queue = createHeartbeatQueue(db, f.deps);
    // The old run has just ended; there is no running/queued successor and no
    // release worker left to promote the messages that arrived during it.
    const [previous] = await db.insert(heartbeatRuns).values({ companyId: f.company.id, agentId: f.agent.id,
      status: "succeeded", invocationSource: "on_demand", startedAt: new Date(Date.now() - 60_000),
      finishedAt: new Date(Date.now() - 1_000), contextSnapshot: { issueId: f.issue.id } }).returning();
    const startedAt = Date.now() - (bodies.length - 1) * 5_000;
    const comments = await db.insert(issueComments).values(bodies.map((body, index) => ({
      companyId: f.company.id, issueId: f.issue.id, authorType: "user" as const, authorUserId: f.user.id,
      body, createdAt: new Date(startedAt + index * 5_000),
    }))).returning();
    async function defer(index: number) {
      const comment = comments[index]!;
      const [wake] = await db.insert(agentWakeupRequests).values({
        companyId: f.company.id, agentId: f.agent.id, source: "automation", triggerDetail: "system",
        reason: "issue_commented", status: "deferred_issue_execution", requestedAt: comment.createdAt,
        requestedByActorType: "user", requestedByActorId: f.user.id,
        payload: withQueuedCommentIdsInWakePayload({ issueId: f.issue.id,
          executionWait: { reason: "execution_recovery", message: "Old run was ending." },
          _paperclipWakeContext: { issueId: f.issue.id, wakeReason: "issue_commented",
            ...(comment.body === "/new" ? { forceFreshSession: true } : {}) } }, [comment.id]),
      }).returning();
      return wake;
    }
    function enqueue(index: number, receipt?: typeof agentWakeupRequests.$inferSelect) {
      const comment = comments[index]!;
      return queue.enqueueWakeup(f.agent.id, {
        source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: f.user.id,
        payload: { issueId: f.issue.id, commentId: comment.id },
        contextSnapshot: receipt?.payload?._paperclipWakeContext as Record<string, unknown> | undefined,
      }, receipt?.id);
    }
    const release = createWakeQueue(db, {
      resolveResponsibleUserId: async () => f.user.id,
      getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }),
      resolveSessionBeforeForWakeup: async () => (await db.select().from(agentTaskSessions)
        .where(eq(agentTaskSessions.taskKey, f.issue.id)))[0]?.sessionDisplayId ?? null,
      wakeAdmissionHelpers: { filterZombieCoalesceTarget: f.deps.filterZombieCoalesceTarget,
        mergeCoalescedContextSnapshot, shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake },
      recovery: { escalateStrandedAssignedIssue: async () => undefined, escalateStrandedRecoveryIssueInPlace: async () => undefined },
    }).releaseIssueExecution;
    async function complete(run: typeof heartbeatRuns.$inferSelect) {
      await db.update(heartbeatRuns).set({ status: "succeeded", startedAt: new Date(), finishedAt: new Date() })
        .where(eq(heartbeatRuns.id, run.id));
      await release({ companyId: f.company.id, runId: run.id, now: new Date(), suppressImmediateRecovery: true });
    }
    async function runs() {
      return (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, f.agent.id))
        .orderBy(heartbeatRuns.createdAt)).filter(run => run.id !== previous.id);
    }
    return { ...f, queue, comments, defer, enqueue, complete, runs, release };
  }

  it("FIFO admission: deferred /new precedes a question five seconds later and resets before its new-session answer", async () => {
    const f = await fifoFixture(["/new", "What session is this?"]);
    await db.insert(agentTaskSessions).values({ companyId: f.company.id, agentId: f.agent.id,
      adapterType: f.agent.adapterType, taskKey: f.issue.id, sessionDisplayId: "OLD-session" });
    const old = await f.defer(0);
    expect(await f.enqueue(1)).toBeNull();
    let runs = await f.runs();
    expect(runs).toHaveLength(1);
    expect(runs[0].contextSnapshot).toMatchObject({ wakeCommentIds: [f.comments[0].id], forceFreshSession: true });
    const prepared = await prepareConversationTurn(db, runs[0]);
    expect(prepared).toMatchObject({ reset: true, context: { conversationSessionGeneration: 1 } });
    expect(await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, f.issue.id))).toEqual([]);
    await db.insert(agentTaskSessions).values({ companyId: f.company.id, agentId: f.agent.id,
      adapterType: f.agent.adapterType, taskKey: f.issue.id, sessionDisplayId: "NEW-session" });
    await f.complete(runs[0]);
    runs = await f.runs();
    expect(runs).toHaveLength(2);
    expect(runs[1]).toMatchObject({ sessionIdBefore: "NEW-session", contextSnapshot: { wakeCommentIds: [f.comments[1].id] } });
    expect(await prepareConversationTurn(db, runs[1])).toMatchObject({ reset: false, context: { conversationSessionGeneration: 1 } });
    expect(await f.enqueue(0, old)).toBeNull();
    expect(await f.runs()).toHaveLength(2);
  });

  it("FIFO admission: two deferred messages and a new third run in arrival order once each", async () => {
    const f = await fifoFixture(["one", "two", "three"]);
    const first = await f.defer(0), second = await f.defer(1);
    expect(await f.enqueue(2)).toBeNull();
    for (let index = 0; index < 3; index++) {
      const runs = await f.runs();
      expect(runs).toHaveLength(index + 1);
      expect(runs[index].contextSnapshot).toMatchObject({ wakeCommentIds: [f.comments[index].id] });
      await f.complete(runs[index]);
    }
    await f.enqueue(0, first); await f.enqueue(1, second);
    expect((await f.runs()).map(run => run.contextSnapshot?.wakeCommentId)).toEqual(f.comments.map(comment => comment.id));
    const saved = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.company.id));
    expect(saved.filter(wake => wake.status === "deferred_issue_execution")).toEqual([]);
  });

  it("FIFO admission: a resumed non-oldest receipt cannot overtake or self-block the oldest", async () => {
    const f = await fifoFixture(["one", "two"]);
    await f.defer(0); const second = await f.defer(1);
    expect(await f.enqueue(1, second)).toBeNull();
    expect((await f.runs()).map(run => run.contextSnapshot?.wakeCommentId)).toEqual([f.comments[0].id]);
    const [retained] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, second.id));
    expect(retained).toMatchObject({ status: "deferred_issue_execution", runId: null, requestedAt: second.requestedAt });
    await f.complete((await f.runs())[0]);
    expect((await f.runs()).map(run => run.contextSnapshot?.wakeCommentId)).toEqual(f.comments.map(comment => comment.id));
  });

  it("FIFO admission: no older deferred person input keeps direct admission unchanged", async () => {
    const f = await fifoFixture(["direct"]);
    const run = await f.enqueue(0);
    expect(run).toMatchObject({ status: "queued", contextSnapshot: { wakeCommentIds: [f.comments[0].id] } });
    expect(await f.runs()).toHaveLength(1);
  });

  it("FIFO admission: a consumed stale deferred receipt does not hold new input", async () => {
    const f = await fifoFixture(["already read", "direct"]);
    await f.defer(0);
    await db.insert(heartbeatRuns).values({ companyId: f.company.id, agentId: f.agent.id,
      status: "succeeded", startedAt: new Date(), finishedAt: new Date(), invocationSource: "automation",
      contextSnapshot: { issueId: f.issue.id, wakeCommentIds: [f.comments[0].id] } });
    expect(await f.enqueue(1)).toMatchObject({ status: "queued", contextSnapshot: { wakeCommentIds: [f.comments[1].id] } });
    expect(await f.runs()).toHaveLength(2);
  });

  it.each(["company", "issue", "agent"] as const)("FIFO admission: older receipt for another %s does not block direct input", async scope => {
    const f = await fifoFixture(["elsewhere", "direct"]);
    const saved = await f.defer(0);
    if (scope === "agent") {
      const [other] = await db.insert(agents).values({ companyId: f.company.id, name: "Other agent", adapterType: "process" }).returning();
      await db.update(agentWakeupRequests).set({ agentId: other.id }).where(eq(agentWakeupRequests.id, saved.id));
    } else if (scope === "issue") {
      const [other] = await db.insert(issues).values({ companyId: f.company.id, title: "Other issue", assigneeAgentId: f.agent.id }).returning();
      await db.update(agentWakeupRequests).set({ payload: { ...saved.payload, issueId: other.id } }).where(eq(agentWakeupRequests.id, saved.id));
    } else {
      const [other] = await db.insert(companies).values({ name: "Other company", issuePrefix: "OC" }).returning();
      await db.update(agentWakeupRequests).set({ companyId: other.id }).where(eq(agentWakeupRequests.id, saved.id));
    }
    expect(await f.enqueue(1)).toMatchObject({ status: "queued", contextSnapshot: { wakeCommentIds: [f.comments[1].id] } });
    expect(await f.runs()).toHaveLength(1);
  });

  it("FIFO admission: a newer deferred receipt does not block the incoming older receipt", async () => {
    const f = await fifoFixture(["older", "newer"]);
    const first = await f.defer(0); await f.defer(1);
    expect(await f.enqueue(0, first)).toMatchObject({ status: "queued", contextSnapshot: { wakeCommentIds: [f.comments[0].id] } });
    expect(await f.runs()).toHaveLength(1);
  });

  it("FIFO admission: concurrent arrivals promote the oldest only once", async () => {
    const f = await fifoFixture(["oldest", "new one", "new two"]);
    await f.defer(0);
    await Promise.all([f.enqueue(1), f.enqueue(2)]);
    const runs = await f.runs();
    expect(runs).toHaveLength(1);
    expect(runs[0].contextSnapshot).toMatchObject({ wakeCommentIds: [f.comments[0].id] });
    const pending = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.company.id));
    const queued = pending.filter(wake => wake.status === "deferred_issue_execution")
      .flatMap(wake => (wake.payload?._paperclipWakeContext as { wakeCommentIds: string[] }).wakeCommentIds);
    expect(queued.sort()).toEqual([f.comments[1].id, f.comments[2].id].sort());
  });
});
