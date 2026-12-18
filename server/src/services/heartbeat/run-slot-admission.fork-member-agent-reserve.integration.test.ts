import type { Db } from "@paperclipai/db";
import { agents, authUsers, chatEndpoints, companies, companyMemberships, controllerInstances, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  heartbeatRuns, issues, toolApplications, toolConnections, userCompanyPreferences } from "@paperclipai/db";
import { defaultGitHubReviewPolicy } from "@paperclipai/shared";
import { and, eq, sql } from "drizzle-orm";
import { randomUUID } from "node:crypto";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createHeartbeatQueueTestDependencies } from "../../__tests__/helpers/heartbeat-queue.js";
import { retainGitHubReviewReceipt } from "../chat-channels/github/task-preparation.js";
import { currentControllerBootId } from "../controller-process-identity.js";
import { registerRunStartHandover } from "../run-start-handover.js";
import { processRunDispatch } from "./process-run-dispatch.js";
import { createHeartbeatQueue } from "./queue.js";

// A member's own agent (the agent the member picked as primary, shown as theirs in the sidebar) is how that person
// works in the company. Its runs must never wait for capacity other agents use: with the server full of other
// agents' runs (PAPERCLIP_SERVER_MAX_RUNNING_RUNS, and PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS for this process
// under cross-process work), every run of a member's own agent, in a chat or on a task, starts at once; such a run
// is claimed before other agents' queued runs; and it does not count toward the limit the other agents share.
// Other agents' runs still wait. Real PostgreSQL, the real wake path, queue and claim (and this process's dispatch
// under cross-process work); only run execution is a stub, so a claimed run stays running.
const support = await getEmbeddedPostgresTestSupport();
if (!support.supported) console.warn(`Skipping member's own agent capacity database test: ${support.reason}`);

type Arm = "ON" | "OFF";
const ARMS: Arm[] = ["ON", "OFF"];

describe.skipIf(!support.supported)("a full server and the runs of a member's own agent", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: Db;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-fork-member-agent-reserve");
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    registerRunStartHandover(null);
    await database?.cleanup();
  });
  beforeEach(async () => {
    // processRunDispatch caches the process cap by Db. Each scenario must read its own limit.
    db = createDb(database!.connectionString, { maxConnections: 8 });
    await db.execute(sql`truncate table companies restart identity cascade`);
  });
  afterEach(async () => {
    await db?.$client.end();
    registerRunStartHandover(null);
    vi.unstubAllEnvs();
    vi.restoreAllMocks();
  });

  async function server(arm: Arm, options: { fill?: number; limit?: number } = {}) {
    const limit = String(options.limit ?? 2);
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", limit);
    const bootId = currentControllerBootId();
    if (arm === "ON") {
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
      vi.stubEnv("PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS", limit);
      registerRunStartHandover({ admitsDispatch: () => true, subscribe: () => () => {}, subscribeReadiness: () => () => {},
        readReadiness: () => ({ ready: true }), isYielding: () => false, refreshIfStale: () => null,
        isLeavingRunStarts: () => false, isActive: () => false } as never);
      const lease = new Date(Date.now() + 3_600_000);
      await db.insert(controllerInstances).values({ bootId, processSpace: "test", pid: process.pid, leaseExpiresAt: lease,
        dispatchingAt: new Date(), dispatchLeaseExpiresAt: lease })
        .onConflictDoUpdate({ target: controllerInstances.bootId, set: { leaseExpiresAt: lease, dispatchLeaseExpiresAt: lease,
          dispatchingAt: new Date(), stoppedAt: null, fencedAt: null, fencedByEpoch: null } });
    }
    const [company] = await db.insert(companies).values({ name: "Team", issuePrefix: "TM" }).returning();
    const member = async (id: string, status = "active") => {
      await db.insert(authUsers).values({ id, name: id, email: `${id}@paperclip.test`, createdAt: new Date(), updatedAt: new Date() })
        .onConflictDoNothing();
      await db.insert(companyMemberships).values({ companyId: company!.id, principalType: "user", principalId: id, status,
        membershipRole: "operator" });
    };
    await member("member-one");
    await member("member-two");
    await member("member-gone", "suspended");
    await db.update(companies).set({ defaultResponsibleUserId: "member-one" }).where(eq(companies.id, company!.id));
    const agent = async (name: string) => (await db.insert(agents).values({ companyId: company!.id, name, role: "engineer",
      status: "idle", adapterType: "paperclip_runner", adapterConfig: { provider: "codex" } }).returning())[0]!;
    const own = await agent("Member one's agent"), ownTwo = await agent("Member two's agent");
    const gone = await agent("Former member's agent");
    const others = [await agent("Other A"), await agent("Other B"), await agent("Other C")];
    for (const [userId, primary] of [["member-one", own], ["member-two", ownTwo], ["member-gone", gone]] as const) {
      await db.insert(userCompanyPreferences).values({ companyId: company!.id, userId, primaryAgentId: primary.id,
        primaryAgentInitialized: true });
    }
    const [chat] = await db.insert(issues).values({ companyId: company!.id, title: "Chat", status: "in_progress",
      assigneeAgentId: own.id, conversationAgentId: own.id, conversationUserId: "member-one", conversationState: "active" }).returning();
    const task = async (assignee: { id: string }, title = "Task") => (await db.insert(issues).values({ companyId: company!.id, title,
      status: "todo", assigneeAgentId: assignee.id }).returning())[0]!;
    const running = async (agentId: string) => (await db.insert(heartbeatRuns).values({ companyId: company!.id, agentId,
      status: "running", invocationSource: "automation", triggerDetail: "system", startedAt: new Date(), runtimeMode: "legacy",
      controllerBootId: bootId, issueId: (await task({ id: agentId }, "Busy")).id }).returning())[0]!;
    // Other agents fill the server (and this process's own share under cross-process work).
    for (const other of others.slice(0, options.fill ?? 2)) await running(other.id);

    const deps = createHeartbeatQueueTestDependencies(db);
    deps.getAgent.mockImplementation(async (id: string) => (await db.select().from(agents).where(eq(agents.id, id)))[0] ?? null);
    deps.instanceSettings.getExperimental.mockResolvedValue({} as Awaited<ReturnType<typeof deps.instanceSettings.getExperimental>>);
    deps.canStartNewExternalBotWork.mockResolvedValue(true);
    const localDispatch = arm === "ON" ? processRunDispatch(db) : undefined;
    if (arm === "ON") expect(localDispatch).toBeDefined();
    const queue = createHeartbeatQueue(db, { ...deps, localDispatch });
    const settle = async () => {
      while (deps.activeRunExecutionPromises.size > 0) await Promise.allSettled([...deps.activeRunExecutionPromises]);
    };
    const queued = async (agentId: string, values: Partial<typeof heartbeatRuns.$inferInsert>) => (await db.insert(heartbeatRuns)
      .values({ companyId: company!.id, agentId, status: "queued", invocationSource: "automation", triggerDetail: "system",
        ...values }).returning())[0]!;
    const status = async (runId: string) =>
      (await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!.status;
    const runOf = async (agentId: string, issueId: string) => {
      const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, agentId),
        sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`));
      expect(run).toBeDefined();
      return run!;
    };
    const assign = async (agentId: string, issueId: string) => queue.enqueueWakeup(agentId, { source: "automation",
      triggerDetail: "system", reason: "issue_assigned", payload: { issueId }, requestedByActorType: "system", requestedByActorId: null,
      contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_assigned" } });
    return { company: company!, own, ownTwo, gone, others, chat: chat!, task, running, deps, queue, settle, queued, status, runOf, assign };
  }
  type Server = Awaited<ReturnType<typeof server>>;

  const chatContext = (f: Server, extra: Record<string, unknown> = {}) =>
    ({ issueId: f.chat.id, taskId: f.chat.id, conversationSessionGeneration: 0, ...extra });
  // Each kind of run of member one's own agent (and one of member two's), started while the server is full.
  const kinds: Array<[string, (f: Server) => Promise<string>]> = [
    ["a fresh message in the member's chat", async f => (await f.queued(f.own.id, { invocationSource: "on_demand",
      triggerDetail: "manual", contextSnapshot: chatContext(f, { wakeReason: "issue_commented", wakeCommentId: randomUUID() }) })).id],
    ["a card answer in the member's chat", async f => (await f.queued(f.own.id, { invocationSource: "on_demand",
      triggerDetail: "manual", contextSnapshot: chatContext(f, { wakeReason: "interaction_pending", interactionId: randomUUID(),
        interactionStatus: "answered" }) })).id],
    ["the chat_task_completed report in the member's chat", async f => {
      const deliveryId = randomUUID();
      await f.queue.enqueueWakeup(f.own.id, { source: "automation", triggerDetail: "system", reason: "chat_task_completed",
        idempotencyKey: `chat-completion:${deliveryId}:1`, allowRunCoalescing: false, requestedByActorType: "system",
        requestedByActorId: "chat_completion_delivery", payload: { issueId: f.chat.id, chatCompletionDeliveryIds: [deliveryId] },
        contextSnapshot: chatContext(f, { wakeReason: "chat_task_completed", chatCompletionDeliveryIds: [deliveryId] }) });
      return (await f.runOf(f.own.id, f.chat.id)).id;
    }],
    ["a retry in the member's chat", async f => {
      const [failed] = await db.insert(heartbeatRuns).values({ companyId: f.company.id, agentId: f.own.id, status: "failed",
        invocationSource: "automation", triggerDetail: "system", startedAt: new Date(), finishedAt: new Date(),
        contextSnapshot: chatContext(f, { wakeReason: "issue_commented" }) }).returning();
      return (await f.queued(f.own.id, { retryOfRunId: failed!.id, contextSnapshot: chatContext(f, { wakeReason: "issue_commented" }) })).id;
    }],
    ["a continuation of the member's agent's task", async f => {
      const task = await f.task(f.own);
      return (await f.queued(f.own.id, { continuationAttempt: 1,
        contextSnapshot: { issueId: task.id, taskId: task.id, wakeReason: "issue_assigned" } })).id;
    }],
    ["a task run of the member's agent", async f => {
      const task = await f.task(f.own);
      await f.assign(f.own.id, task.id);
      return (await f.runOf(f.own.id, task.id)).id;
    }],
    ["a task run of another member's own agent", async f => {
      const task = await f.task(f.ownTwo);
      await f.assign(f.ownTwo.id, task.id);
      return (await f.runOf(f.ownTwo.id, task.id)).id;
    }],
  ];

  for (const arm of ARMS) {
    describe(`cross-process work ${arm}`, () => {
      it.each(kinds)("starts %s at once", async (_name, make) => {
        const f = await server(arm);
        const runId = await make(f);
        await f.queue.resumeQueuedRunsAfterDrain();
        await f.settle();
        expect(await f.status(runId)).toBe("running");
        expect(f.deps.executeRun.mock.calls.map(([id]) => id)).toContain(runId);
      }, 120_000);

      // A run whose agent's configuration changed before launch is parked and re-queued as the same run, keeping its
      // task (configuration-supersession.ts): a member's own agent's such run still passes each limit.
      const superseded = async (f: Server, state = "ready") => {
        const task = await f.task(f.own);
        const run = await f.queued(f.own.id, { contextSnapshot: { issueId: task.id, taskId: task.id, wakeReason: "issue_assigned" },
          resultJson: { configurationSupersession: { attempt: 1, state, reservationId: null, originalProfile: null,
            recordedAt: new Date().toISOString() } } });
        await db.update(issues).set({ executionRunId: run.id, status: "in_progress" }).where(eq(issues.id, task.id));
        return run;
      };
      it("starts the member's agent's run re-queued after a configuration change, with the server full", async () => {
        const f = await server(arm);
        const run = await superseded(f);
        // A receipt whose cleanup has not finished is not a run ready to start again: it stays held.
        const pending = await superseded(f, "cleanup_pending");
        await f.queue.resumeQueuedRunsAfterDrain();
        await f.settle();
        expect(await f.status(run.id)).toBe("running");
        expect(await f.status(pending.id)).toBe("queued");
      }, 120_000);
      // This process's own limit exists only under cross-process work.
      (arm === "ON" ? it : it.skip)("starts the member's agent's run re-queued after a configuration change, with only this process full", async () => {
        const f = await server(arm);
        vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "10");
        const run = await superseded(f);
        await f.queue.resumeQueuedRunsAfterDrain();
        await f.settle();
        expect(await f.status(run.id)).toBe("running");
      }, 120_000);

      it("still holds other agents' runs (no member picked them as their own), and the agent of a member who left, while the server is full", async () => {
        const f = await server(arm);
        const otherTask = await f.task(f.others[2]!);
        await f.assign(f.others[2]!.id, otherTask.id);
        const goneTask = await f.task(f.gone);
        await f.assign(f.gone.id, goneTask.id);
        // Another agent's run that names the member's chat is not the member's agent's run.
        const foreign = await f.queued(f.others[2]!.id, { contextSnapshot: chatContext(f, { wakeReason: "issue_commented" }) });
        await f.queue.resumeQueuedRunsAfterDrain();
        await f.settle();
        expect((await f.runOf(f.others[2]!.id, otherTask.id)).status).toBe("queued");
        expect((await f.runOf(f.gone.id, goneTask.id)).status).toBe("queued");
        expect(await f.status(foreign.id)).toBe("queued");
        expect(f.deps.executeRun).not.toHaveBeenCalled();
      }, 120_000);

      it("does not reserve an agent no member picked as their own, even one an active member works with", async () => {
        const f = await server(arm);
        await db.insert(authUsers).values({ id: "member-three", name: "member-three", email: "member-three@paperclip.test",
          createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
        await db.insert(companyMemberships).values({ companyId: f.company.id, principalType: "user", principalId: "member-three",
          status: "active", membershipRole: "operator" });
        const [unpicked] = await db.insert(agents).values({ companyId: f.company.id, name: "Member three's assistant",
          role: "engineer", status: "idle", adapterType: "paperclip_runner", adapterConfig: { provider: "codex" },
          createdByUserId: "member-three" }).returning();
        const task = await f.task(unpicked!);
        await f.assign(unpicked!.id, task.id);
        await f.queue.resumeQueuedRunsAfterDrain();
        await f.settle();
        expect((await f.runOf(unpicked!.id, task.id)).status).toBe("queued");
        expect(f.deps.executeRun).not.toHaveBeenCalled();
      }, 120_000);

      it("keeps the member's agent's own concurrency setting as its bound", async () => {
        const f = await server(arm);
        await db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } }).where(eq(agents.id, f.own.id));
        await f.running(f.own.id);
        const task = await f.task(f.own);
        await f.assign(f.own.id, task.id);
        await f.queue.resumeQueuedRunsAfterDrain();
        await f.settle();
        expect((await f.runOf(f.own.id, task.id)).status).toBe("queued");
        expect(f.deps.executeRun).not.toHaveBeenCalled();
      }, 120_000);

      // This process's own limit exists only under cross-process work.
      (arm === "ON" ? it : it.skip)("with only this process full, still starts a person's chat run queued behind another run of its agent", async () => {
        const f = await server(arm);
        vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "10");
        const agent = f.others[2]!;
        const task = await f.task(agent);
        // A person's retry of an ordinary task sorts first among the agent's queued runs.
        const earlier = await f.queued(agent.id, { createdAt: new Date(Date.now() - 60_000),
          contextSnapshot: { issueId: task.id, taskId: task.id, wakeReason: "task_retry" } });
        const [chat] = await db.insert(issues).values({ companyId: f.company.id, title: "Chat with another agent",
          status: "in_progress", assigneeAgentId: agent.id, conversationAgentId: agent.id, conversationUserId: "member-two",
          conversationState: "active" }).returning();
        const deliveryId = randomUUID();
        const chatRun = await f.queued(agent.id, { contextSnapshot: { issueId: chat!.id, taskId: chat!.id,
          wakeReason: "chat_task_completed", chatCompletionDeliveryIds: [deliveryId], conversationSessionGeneration: 0 } });
        await f.queue.resumeQueuedRunsAfterDrain();
        await f.settle();
        expect(await f.status(chatRun.id)).toBe("running");
        expect(await f.status(earlier.id)).toBe("queued");
      }, 120_000);

      it("does not count the member's agent's running runs toward the limit the other agents share", async () => {
        // One slot of two is used by another agent; the member's agent runs two runs of its own.
        const f = await server(arm, { fill: 1 });
        await f.running(f.own.id);
        await f.running(f.ownTwo.id);
        const otherTask = await f.task(f.others[2]!);
        await f.assign(f.others[2]!.id, otherTask.id);
        await f.settle();
        const started = await f.runOf(f.others[2]!.id, otherTask.id);
        expect(started.status).toBe("running");
        // That was the last slot for other agents: the next one waits.
        const nextTask = await f.task(f.others[1]!);
        await f.assign(f.others[1]!.id, nextTask.id);
        await f.settle();
        expect((await f.runOf(f.others[1]!.id, nextTask.id)).status).toBe("queued");
      }, 120_000);

      it("claims the member's agent's queued run before other agents' earlier queued runs", async () => {
        const f = await server(arm, { fill: 0 });
        const otherTask = await f.task(f.others[0]!);
        const earlier = await f.queued(f.others[0]!.id, { createdAt: new Date(Date.now() - 60_000),
          contextSnapshot: { issueId: otherTask.id, taskId: otherTask.id, wakeReason: "issue_assigned" } });
        const ownTask = await f.task(f.own);
        const own = await f.queued(f.own.id, { contextSnapshot: { issueId: ownTask.id, taskId: ownTask.id, wakeReason: "issue_assigned" } });
        await f.queue.resumeQueuedRunsAfterDrain();
        await f.settle();
        expect(f.deps.executeRun.mock.calls.map(([id]) => id)).toEqual([own.id, earlier.id]);
      }, 120_000);

      async function reviewEndpoint(f: Server, reviewer: { id: string }) {
        const companyId = f.company.id;
        const [app] = await db.insert(toolApplications).values({ companyId, name: "GitHub", type: "chat" }).returning();
        const [connection] = await db.insert(toolConnections).values({ companyId, applicationId: app!.id, name: "GitHub",
          uid: randomUUID(), transport: "chat_sdk", connectionPurpose: "channel", enabled: true, status: "active" }).returning();
        const [endpoint] = await db.insert(chatEndpoints).values({ companyId, connectionId: connection!.id, provider: "github",
          publicId: randomUUID(), assignedAgentId: reviewer.id }).returning();
        return endpoint!;
      }

      async function reviewTask(f: Server, endpoint: typeof chatEndpoints.$inferSelect, pullNumber: number) {
        const task = await f.task({ id: endpoint.assignedAgentId! });
        await db.transaction(tx => retainGitHubReviewReceipt(tx, endpoint, task.id, randomUUID(), { revision: 1, policy: defaultGitHubReviewPolicy(),
          context: { event: "synchronize", deliveryId: randomUUID(), repositoryId: "42", repository: "example/project",
            pullNumber, title: "Update", body: "", headSha: "1".repeat(40), baseSha: "0".repeat(40), baseBranch: "main",
            author: { id: "1", login: "author", isBot: false }, sender: { id: "1", login: "author" }, draft: false, labels: [] } }));
        return task;
      }

      it.each([false, true])("keeps the fourth start for a ready aged Retry ahead of a fourth review (split drain: %s)", async split => {
        const f = await server(arm, { fill: 0, limit: 4 });
        const reviewer = f.others[0]!;
        await db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 4 } } }).where(eq(agents.id, reviewer.id));
        const busy = split ? await f.running(f.others[1]!.id) : null;
        const task = await f.task(reviewer);
        const retry = await f.queued(reviewer.id, { issueId: task.id, createdAt: new Date(Date.now() - 61 * 60_000),
          contextSnapshot: { issueId: task.id, taskId: task.id, wakeReason: "task_retry" } });
        const endpoint = await reviewEndpoint(f, reviewer);
        for (let pull = 1; pull <= 4; pull++) {
          const review = await reviewTask(f, endpoint, pull);
          await f.queued(reviewer.id, { issueId: review.id,
            contextSnapshot: { issueId: review.id, taskId: review.id, wakeReason: "issue_assigned" } });
        }
        const starts = () => f.deps.executeRun.mock.calls.map(([id]) => id === retry.id ? "retry" : "review");
        if (busy) {
          await f.queue.resumeQueuedRunsAfterDrain();
          await f.settle();
          expect(starts()).toEqual(["review", "review", "review"]);
          await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy.id));
        }
        await f.queue.resumeQueuedRunsAfterDrain();
        await f.settle();
        expect(starts()).toEqual(["review", "review", "review", "retry"]);
        expect(await f.status(retry.id)).toBe("running");
      }, 120_000);

      it("gives the next free server slot to the GitHub review after reserved work, not older ordinary runs", async () => {
        const f = await server(arm, { fill: 1 });
        const [a, b, reviewer] = [f.others[0]!, f.others[1]!, f.others[2]!];
        const busy = await f.running(b.id);
        const ordinary: Array<typeof heartbeatRuns.$inferSelect> = [];
        for (const [index, agent] of [a, b, reviewer].entries()) {
          const task = await f.task(agent);
          ordinary.push(await f.queued(agent.id, { issueId: task.id, createdAt: new Date(Date.now() - (3 - index) * 60_000),
            contextSnapshot: { issueId: task.id, taskId: task.id, wakeReason: agent === reviewer ? "task_retry" : "issue_assigned" } }));
        }

        // A new head has a receipt before a run is bound. The recovery wake need not have the original chat comment.
        const task = await reviewTask(f, await reviewEndpoint(f, reviewer), 7);
        await f.queue.enqueueWakeup(reviewer.id, { source: "automation", triggerDetail: "system", reason: "issue_assigned",
          payload: { issueId: task.id }, requestedByActorType: "system", requestedByActorId: null,
          contextSnapshot: { issueId: task.id, taskId: task.id, wakeReason: "issue_assigned", forceFreshSession: true } });
        const review = await f.runOf(reviewer.id, task.id);
        await f.queue.resumeQueuedRunsAfterDrain();
        await f.settle();
        expect(await f.status(review.id)).toBe("queued");
        expect(f.deps.executeRun).not.toHaveBeenCalled();

        const ownTask = await f.task(f.own);
        const reserved = await f.queued(f.own.id, { contextSnapshot: { issueId: ownTask.id, wakeReason: "issue_assigned" } });
        const finish = (id: string) => db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() })
          .where(eq(heartbeatRuns.id, id));
        await finish(busy.id);
        await f.queue.resumeQueuedRunsAfterDrain();
        await f.settle();
        const starts = () => f.deps.executeRun.mock.calls.map(([id]) => id === reserved.id ? "reserved" :
          id === review.id ? "review" : `ordinary ${ordinary.findIndex(run => run.id === id)}`);
        expect(starts()).toEqual(["reserved", "review"]);
        expect(await f.status(review.id)).toBe("running");
        for (const run of ordinary) expect(await f.status(run.id)).toBe("queued");

        await finish(review.id);
        await f.queue.resumeQueuedRunsAfterDrain();
        await f.settle();
        expect(starts()).toEqual(["reserved", "review", "ordinary 0"]);
      }, 120_000);

      // Reserved first means reserved RUNS first, not every run of an agent that has one. Agent A has a person's chat
      // (reserved) and an ordinary task; member two's own agent has a task (reserved); another agent's ordinary task has
      // waited longer than A's. With two slots free, the reserved runs start, then the oldest ordinary run.
      it("starts only the reserved runs first, then ordinary runs oldest first, with two slots free", async () => {
        const f = await server(arm, { fill: 0 });
        const [a, other] = [f.others[0]!, f.others[1]!];
        await db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 5 } } }).where(eq(agents.id, a.id));
        const [chat] = await db.insert(issues).values({ companyId: f.company.id, title: "Chat with agent A",
          status: "in_progress", assigneeAgentId: a.id, conversationAgentId: a.id, conversationUserId: "member-two",
          conversationState: "active" }).returning();
        const ago = (seconds: number) => new Date(Date.now() - seconds * 1000);
        const taskRun = async (agent: { id: string }, seconds: number) => {
          const task = await f.task(agent);
          return f.queued(agent.id, { createdAt: ago(seconds),
            contextSnapshot: { issueId: task.id, taskId: task.id, wakeReason: "issue_assigned" } });
        };
        // A's chat has waited longest: its age must not pull A's ordinary task ahead of older ordinary work.
        const aChat = await f.queued(a.id, { createdAt: ago(90), invocationSource: "on_demand", triggerDetail: "manual",
          contextSnapshot: { issueId: chat!.id, taskId: chat!.id, conversationSessionGeneration: 0,
            wakeReason: "issue_commented", wakeCommentId: randomUUID() } });
        const olderOrdinary = await taskRun(other, 60);
        const aOrdinary = await taskRun(a, 30);
        const memberTwo = await taskRun(f.ownTwo, 0);
        await f.queue.resumeQueuedRunsAfterDrain();
        await f.settle();
        expect({ aChat: await f.status(aChat.id), memberTwo: await f.status(memberTwo.id),
          olderOrdinary: await f.status(olderOrdinary.id), aOrdinary: await f.status(aOrdinary.id) })
          .toEqual({ aChat: "running", memberTwo: "running", olderOrdinary: "running", aOrdinary: "queued" });
        expect(f.deps.executeRun.mock.calls.map(([id]) => id)).toEqual([aChat.id, memberTwo.id, olderOrdinary.id]);
      }, 120_000);
    });
  }
});
