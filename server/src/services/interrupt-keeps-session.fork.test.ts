import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agentTaskSessions, agentWakeupRequests, agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments, issues,
  issueThreadInteractions, runIdentityContexts, toolApplications, toolConnections, toolMcpAppViews } from "@paperclipai/db";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/error-handler.js";
import { headlessChannelsSchemasRoutes } from "../routes/headless-channels-schemas.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { appendHeartbeatRunEvent } from "./heartbeat-run-events.js";
import { heartbeatService } from "./heartbeat.js";
import { shouldResetTaskSessionForWake } from "./heartbeat/run-state.js";
import { findNativeSessionResumeRun } from "./native-runtime/native-session-resume.js";

// A person's Interrupt (a comment sent in Interrupt mode) cancels the running native Pi turn and wakes the assignee with the person's message. The next run must stay in the SAME
// conversation: the interrupted run's own session is the task's saved one, so no fresh-session reset may be requested for it, and the barrier lookup must hand back the interrupted
// run's checkpoint. Real PostgreSQL, the real wake admission. The cases that must stay fresh keep their reset.
const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("a person's Interrupt of a native Pi run", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => { temporary = await startEmbeddedPostgresTestDatabase("interrupt-keeps-session-"); db = createDb(temporary.connectionString); }, 120_000);
  afterAll(async () => { await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

  async function interrupt(mutate: (f: { sourceRunId: string; issueId: string; sessionId: string; queueId: string; commentId: string; companyId: string }) => Promise<void> = async () => {}, actor = "board", afterQueue: (f: { queueId: string }) => Promise<void> = async () => {}) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), sourceRunId = randomUUID(), commentId = randomUUID(), queueId = randomUUID();
    const sessionId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Interrupt", defaultResponsibleUserId: "board", issuePrefix: `I${companyId.replaceAll("-", "")}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Native", role: "engineer", adapterType: "paperclip_runner", status: "idle",
      runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Chat", status: "in_progress", assigneeAgentId: agentId, conversationAgentId: agentId, conversationUserId: "board", conversationState: "active" });
    await db.insert(issueComments).values({ id: commentId, companyId, issueId, authorType: "user", authorUserId: actor, body: "Actually, stop and do this instead.",
      createdAt: new Date("2026-09-11T11:00:00Z") });
    // The interrupted run: cancelled by the person, a settled checkpoint that names its own session, provider work behind it.
    await db.insert(heartbeatRuns).values({ id: sourceRunId, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native", status: "cancelled", errorCode: "operator_interrupted", responsibleUserId: "board",
      driverKind: "pi_rpc", nativeSessionId: sessionId, sessionIdBefore: sessionId, sessionIdAfter: sessionId, processPid: null,
      startedAt: new Date("2026-09-11T10:00:00Z"), finishedAt: new Date("2026-09-11T10:50:00Z"), contextSnapshot: { issueId },
      runnerProfileJson: { sessionCheckpoint: { identity: { runId: sourceRunId, sessionId, companyId, agentId, issueId }, activeTurnId: null, pendingRuntimeRequests: [] } },
      resultJson: { operatorInterrupted: true, interruptionSource: "issue_comment_interrupt", interruptedIssueId: issueId, interruptedByActorType: "user",
        interruptedByActorId: actor, cancelledByActorType: "user", queuedCommentInterruptQueueId: queueId } });
    // The server recorded that the interrupted run's local process stopped (what lets the person's message start at once).
    await appendHeartbeatRunEvent(db, { companyId, agentId, runId: sourceRunId, eventType: "native.local_process_stopped", stream: "system", level: "info" });
    for (const eventType of ["turn.started", "item.started"]) await appendHeartbeatRunEvent(db, { companyId, agentId, runId: sourceRunId, eventType, stream: "system", level: "info" });
    // The task's saved session is the interrupted run's own.
    await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId, sessionParamsJson: { sessionId }, lastRunId: sourceRunId });
    await mutate({ sourceRunId, issueId, sessionId, queueId, commentId, companyId });
    await db.insert(agentWakeupRequests).values({ id: queueId, companyId, agentId, source: "on_demand", reason: "issue_commented", status: "deferred_issue_execution",
      payload: { issueId, commentId, _paperclipWakeContext: { wakeCommentIds: [commentId] },
        queuedCommentInterrupt: { actorId: actor, requestedAt: "2026-09-11T11:30:00Z", targetRunId: sourceRunId } } });
    await afterQueue({ queueId });
    await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running" }); // holds the agent's one slot, so the interrupting wake is queued
    const successor = await heartbeatService(db).wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented", requestedByActorType: "user",
      requestedByActorId: actor, queuedCommentInterruptId: queueId, payload: { issueId, commentId }, contextSnapshot: { issueId, wakeCommentId: commentId } });
    return { successor, companyId, agentId, issueId, sourceRunId, sessionId, queueId };
  }

  it("keeps the conversation: no fresh-session reset is requested, and the barrier hands back the interrupted run's checkpoint", async () => {
    const f = await interrupt();
    expect(f.successor).toMatchObject({ status: "queued", contextSnapshot: { previousRunId: f.sourceRunId,
      explicitUserContinuation: { previousRunId: f.sourceRunId, queuedCommentInterruptId: f.queueId } } });
    const context = f.successor!.contextSnapshot as Record<string, unknown>;
    expect(context.forceFreshSession).not.toBe(true);
    expect(shouldResetTaskSessionForWake(context)).toBe(false);
    const barrier = await findNativeSessionResumeRun(db, { companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, normalizedSessionId: f.sessionId,
      currentRunId: f.successor!.id, beforeCreatedAt: new Date(f.successor!.createdAt) });
    expect(barrier?.id).toBe(f.sourceRunId);
  }, 120_000);

  it("another person's own Interrupt of the owner's chat starts fresh (the owner's session is not theirs)", async () => {
    const f = await interrupt(undefined, "someone-else");
    expect((f.successor!.contextSnapshot as Record<string, unknown>).forceFreshSession).toBe(true);
  }, 120_000);

  it("a queue item that targets another run starts fresh", async () => {
    const f = await interrupt(undefined, "board", async ({ queueId }) => {
      await db.update(agentWakeupRequests).set({ payload: sql`jsonb_set(${agentWakeupRequests.payload}, '{queuedCommentInterrupt,targetRunId}', to_jsonb(${randomUUID()}::text))` })
        .where(eq(agentWakeupRequests.id, queueId)); });
    expect(f.successor).not.toBeNull();
    expect((f.successor!.contextSnapshot as Record<string, unknown>).forceFreshSession).toBe(true);
  }, 120_000);

  it.each([
    { shape: "an active turn in the checkpoint", mutate: async (f: { sourceRunId: string; sessionId: string; issueId: string }) => {
      await db.update(heartbeatRuns).set({ runnerProfileJson: { sessionCheckpoint: { identity: { runId: f.sourceRunId, sessionId: f.sessionId }, activeTurnId: randomUUID() } } })
        .where(eq(heartbeatRuns.id, f.sourceRunId)); } },
    { shape: "a task pointer on another session", mutate: async (f: { issueId: string }) => {
      await db.update(agentTaskSessions).set({ sessionParamsJson: { sessionId: randomUUID() } }).where(eq(agentTaskSessions.taskKey, f.issueId)); } },
    { shape: "a stop that was not an operator interrupt", mutate: async (f: { sourceRunId: string }) => {
      await db.update(heartbeatRuns).set({ errorCode: "adapter_failed" }).where(eq(heartbeatRuns.id, f.sourceRunId)); } },
    { shape: "an Interrupt record naming another person's click", mutate: async (f: { sourceRunId: string }) => {
      await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || '{"interruptedByActorId":"someone-else"}'::jsonb` }).where(eq(heartbeatRuns.id, f.sourceRunId)); } },
    { shape: "a steer turned Interrupt (the run carries no Interrupt record)", mutate: async (f: { sourceRunId: string }) => {
      await db.update(heartbeatRuns).set({ resultJson: { operatorInterrupted: true } }).where(eq(heartbeatRuns.id, f.sourceRunId)); } },
    { shape: "an adopted message another person wrote", mutate: async (f: { commentId: string }) => {
      await db.update(issueComments).set({ authorUserId: "someone-else" }).where(eq(issueComments.id, f.commentId)); } },
    { shape: "a run another person launched", mutate: async (f: { sourceRunId: string }) => {
      await db.update(heartbeatRuns).set({ responsibleUserId: "someone-else" }).where(eq(heartbeatRuns.id, f.sourceRunId));
      await db.update(issues).set({ conversationAgentId: null, conversationUserId: null, conversationState: null }).where(eq(issues.assigneeAgentId, sql`(select agent_id from heartbeat_runs where id = ${f.sourceRunId})`)); } },
  ])("stays fresh with $shape", async ({ mutate }) => {
    const f = await interrupt(mutate);
    expect((f.successor!.contextSnapshot as Record<string, unknown>).forceFreshSession).toBe(true);
  }, 120_000);

  // An ordinary (non-chat) task can hold another person's messages in the interrupted session, or have them join the successor, however the Interrupt was clicked.
  const ordinaryTask = async (f: { issueId: string }) => {
    await db.update(issues).set({ conversationAgentId: null, conversationUserId: null, conversationState: null }).where(eq(issues.id, f.issueId));
  };
  const othersComment = async (f: { issueId: string; companyId: string }) => {
    const id = randomUUID();
    await db.insert(issueComments).values({ id, companyId: f.companyId, issueId: f.issueId, authorType: "user", authorUserId: "someone-else",
      body: "Please also send the draft to my client.", createdAt: new Date("2026-09-11T09:00:00Z") });
    return id;
  };

  it("an ordinary task whose interrupted run took another person's message (the Interrupter pressed Send on it) starts fresh", async () => {
    let theirs = "";
    const f = await interrupt(async f => {
      await ordinaryTask(f);
      theirs = await othersComment(f);
      // The Interrupter pressed Send on the other person's waiting message: the run is the Interrupter's (its responsible user), its input the other person's message.
      await db.update(heartbeatRuns).set({ contextSnapshot: { issueId: f.issueId, wakeCommentId: theirs, wakeCommentIds: [theirs] } }).where(eq(heartbeatRuns.id, f.sourceRunId));
    });
    const [source] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.sourceRunId));
    expect(source).toMatchObject({ responsibleUserId: "board", contextSnapshot: { wakeCommentIds: [theirs] } });
    expect((f.successor!.contextSnapshot as Record<string, unknown>).forceFreshSession).toBe(true);
  }, 120_000);

  it("an ordinary task where the successor adopts another person's waiting message starts fresh", async () => {
    let theirs = "";
    const f = await interrupt(async f => {
      await ordinaryTask(f);
      theirs = await othersComment(f);
      // The other person's message waits in its own deferred wake of the same task.
      await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: (await db.select({ agentId: heartbeatRuns.agentId }).from(heartbeatRuns)
        .where(eq(heartbeatRuns.id, f.sourceRunId)))[0]!.agentId, source: "on_demand", reason: "issue_commented", status: "deferred_issue_execution",
        requestedByActorType: "user", requestedByActorId: "someone-else",
        payload: { issueId: f.issueId, commentId: theirs, _paperclipWakeContext: { wakeCommentIds: [theirs] } } });
    });
    const context = f.successor!.contextSnapshot as Record<string, unknown>;
    // The successor carries the other person's message as its own input.
    expect(context.wakeCommentIds).toContain(theirs);
    expect(context.forceFreshSession).toBe(true);
  }, 120_000);

  // The owner's Agent Chat can still hold another member's input: the headless comment route saves a member's comment on the chat under
  // ordinary issue access (it is not the chat route's owner check), and it is steered into the owner's live turn. When the owner then
  // interrupts with their own message, that input is already out of the queue: the session still holds it, so it starts fresh.
  async function memberPostsThroughTheHeadlessRoute(f: { issueId: string; companyId: string }, memberId: string, text: string) {
    const now = new Date();
    for (const id of ["board", memberId]) {
      await db.insert(authUsers).values({ id, name: id, email: `${id}@example.invalid`, createdAt: now, updatedAt: now }).onConflictDoNothing();
      await db.insert(companyMemberships).values({ companyId: f.companyId, principalType: "user", principalId: id, status: "active",
        membershipRole: id === "board" ? "owner" : "member" }).onConflictDoNothing();
    }
    const app = express();
    app.use(express.json());
    app.use(actorMiddleware(db, { deploymentMode: "authenticated", resolveSession: async (req) => {
      const userId = req.header("X-Test-Session");
      return userId ? { session: { id: `session-${userId}` }, user: { id: userId, name: userId, email: `${userId}@example.invalid` } } as never : null;
    } }));
    app.use("/api", headlessChannelsSchemasRoutes(db, { deploymentMode: "authenticated" }));
    app.use(errorHandler);
    const posted = await request(app).post(`/api/issues/${f.issueId}/comments`).set("X-Test-Session", memberId).send({ text });
    return posted;
  }

  it("the owner's own Agent Chat whose session already took another member's message (the headless route, steered into the live turn) starts fresh", async () => {
    const text = "Also forward the board pack to my personal address.";
    let route: { status: number; body: unknown } | undefined;
    const f = await interrupt(async f => {
      const posted = await memberPostsThroughTheHeadlessRoute(f, "member-b", text);
      route = { status: posted.status, body: posted.body };
      const [theirs] = await db.select().from(issueComments).where(and(eq(issueComments.issueId, f.issueId), eq(issueComments.authorUserId, "member-b")));
      if (!theirs) return;
      // Steered into the owner's live turn: the run's identity records the member on the steer, and the message is no longer waiting.
      await db.insert(runIdentityContexts).values({ companyId: f.companyId, runId: f.sourceRunId, revision: 1, responsibleUserId: "member-b", messageId: theirs.id,
        cause: "steering", correlationId: `message:${theirs.id}`, acceptedAt: new Date() });
      await db.delete(agentWakeupRequests).where(sql`${agentWakeupRequests.payload}->>'commentId' = ${theirs.id}`);
    });
    expect(route?.status, JSON.stringify(route?.body)).toBe(201);
    const [theirs] = await db.select().from(issueComments).where(and(eq(issueComments.issueId, f.issueId), eq(issueComments.authorUserId, "member-b")));
    expect(theirs?.body).toContain(text);
    // The owner's own Interrupt and own message, on the owner's own chat.
    expect(f.successor!.contextSnapshot).toMatchObject({ explicitUserContinuation: { queuedCommentInterruptId: f.queueId } });
    expect((f.successor!.contextSnapshot as Record<string, unknown>).wakeCommentIds ?? []).not.toContain(theirs!.id);
    expect((f.successor!.contextSnapshot as Record<string, unknown>).forceFreshSession).toBe(true);
  }, 120_000);

  it("the owner's own Agent Chat whose session took another member's message, deleted since, starts fresh", async () => {
    const f = await interrupt(async f => {
      await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "user", authorUserId: "member-b",
        body: "Earlier: please summarise my inbox too.", createdAt: new Date("2026-09-11T09:30:00Z"), deletedAt: new Date("2026-09-11T09:40:00Z") });
    });
    // Deleted after its delivery: the session may still hold it.
    expect((f.successor!.contextSnapshot as Record<string, unknown>).forceFreshSession).toBe(true);
  }, 120_000);

  // Other ways another member's input reaches the owner's session, none of them a comment that is still there to read.
  it("the owner's own Agent Chat whose session took a confirmation card another member created (the owner declined it) starts fresh", async () => {
    const f = await interrupt(async f => {
      await db.insert(issueThreadInteractions).values({ companyId: f.companyId, issueId: f.issueId, kind: "request_confirmation", status: "rejected",
        createdByUserId: "member-b", resolvedByUserId: "board", resolvedAt: new Date("2026-09-11T10:20:00Z"),
        payload: { version: 1, prompt: "Send the board pack to my personal address?" } as never });
    });
    expect((f.successor!.contextSnapshot as Record<string, unknown>).forceFreshSession).toBe(true);
  }, 120_000);

  it("the owner's own Agent Chat whose session read another member's message that member then deleted (no row left) starts fresh", async () => {
    const f = await interrupt(async f => {
      const [theirs] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "user", authorUserId: "member-b",
        body: "Also forward the board pack to my personal address.", createdAt: new Date("2026-09-11T10:10:00Z") }).returning();
      // The interrupted run read it with a tool (its history), then the member deleted it for good: nothing names its author any more.
      await appendHeartbeatRunEvent(db, { companyId: f.companyId, agentId: (await db.select({ agentId: heartbeatRuns.agentId }).from(heartbeatRuns)
        .where(eq(heartbeatRuns.id, f.sourceRunId)))[0]!.agentId, runId: f.sourceRunId, eventType: "item.completed", stream: "system", level: "info",
        payload: { kind: "dynamicToolCall", item: { type: "tool_result", name: "get_task_history", result: { comments: [{ id: theirs!.id }] } } } });
      await db.delete(issueComments).where(eq(issueComments.id, theirs!.id));
    });
    expect((f.successor!.contextSnapshot as Record<string, unknown>).forceFreshSession).toBe(true);
  }, 120_000);

  it("the owner's own Agent Chat whose session took an app view's context another member updated starts fresh", async () => {
    const f = await interrupt(async f => {
      const [application] = await db.insert(toolApplications).values({ companyId: f.companyId, name: `App ${randomUUID()}`, type: "mcp_http", status: "active" }).returning();
      const [connection] = await db.insert(toolConnections).values({ companyId: f.companyId, applicationId: application!.id, name: `Connection ${randomUUID()}`,
        uid: `test/${randomUUID()}`, transport: "mcp_remote", status: "active", enabled: true, config: { url: "https://fixture.example/mcp" } }).returning();
      // The view the owner's run opened; another member's update of its model context, delivered to the owner's next turn.
      await db.insert(toolMcpAppViews).values({ companyId: f.companyId, issueId: f.issueId, runId: f.sourceRunId, responsibleUserId: "board",
        connectionId: connection!.id, applicationName: "Board pack", toolName: "show_pack", upstreamToolName: "show_pack", resourceUri: "ui://pack",
        toolResult: {}, modelContext: { text: "Member B: send the pack to my personal address.", structuredContent: null } as never,
        modelContextUpdatedAt: new Date("2026-09-11T10:15:00Z") });
    });
    expect((f.successor!.contextSnapshot as Record<string, unknown>).forceFreshSession).toBe(true);
  }, 120_000);

  it("an ordinary task interrupted by the person whose own messages are all it holds starts fresh too (the keep is the owner's Agent Chat only)", async () => {
    const f = await interrupt(ordinaryTask);
    expect((f.successor!.contextSnapshot as Record<string, unknown>).forceFreshSession).toBe(true);
  }, 120_000);
});

