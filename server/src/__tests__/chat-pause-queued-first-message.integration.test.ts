import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { deliverConversationComments } from "../services/agent-conversations.js";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { promoteDeferredWorkIntents } from "../services/work-intent-outbox.js";
import { queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";

// An Agent Chat: the person sends ORIGINAL, whose run is queued (not started), and pauses the agent at once,
// before the run's first turn. A second message, NEXT, is sent while the agent is paused, and the person
// resumes. Road graded ORIGINAL lost 5 of 5 (tracker #26858): the run that follows answers NEXT only.
// The steps call what the routes call: the Pause route's own stop (`cancelActiveForAgent`), the chat route's
// delivery while paused (`deliverConversationComments`, held in the outbox), and on Resume the ready step's
// promotion and queued-run resume, stranded recovery (which delivers the outbox) and worker passes.
const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("an Agent Chat paused before its first message's run started", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("chat-pause-queued-");
    db = createDb(database.connectionString);
    heartbeat = heartbeatService(db);
    closeProcessRunAdmission();
  }, 120_000);
  afterAll(async () => {
    resetProcessRunAdmissionForTests();
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  async function seed() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), userId = `user-${randomUUID()}`;
    await db.insert(authUsers).values({ id: userId, name: "Chat owner", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Chat", issuePrefix: `C${companyId.replaceAll("-", "").slice(0, 7)}`,
      defaultResponsibleUserId: userId, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Chat agent", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", sessionContinuity: "continuous" },
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } }, permissions: {} });
    const [chat] = await db.insert(issues).values({ id: issueId, companyId, title: "Agent chat", status: "in_progress",
      assigneeAgentId: agentId, conversationAgentId: agentId, conversationUserId: userId, conversationState: "active",
      responsibleUserId: userId }).returning();
    // ORIGINAL through the chat route's own delivery: the agent is idle, so its run is admitted and stays queued.
    const [original] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId,
      body: "reply with ORIGINAL", clientRequestId: randomUUID() }).returning();
    expect(await deliverConversationComments(db, chat!, heartbeat.wakeup)).toBe("delivered");
    return { companyId, agentId, issueId, userId, chat: chat!, originalId: original!.id };
  }
  type Chat = Awaited<ReturnType<typeof seed>>;

  async function runsCarrying(f: Chat, commentId: string) {
    return (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId))).filter(run =>
      run.status !== "cancelled" && queuedCommentIdsFromWakePayload({ _paperclipWakeContext: run.contextSnapshot }).includes(commentId)
      || run.status !== "cancelled" && ((run.contextSnapshot as { wakeCommentIds?: unknown[] } | null)?.wakeCommentIds ?? []).includes(commentId));
  }
  async function liveWakesCarrying(f: Chat, commentId: string) {
    return (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId))).filter(wake =>
      !["cancelled", "skipped", "completed", "failed"].includes(wake.status)
      && (queuedCommentIdsFromWakePayload(wake.payload).includes(commentId) || (wake.payload as { commentId?: string } | null)?.commentId === commentId));
  }
  async function queuedRun(f: Chat) {
    const runs = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
      eq(heartbeatRuns.agentId, f.agentId), eq(heartbeatRuns.status, "queued")));
    expect(runs).toHaveLength(1);
    return runs[0]!;
  }
  async function report(label: string, f: Chat, nextId?: string) {
    const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId));
    const wakes = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId));
    const name = (ids: unknown) => (Array.isArray(ids) ? ids : []).map(id => id === f.originalId ? "ORIGINAL" : id === nextId ? "NEXT" : String(id).slice(0, 8));
    console.info(label, JSON.stringify({
      runs: runs.map(run => ({ id: run.id.slice(0, 8), status: run.status, errorCode: run.errorCode,
        comments: name((run.contextSnapshot as { wakeCommentIds?: unknown } | null)?.wakeCommentIds) })),
      wakes: wakes.map(wake => ({ id: wake.id.slice(0, 8), status: wake.status, reason: wake.reason, key: wake.idempotencyKey?.slice(0, 22),
        runId: wake.runId?.slice(0, 8) ?? null, comments: name(queuedCommentIdsFromWakePayload(wake.payload)),
        wait: (wake.payload as { executionWait?: { reason?: string; trigger?: string } } | null)?.executionWait ?? null })),
    }));
  }

  /** The Pause route: the agent becomes paused, then the route's own stop of its runs. */
  async function pause(f: Chat) {
    await db.update(agents).set({ status: "paused", pausedAt: new Date() }).where(eq(agents.id, f.agentId));
    await heartbeat.cancelActiveForAgent(f.agentId);
  }
  /** Resume: the agent becomes invokable, the ready step promotes held work and resumes queued runs, stranded
   * recovery delivers the chat's outbox, and worker passes 30 s apart follow. */
  async function resume(f: Chat) {
    await db.update(agents).set({ status: "idle", pausedAt: null }).where(eq(agents.id, f.agentId));
    await db.transaction(tx => promoteDeferredWorkIntents(tx, { companyId: f.companyId, trigger: "pause_lifted" }));
    await heartbeat.resumeQueuedRunsForAgent(f.companyId, f.agentId);
    await heartbeat.resumeAgentPauseTurnStops(f.companyId, f.agentId);
    for (let pass = 0; pass < 3; pass += 1) {
      await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId });
      await db.update(agentWakeupRequests).set({ updatedAt: sql`${agentWakeupRequests.updatedAt} - interval '120 seconds'` })
        .where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
      await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    }
  }

  it("answers ORIGINAL after a Pause before its run started, with NEXT sent while paused", async () => {
    const f = await seed();
    await report("queued:", f);
    await pause(f);
    await report("paused:", f);
    const [next] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: f.userId, body: "reply with NEXT", clientRequestId: randomUUID() }).returning();
    // The chat route while paused: NEXT stays owed in the outbox.
    expect(await deliverConversationComments(db, f.chat, heartbeat.wakeup)).toBe("deferred");
    await resume(f);
    await report("resumed:", f, next!.id);
    // ORIGINAL gets its own run first; NEXT keeps its own receipt and waits behind it, not merged or lost.
    const originalRuns = await runsCarrying(f, f.originalId);
    expect(originalRuns).toHaveLength(1);
    expect((originalRuns[0]!.contextSnapshot as { wakeCommentIds?: unknown[] }).wakeCommentIds).not.toContain(next!.id);
    expect(await runsCarrying(f, next!.id)).toEqual([]);
    expect(await liveWakesCarrying(f, next!.id)).toHaveLength(1);
  }, 60_000);

  // The other recorded arm: Pause, Resume, then NEXT. ORIGINAL still gets its own run.
  it("answers ORIGINAL after a Pause before its run started, with NEXT sent after the Resume", async () => {
    const f = await seed();
    await pause(f);
    await resume(f);
    const [next] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: f.userId, body: "reply with NEXT", clientRequestId: randomUUID() }).returning();
    await deliverConversationComments(db, f.chat, heartbeat.wakeup);
    await report("resumed, then NEXT:", f, next!.id);
    expect(await runsCarrying(f, f.originalId)).toHaveLength(1);
    expect(await liveWakesCarrying(f, next!.id)).toHaveLength(1);
  }, 60_000);

  // What must still hold: a new chat session (/new) begun after the queued run was created leaves the older
  // message with the old session; the Pause does not hand it to the new one.
  it("does not hand ORIGINAL to a chat session that began after its run was created", async () => {
    const f = await seed();
    const [boundary] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: f.userId, body: "/new", clientRequestId: randomUUID(), createdAt: new Date(Date.now() + 1_000) }).returning();
    await db.update(issues).set({ conversationSessionGeneration: 1, conversationBoundaryCommentId: boundary!.id })
      .where(eq(issues.id, f.issueId));
    await pause(f);
    expect((await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
      sql`${agentWakeupRequests.idempotencyKey} like 'continuous-unanswered:%'`)))).toEqual([]);
  }, 60_000);

  // A boundary that names a comment no longer present cannot show the session is older than the run: no hand-back.
  // The queued run is a legacy one without a session stamp, so the Pause uses the boundary fallback.
  it("does not hand ORIGINAL back when the chat's boundary comment cannot be read", async () => {
    const f = await seed();
    const run = await queuedRun(f);
    const legacyContext = { ...(run.contextSnapshot as Record<string, unknown>) };
    delete legacyContext.conversationSessionGeneration;
    await db.update(heartbeatRuns).set({ contextSnapshot: legacyContext }).where(eq(heartbeatRuns.id, run.id));
    await db.update(issues).set({ conversationBoundaryCommentId: randomUUID() }).where(eq(issues.id, f.issueId));
    await pause(f);
    expect((await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
      sql`${agentWakeupRequests.idempotencyKey} like 'continuous-unanswered:%'`)))).toEqual([]);
  }, 60_000);

  // A real /new after the run was queued moves the issue's generation ahead of the run's stamp: no hand-back.
  it("does not hand ORIGINAL back when a stamped run's generation is behind the issue's", async () => {
    const f = await seed();
    const run = await queuedRun(f);
    expect((run.contextSnapshot as { conversationSessionGeneration?: unknown }).conversationSessionGeneration).toBe(0);
    const [boundary] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: f.userId, body: "/new", clientRequestId: randomUUID(), createdAt: new Date(Date.now() + 1_000) }).returning();
    await db.update(issues).set({ conversationSessionGeneration: 1, conversationBoundaryCommentId: boundary!.id })
      .where(eq(issues.id, f.issueId));
    await db.update(issueComments).set({ conversationSessionGeneration: 1 }).where(eq(issueComments.id, boundary!.id));
    await pause(f);
    expect((await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
      sql`${agentWakeupRequests.idempotencyKey} like 'continuous-unanswered:%'`)))).toEqual([]);
  }, 60_000);
});
