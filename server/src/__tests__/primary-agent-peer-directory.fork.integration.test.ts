import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments, issues,
} from "@paperclipai/db";
import { createAgentLifecycle } from "../services/agent-lifecycle.js";
import { issueService } from "../services/issues.js";
import { primaryAgentService } from "../services/primary-agent.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { primaryAgentRoutes } from "../routes/primary-agent.js";

const support = await getEmbeddedPostgresTestSupport();
if (!support.supported) console.warn(`Primary agent directory tests unavailable: ${support.reason}`);

/**
 * A primary agent reads who is whose primary agent (GET /companies/:companyId/primary-agents) and writes to another
 * person's primary agent by naming the person (POST /companies/:companyId/primary-agents/:userId/messages).
 * Other agents are refused both. Real routes, a real database, the real wake queue.
 */
(support.supported ? describe : describe.skip)("primary agents address each other by person", () => {
  let db: ReturnType<typeof createDb>;
  let temp: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    temp = await startEmbeddedPostgresTestDatabase("paperclip-primary-agent-peer-directory-");
    db = createDb(temp.connectionString);
  }, 30_000);
  afterAll(async () => { await temp?.cleanup(); });

  const now = new Date();
  async function seed() {
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Directory test", issuePrefix: `D${companyId.slice(0, 7)}` });
    const people = [["user-a", "Ann Archer"], ["user-b", "Bea Burns"], ["user-c", "Cy Cole"]] as const;
    for (const [id, name] of people) {
      await db.insert(authUsers).values({ id, name, email: `${id}@example.test`, createdAt: now, updatedAt: now }).onConflictDoNothing();
    }
    await db.insert(companyMemberships).values(people.map(([principalId]) => ({
      companyId, principalType: "user", principalId, status: "active", membershipRole: "member" })));
    // The first agent a person creates becomes their primary agent; a second one is a worker.
    const hire = (name: string, userId: string) => createAgentLifecycle(db).requestHire(companyId, {
      name, adapterType: "process", status: "idle",
    }, { createdByUserId: userId });
    const ann = await hire("Ann-main", "user-a"), bea = await hire("Bea-main", "user-b"), worker = await hire("Ann-worker", "user-a");
    // Record wakes without starting a process.
    await db.update(agents).set({ runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } } }).where(eq(agents.companyId, companyId));
    const task = await issueService(db).create(companyId, {
      title: "Plan the launch review", assigneeAgentId: ann.id, status: "in_progress", createdByUserId: "user-a",
    });
    const run = async (agentId: string) => (await db.insert(heartbeatRuns).values({
      companyId, agentId, status: "running", responsibleUserId: "user-a", contextSnapshot: { issueId: task.id, taskKey: task.id },
    }).returning())[0]!;
    return { companyId, ann, bea, worker, task, annRun: await run(ann.id), workerRun: await run(worker.id) };
  }
  type Seed = Awaited<ReturnType<typeof seed>>;

  const agentActor = (f: Seed, agentId: string, runId?: string, onBehalfOfUserId: string | null = "user-a"): Express.Request["actor"] => ({
    type: "agent", agentId, companyId: f.companyId, runId, source: "agent_jwt",
    ...(onBehalfOfUserId ? { onBehalfOfUserId, onBehalfOfMemberships: [{ companyId: f.companyId, membershipRole: "member", status: "active" }] } : {}),
  } as Express.Request["actor"]);
  const app = (identity: Express.Request["actor"]) => {
    const result = express(); result.use(express.json());
    result.use((req, _res, next) => { req.actor = identity; next(); });
    result.use("/api", primaryAgentRoutes(db));
    result.use(errorHandler);
    return result;
  };
  const message = "The launch review moved to Thursday. Please tell Bea before her planning session.";
  const send = (f: Seed, identity: Express.Request["actor"], userId: string, body = message, idempotencyKey = "review-moved") =>
    request(app(identity)).post(`/api/companies/${f.companyId}/primary-agents/${userId}/messages`).send({ body, idempotencyKey });
  const chatOf = async (f: Seed, agentId: string, userId: string) => (await db.select().from(issues).where(and(
    eq(issues.companyId, f.companyId), eq(issues.conversationAgentId, agentId), eq(issues.conversationUserId, userId))))[0];

  it("a primary agent reads who is whose primary agent; a worker is refused, whoever it acts for", async () => {
    const f = await seed();
    // Bea's open chat with her primary agent: whoever may read it is given its id, a person or a primary agent.
    const chat = await issueService(db).create(f.companyId, { title: "Chat with Bea-main", assigneeAgentId: f.bea.id, conversationAgentId: f.bea.id,
      conversationUserId: "user-b", conversationState: "waiting", status: "in_review", createdByUserId: "user-b" });
    const listed = await request(app(agentActor(f, f.ann.id, f.annRun.id))).get(`/api/companies/${f.companyId}/primary-agents`);
    expect(listed.status, JSON.stringify(listed.body)).toBe(200);
    // The caller's own agent and a person with no primary agent are not listed.
    expect(listed.body).toEqual([{ userId: "user-b", userName: "Bea Burns", agentId: f.bea.id, conversationIssueId: chat.id }]);
    for (const onBehalfOfUserId of ["user-a", "user-b", null]) {
      const refused = await request(app(agentActor(f, f.worker.id, f.workerRun.id, onBehalfOfUserId))).get(`/api/companies/${f.companyId}/primary-agents`);
      expect(refused.status, JSON.stringify(refused.body)).toBe(403);
      expect(refused.body.error).toMatch(/Only a person's primary agent/);
    }
  });

  it("the list gives a primary agent no id of a chat it may not read, and of no chat that is not there", async () => {
    const f = await seed();
    const listOf = async () => (await request(app(agentActor(f, f.ann.id, f.annRun.id))).get(`/api/companies/${f.companyId}/primary-agents`).expect(200)).body;
    expect(await listOf()).toEqual([expect.objectContaining({ userId: "user-b", conversationIssueId: null })]);
    const chat = await issueService(db).create(f.companyId, { title: "Chat with Bea-main", assigneeAgentId: f.bea.id, conversationAgentId: f.bea.id,
      conversationUserId: "user-b", conversationState: "waiting", status: "in_review", createdByUserId: "user-b" });
    expect(await listOf()).toEqual([expect.objectContaining({ userId: "user-b", conversationIssueId: chat.id })]);
    await db.update(issues).set({ visibility: "private" }).where(eq(issues.id, chat.id));
    expect(await listOf()).toEqual([expect.objectContaining({ userId: "user-b", conversationIssueId: null })]);
  });

  it("a message to a person's primary agent opens their chat, is saved as the sender's, wakes the agent once, and names neither", async () => {
    const f = await seed();
    expect(await chatOf(f, f.bea.id, "user-b")).toBeUndefined();
    const sent = await send(f, agentActor(f, f.ann.id, f.annRun.id), "user-b");
    expect(sent.status, JSON.stringify(sent.body)).toBe(201);
    expect(sent.body).toEqual({ userId: "user-b", commentId: expect.any(String), replayed: false,
      delivery: { woken: false, reason: "heartbeat.wakeOnDemand.disabled", message: expect.stringMatching(/not delivered/i) } });
    expect(await db.execute(sql`select sender_agent_id, receiver_agent_id, state from agent_messages
      where comment_id = ${sent.body.commentId}`)).toMatchObject([
      { sender_agent_id: f.ann.id, receiver_agent_id: f.bea.id, state: "returned" },
    ]);
    const chat = await chatOf(f, f.bea.id, "user-b");
    expect(chat).toMatchObject({ assigneeAgentId: f.bea.id, createdByAgentId: f.ann.id });
    expect(JSON.stringify(sent.body)).not.toContain(chat!.id);
    expect(JSON.stringify(sent.body)).not.toContain(f.bea.id);
    const comments = await db.select().from(issueComments).where(eq(issueComments.issueId, chat!.id));
    expect(comments).toEqual([expect.objectContaining({ id: sent.body.commentId, body: message, authorAgentId: f.ann.id,
      authorUserId: null, createdByRunId: f.annRun.id })]);
    const wakes = () => db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.agentId, f.bea.id)));
    expect(await wakes()).toEqual([expect.objectContaining({ requestedByActorType: "agent", requestedByActorId: f.ann.id,
      payload: expect.objectContaining({ issueId: chat!.id, commentId: sent.body.commentId }) })]);

    // A retry with the same key and text is the same message: no second comment and no second wake.
    const again = await send(f, agentActor(f, f.ann.id, f.annRun.id), "user-b");
    expect(again.status, JSON.stringify(again.body)).toBe(200);
    expect(again.body).toEqual({ userId: "user-b", commentId: sent.body.commentId, replayed: true,
      delivery: expect.objectContaining({ woken: false }) });
    const other = await send(f, agentActor(f, f.ann.id, f.annRun.id), "user-b", "Something else.");
    expect(other.status).toBe(409);
    expect(await db.select().from(issueComments).where(eq(issueComments.issueId, chat!.id))).toHaveLength(1);
    expect(await wakes()).toHaveLength(1);

    // An open chat is used as it is: a second message goes into the same chat.
    const second = await send(f, agentActor(f, f.ann.id, f.annRun.id), "user-b", "The room is booked.", "room-booked");
    expect(second.status, JSON.stringify(second.body)).toBe(201);
    expect((await db.select().from(issues).where(and(eq(issues.companyId, f.companyId), eq(issues.conversationAgentId, f.bea.id))))).toHaveLength(1);
    expect(await db.select().from(issueComments).where(eq(issueComments.issueId, chat!.id))).toHaveLength(2);
  });

  const wakesOf = (f: Seed, agentId: string) => db.select().from(agentWakeupRequests)
    .where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.agentId, agentId)));
  const messagesFrom = (f: Seed, agentId: string) => db.select({ id: issueComments.id, issueId: issueComments.issueId })
    .from(issueComments).where(and(eq(issueComments.companyId, f.companyId), eq(issueComments.authorAgentId, agentId)));

  it("a retry after the person's primary agent changed returns the first receipt and sends nothing to the new agent", async () => {
    const f = await seed();
    const first = await send(f, agentActor(f, f.ann.id, f.annRun.id), "user-b");
    expect(first.status, JSON.stringify(first.body)).toBe(201);
    const replacement = await createAgentLifecycle(db).requestHire(f.companyId, { name: "Bea-new", adapterType: "process", status: "idle" },
      { createdByUserId: "user-a" });
    await db.update(agents).set({ runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } } }).where(eq(agents.id, replacement.id));
    // An instance admin gives Bea a new primary agent between the send and its retry.
    await primaryAgentService(db).setForPerson(f.companyId, "user-b", replacement.id, "admin-user");
    const retry = await send(f, agentActor(f, f.ann.id, f.annRun.id), "user-b");
    expect(retry.status, JSON.stringify(retry.body)).toBe(200);
    expect(retry.body).toEqual({ userId: "user-b", commentId: first.body.commentId, replayed: true, delivery: expect.any(Object) });
    expect(await messagesFrom(f, f.ann.id)).toHaveLength(1);
    expect(await chatOf(f, replacement.id, "user-b")).toBeUndefined();
    expect(await wakesOf(f, replacement.id)).toEqual([]);
    // A new key reaches the new primary agent.
    const next = await send(f, agentActor(f, f.ann.id, f.annRun.id), "user-b", message, "after-the-change");
    expect(next.status, JSON.stringify(next.body)).toBe(201);
    expect((await messagesFrom(f, f.ann.id)).map((row) => row.issueId)).toContain((await chatOf(f, replacement.id, "user-b"))!.id);
    expect(await wakesOf(f, replacement.id)).toHaveLength(1);
  });

  it("two keys with the same text are two messages, and a retry of either wakes nothing", async () => {
    const f = await seed();
    const one = await send(f, agentActor(f, f.ann.id, f.annRun.id), "user-b", message, "key-one");
    const two = await send(f, agentActor(f, f.ann.id, f.annRun.id), "user-b", message, "key-two");
    expect([one.status, two.status]).toEqual([201, 201]);
    expect(two.body.commentId).not.toBe(one.body.commentId);
    for (const [key, receipt] of [["key-two", two], ["key-one", one]] as const) {
      const again = await send(f, agentActor(f, f.ann.id, f.annRun.id), "user-b", message, key);
      expect(again.status, JSON.stringify(again.body)).toBe(200);
      expect(again.body).toEqual({ userId: "user-b", commentId: receipt.body.commentId, replayed: true, delivery: expect.any(Object) });
    }
    expect(await messagesFrom(f, f.ann.id)).toHaveLength(2);
    expect((await wakesOf(f, f.bea.id)).map((row) => (row.payload as { commentId?: string }).commentId).sort())
      .toEqual([one.body.commentId, two.body.commentId].sort());
  });

  it("a primary agent of another company is refused the list and the message", async () => {
    const f = await seed(), other = await seed();
    const outsider = agentActor(other, other.ann.id, other.annRun.id);
    expect((await request(app(outsider)).get(`/api/companies/${f.companyId}/primary-agents`)).status).toBe(403);
    expect((await send(f, outsider, "user-b")).status).toBe(403);
    expect(await chatOf(f, f.bea.id, "user-b")).toBeUndefined();
  });

  it("a worker cannot message another person's primary agent, and the chat's other checks still apply", async () => {
    const f = await seed();
    for (const onBehalfOfUserId of ["user-a", "user-b", null]) {
      const refused = await send(f, agentActor(f, f.worker.id, f.workerRun.id, onBehalfOfUserId), "user-b");
      expect(refused.status, JSON.stringify(refused.body)).toBe(403);
    }
    expect(await chatOf(f, f.bea.id, "user-b")).toBeUndefined();
    // A person with no primary agent, and the sender's own person.
    expect((await send(f, agentActor(f, f.ann.id, f.annRun.id), "user-c")).status).toBe(404);
    expect((await send(f, agentActor(f, f.ann.id, f.annRun.id), "user-a")).status).toBe(422);
    // Only from the sender's own running run, and never from a private task.
    expect((await send(f, agentActor(f, f.ann.id, undefined), "user-b")).status).toBe(403);
    await db.update(issues).set({ visibility: "private" }).where(eq(issues.id, f.task.id));
    const fromPrivate = await send(f, agentActor(f, f.ann.id, f.annRun.id), "user-b");
    expect(fromPrivate.status, JSON.stringify(fromPrivate.body)).toBe(403);
    const chat = await chatOf(f, f.bea.id, "user-b");
    if (chat) expect(await db.select().from(issueComments).where(eq(issueComments.issueId, chat.id))).toEqual([]);
  });
});
