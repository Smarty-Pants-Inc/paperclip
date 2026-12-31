// test-budget:allow-standalone-db: exercise the authenticated agent routes and the company and private project boundaries together.
import { createHash, randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog, agentApiKeys, agentConfigRevisions, agents, agentTaskSessions, agentWakeupRequests, authUsers, companyMemberships,
  budgetPolicies, costEvents, heartbeatRunEvents, heartbeatRuns, instanceUserRoles, issueRecoveryActions,
  issueComments, issues, principalPermissionGrants, projects, scheduledBoardPosts, userCompanyPreferences,
} from "@paperclipai/db";
import type { Request } from "express";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { assertMayWriteConversation, gatedIssueById } from "../routes/primary-agent-gates.js";
import { agentFileStore } from "../services/agent-file-store.js";
import {
  authorizationService, canActorReadIssuePrivacy, canActorReadProjectPrivacy, issueReadSqlCondition, projectReadSqlCondition,
} from "../services/authorization.js";
import { getRunLogStore } from "../services/run-log-store.js";
import { createScheduledBoardPostsWorker } from "../services/headless-events-schedules-interactions.js";
import { shouldResetTaskSessionForWake } from "../services/heartbeat/run-state.js";
import { buildPaperclipWakePayload } from "../services/heartbeat/run-preparation.js";
import { issueService } from "../services/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { recoveryPostgresSupport } from "./helpers/recovery-postgres.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

describe.skipIf(!recoveryPostgresSupport.supported)("primary agents acting for different people", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  const oldSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
  const oldPrivacy = process.env.PAPERCLIP_ISSUE_PRIVACY_MODE;
  const oldSplit = process.env.PAPERCLIP_CROSS_PROCESS_WORK;
  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = "enforce";
    // The API admits the wake. No controller or model runs in this test process.
    process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true";
    server = await startRunnerApiTestServer({ humanSessions: true });
    await instanceSettingsService(server.db).updateExperimental({ enableAgentChat: true });
  }, 90_000);
  afterAll(async () => {
    await server?.close();
    if (oldSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
    else process.env.PAPERCLIP_AGENT_JWT_SECRET = oldSecret;
    if (oldPrivacy === undefined) delete process.env.PAPERCLIP_ISSUE_PRIVACY_MODE;
    else process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = oldPrivacy;
    if (oldSplit === undefined) delete process.env.PAPERCLIP_CROSS_PROCESS_WORK;
    else process.env.PAPERCLIP_CROSS_PROCESS_WORK = oldSplit;
  });

  async function conversation(role: "member" | "owner" | "instance_admin" | "unattended", kind: "dashboard" | "private" | "open",
    primary = true) {
    const { db } = server;
    const f = await server.fixture({ conversation: role !== "unattended", disableWakeOnDemand: true });
    const { companyId, agentId, runId, foreignCompanyId } = f;
    const sender = f.responsibleUserId!;
    const person = randomUUID(), peer = randomUUID(), chat = randomUUID();
    if (role === "owner") {
      await db.update(companyMemberships).set({ membershipRole: "owner" }).where(and(
        eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalType, "user"),
        eq(companyMemberships.principalId, sender)));
    }
    if (role === "instance_admin") await db.insert(instanceUserRoles).values({ userId: sender, role: "instance_admin" });
    await db.insert(authUsers).values({ id: person, name: "Recipient", email: `${person}@example.invalid`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: person,
      membershipRole: "member", status: "active" });
    await db.insert(agents).values({ companyId, id: peer, name: "Recipient's agent", createdByUserId: person,
      adapterType: "paperclip_runner", runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } }, status: "idle" });
    await db.insert(userCompanyPreferences).values([
      ...(primary && sender ? [{ companyId, userId: sender, primaryAgentId: agentId, primaryAgentInitialized: true }] : []),
      { companyId, userId: person, primaryAgentId: peer, primaryAgentInitialized: true },
    ]);
    await db.insert(issues).values({ companyId, id: chat, title: "Recipient's chat", responsibleUserId: person,
      assigneeAgentId: peer, conversationAgentId: peer, conversationUserId: person, conversationState: "active",
      ...(kind === "dashboard" ? { originKind: "responsibility_dashboard", originId: person } : {}),
      ...(kind === "private" ? { visibility: "private", privacyRootIssueId: chat } : {}) });
    const token = createLocalAgentJwt(agentId, companyId, "paperclip_runner", runId, sender);
    if (!token) throw new Error("Missing test agent identity");
    async function responseFor(path: string, body?: object, method = body ? "POST" : "GET") {
      const response = await fetch(`${server.apiUrl}/api${path}`, {
        method,
        headers: { Authorization: `Bearer ${token}`, "X-Paperclip-Run-Id": runId, "Content-Type": "application/json" },
        body: body ? JSON.stringify(body) : undefined,
      });
      return response;
    }
    async function call(path: string, body?: object) {
      const response = await responseFor(path, body);
      await response.body?.cancel();
      return response.status;
    }
    expect(await call(`/issues/${f.issueId}`), "the sender can read its own task").toBe(200);
    return { companyId, foreignCompanyId, sender, agentId, runId, person, peer, chat, call, responseFor,
      authority: f.authority, sourceId: f.issueId, assigned: f.blockerId };
  }

  it("comment_on_task from one owner's working chat posts as that agent in the other owner's chat", async () => {
    const { companyId, agentId, runId, authority, chat, person, peer } = await conversation("owner", "open");
    await server.db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: true } } })
      .where(and(eq(agents.companyId, companyId), eq(agents.id, peer)));
    await server.db.update(companyMemberships).set({ membershipRole: "owner" }).where(and(
      eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalType, "user"),
      eq(companyMemberships.principalId, person)));
    const body = `Peer message ${randomUUID()}`;
    const result = await authority.execute({ tool: "comment_on_task", callId: randomUUID(), arguments: { taskId: chat, body } });
    expect(result).toMatchObject({ ok: true, status: 201 });
    const messages = await server.db.select({ id: issueComments.id, authorType: issueComments.authorType,
      agentId: issueComments.authorAgentId, userId: issueComments.authorUserId, runId: issueComments.createdByRunId })
      .from(issueComments).where(and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, chat), eq(issueComments.body, body)));
    expect(messages).toEqual([{ id: expect.any(String), authorType: "agent", agentId, userId: null, runId }]);
    const wake = () => server.db.select({ status: agentWakeupRequests.status, runId: agentWakeupRequests.runId })
      .from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, peer)));
    await expect.poll(wake, { timeout: 5_000 }).toEqual([{ status: "queued", runId: expect.any(String) }]);
    const [next] = await server.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      eq(heartbeatRuns.agentId, peer), eq(heartbeatRuns.id, (await wake())[0]!.runId!)));
    const payload = await buildPaperclipWakePayload({ db: server.db, companyId, agentId: peer,
      runId: next!.id, contextSnapshot: next!.contextSnapshot ?? {} });
    expect(payload?.comments).toMatchObject([{ id: messages[0]!.id, authorType: "agent", author: { type: "agent", id: agentId } }]);
  });

  it("a keyed headless task comment queues once and returns the receipt on replay", async () => {
    const { companyId, peer, responseFor } = await conversation("owner", "open");
    const { db } = server;
    await db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: true } } }).where(eq(agents.id, peer));
    const [task] = await db.insert(issues).values({ companyId, title: "Read the plan", status: "todo", assigneeAgentId: peer }).returning();
    const post = () => responseFor(`/issues/${task!.id}/comments`, { text: "Read the plan before publication.", idempotencyKey: "read-plan" });
    const first = await post(), again = await post();
    expect([first.status, again.status]).toEqual([201, 200]);
    const receipt = await first.json();
    expect(receipt).toMatchObject({ delivery: { reason: "queued", message: expect.stringMatching(/in line/i) } });
    expect(await again.json()).toMatchObject({ id: receipt.id, delivery: { reason: "queued" } });
    const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, peer));
    expect(runs).toMatchObject([{ status: "queued", contextSnapshot: { wakeCommentId: receipt.id } }]);
  });

  it("a headless PATCH cannot finish over another agent's unread request", async () => {
    const { companyId, peer, responseFor } = await conversation("owner", "open");
    const { db } = server;
    const [task] = await db.insert(issues).values({ companyId, title: "Open", status: "in_progress", assigneeAgentId: peer }).returning();
    const [other] = await db.insert(agents).values({ companyId, name: "Other", adapterType: "process" }).returning();
    const message = await issueService(db).addComment(task!.id, "Check the totals", { agentId: other!.id });
    const close = await responseFor(`/issues/${task!.id}`, { labels: {}, status: "done" }, "PATCH");
    expect(close.status).toBe(409);
    expect(await close.json()).toMatchObject({ details: { code: "unread_agent_requests", commentIds: [message.id] } });
    expect(await db.select().from(issues).where(eq(issues.id, task!.id))).toMatchObject([{ status: "in_progress" }]);
  });

  it.each(["paused", "switched off", "budget", "no slot"] as const)("reports a start held by %s", async kind => {
    const { db } = server;
    const { companyId, peer, responseFor } = await conversation("owner", "open");
    await db.update(agents).set({ status: kind === "paused" ? "paused" : "idle",
      runtimeConfig: { heartbeat: { wakeOnDemand: kind !== "switched off", maxConcurrentRuns: 1 } } }).where(eq(agents.id, peer));
    if (kind === "no slot") {
      const [busy] = await db.insert(issues).values({ companyId, title: "First", status: "in_progress", assigneeAgentId: peer }).returning();
      const [working] = await db.insert(heartbeatRuns).values({ companyId, agentId: peer, issueId: busy!.id, nativeIssueId: busy!.id,
        runtimeMode: "native", status: "running", startedAt: new Date(), contextSnapshot: { issueId: busy!.id } }).returning();
      await db.update(issues).set({ executionRunId: working!.id }).where(eq(issues.id, busy!.id));
    }
    if (kind === "budget") {
      await db.insert(budgetPolicies).values({ companyId, scopeType: "agent", scopeId: peer, metric: "billed_cents",
        windowKind: "calendar_month_utc", amount: 100, hardStopEnabled: true, notifyEnabled: false });
      await db.insert(costEvents).values({ companyId, agentId: peer, provider: "test", model: "fixture", costCents: 100, occurredAt: new Date() });
    }
    const [task] = await db.insert(issues).values({ companyId, title: "Review", status: "todo", assigneeAgentId: peer }).returning();
    const saved = await responseFor(`/issues/${task!.id}/comments`, { body: "Please check the totals." });
    expect(saved.status).toBe(201);
    const reply = await saved.json();
    const words = { paused: /waiting.*paused/i, "switched off": /not delivered/i, budget: /waiting.*budget/i, "no slot": /in line/i };
    expect(reply.delivery).toMatchObject({ woken: false, message: expect.stringMatching(words[kind]) });
    const [row] = await db.execute(sql`select state, tries from agent_messages where comment_id = ${reply.id}`);
    expect(row).toMatchObject({ state: kind === "switched off" ? "returned" : "waiting", tries: 0 });
    const runs = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, peer), eq(heartbeatRuns.issueId, task!.id)));
    expect(runs).toHaveLength(kind === "no slot" ? 1 : 0);
    if (kind === "no slot") expect(runs[0]?.status).toBe("queued");
  });

  it("a fresh controller finds the saved request even when no wake was written", async () => {
    const { db } = server;
    const { companyId, agentId, runId, peer } = await conversation("owner", "open");
    await db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: true } } }).where(eq(agents.id, peer));
    const [task] = await db.insert(issues).values({ companyId, title: "Restart", status: "todo", assigneeAgentId: peer }).returning();
    // Stop at the exact commit boundary, before the route has handed the message to the queue.
    const saved = await issueService(db).addComment(task!.id, "Please resume after restart", { agentId, runId });
    const runs = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, peer));
    expect(await runs()).toHaveLength(0);
    const [schema] = await db.execute(sql`select to_regclass('agent_messages') is not null as present`);
    expect(schema?.present).toBe(true);
    await db.execute(sql`update agent_messages set due_at = now() - interval '1 second' where comment_id = ${saved.id}`);
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
    const receipts = heartbeatService(db).registerDeferredReceiptWork(coordinator, () => true);
    try {
      await receipts.ready;
      await expect.poll(runs, { timeout: 10_000 }).toMatchObject([{ status: "queued", contextSnapshot: { wakeCommentId: saved.id } }]);
      expect(errors).toEqual([]);
    } finally { await receipts.stop(); await coordinator.stop(); }
  }, 30_000);

  it("records the same authenticated author and run for ordinary and headless peer messages", async () => {
    const { chat, agentId, runId, sender, companyId, responseFor } = await conversation("member", "open");
    const path = `/issues/${chat}/comments`;
    const key = randomUUID();
    const message = { text: "Progress report", internal: true, idempotencyKey: key };
    const post = async (body: object, status: number) => {
      const response = await responseFor(path, body);
      expect(response.status).toBe(status);
      return await response.json() as { id: string; internal?: boolean };
    };
    const ordinary = await post({ body: "Starting the task" }, 201);
    const plain = await post({ text: "Working on it" }, 201);
    const receipt = await post({ ...message, afterCommentId: plain.id }, 201);
    expect(receipt.internal).toBe(true);
    expect((await post(message, 200)).id).toBe(receipt.id);
    const second = await post({ ...message, idempotencyKey: randomUUID() }, 201);
    const stored = await server.db.select().from(issueComments).where(and(
      eq(issueComments.companyId, companyId), eq(issueComments.issueId, chat)));
    expect(stored.map(row => row.id).sort()).toEqual([ordinary.id, plain.id, receipt.id, second.id].sort());
    for (const row of stored) expect(row).toMatchObject({ authorType: "agent", authorAgentId: agentId,
      authorUserId: null, createdByRunId: runId, onBehalfOfUserId: sender });
  });

  it.each(["member", "owner", "instance_admin"] as const)("keeps a %s's peer contact separate from conversation edits after a primary changes", async role => {
    const { companyId, agentId, runId, sender, chat } = await conversation(role, "open");
    // The chat predates the agent's current primary binding. Its original person still owns the chat.
    await server.db.update(issues).set({ conversationUserId: sender, responsibleUserId: sender })
      .where(and(eq(issues.companyId, companyId), eq(issues.id, chat)));
    const earlierConversation = await gatedIssueById(server.db, chat);
    expect(earlierConversation?.conversationUserId).toBe(sender);
    const request = { actor: { type: "agent", agentId, companyId, runId, source: "agent_jwt", onBehalfOfUserId: sender } } as Request;
    await expect(assertMayWriteConversation(server.db, request, earlierConversation, true)).resolves.toBeUndefined();
    await expect(assertMayWriteConversation(server.db, request, earlierConversation)).rejects.toMatchObject({ status: 403 });
  });

  it.each(["member", "owner"] as const)("%s's primary agent can request a peer wake, subject to wake-on-demand", async role => {
    const { responseFor, peer } = await conversation(role, "open");
    for (const path of ["wakeup", "heartbeat/invoke"]) {
      const response = await responseFor(`/agents/${peer}/${path}`, { source: "on_demand", reason: "peer message" });
      expect.soft(response.status).toBe(202);
      expect.soft(await response.json()).toEqual({ status: "skipped", reason: "heartbeat.task_required",
        delivery: expect.objectContaining({ woken: false, reason: "heartbeat.task_required" }) });
    }
  });

  it.each((["member", "owner"] as const).flatMap(role => ["wakeup", "heartbeat/invoke"].map(path => [role, path] as const)))(
    "%s's primary agent cannot pass a wake off as an assignment via %s, with or without a task", async (role, path) => {
      const { companyId, responseFor, peer, chat } = await conversation(role, "open");
      await server.db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: true } } })
        .where(and(eq(agents.companyId, companyId), eq(agents.id, peer)));
      for (const payload of [undefined, { issueId: chat }]) {
        const response = await responseFor(`/agents/${peer}/${path}`, { source: "on_demand", reason: "issue_assigned", payload });
        expect.soft(response.status, JSON.stringify(payload)).toBe(403);
        await response.body?.cancel();
      }
      expect(await server.db.select().from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, peer)))).toHaveLength(0);
    });

  it("a task a primary agent really assigns to a peer reaches the peer's saved session", async () => {
    const { companyId, peer, agentId, assigned, responseFor } = await conversation("member", "open");
    const { db } = server;
    await db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: true } } }).where(and(eq(agents.companyId, companyId), eq(agents.id, peer)));
    const saved = randomUUID(), prior = randomUUID();
    await db.insert(heartbeatRuns).values({ companyId, agentId: peer, id: prior, status: "succeeded", issueId: assigned,
      invocationSource: "assignment", sessionIdAfter: saved, finishedAt: new Date(), contextSnapshot: { issueId: assigned } });
    await db.insert(agentTaskSessions).values({ companyId, agentId: peer, adapterType: "paperclip_runner", taskKey: assigned,
      lastRunId: prior, sessionDisplayId: saved, sessionParamsJson: { sessionId: saved } });
    const response = await responseFor(`/issues/${assigned}`, { assigneeAgentId: peer, status: "todo" }, "PATCH");
    expect(response.status, await response.clone().text()).toBe(200);
    const wakes = () => db.select({ reason: heartbeatRuns.contextSnapshot, before: heartbeatRuns.sessionIdBefore, by: agentWakeupRequests.requestedByActorId })
      .from(heartbeatRuns).innerJoin(agentWakeupRequests, and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.id, heartbeatRuns.wakeupRequestId)))
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, peer), eq(heartbeatRuns.issueId, assigned), eq(heartbeatRuns.status, "queued")));
    await expect.poll(wakes, { timeout: 10_000 }).toMatchObject([{ reason: { wakeReason: "issue_assigned" }, before: saved, by: agentId }]);
  });

  it("a member's primary agent can message and assign work to a peer, but not pause it", async () => {
    const { call, companyId, peer, chat } = await conversation("member", "open");
    expect(await call(`/issues/${chat}`)).toBe(200);
    expect(await call(`/agents/${peer}/pause`, {})).toBe(403);
    expect.soft(await call(`/issues/${chat}/comments`, { body: "A message from a peer" })).toBe(201);
    expect.soft(await call(`/companies/${companyId}/issues`, { title: "Peer task", assigneeAgentId: peer, status: "todo" })).toBe(201);
  });

  it("a signed-in non-owner person still cannot comment, wake, pause or edit a peer", async () => {
    const { sender, peer, chat } = await conversation("member", "open");
    const cookie = await server.humanSession(sender);
    for (const [method, path, body] of [
      ["POST", `/issues/${chat}/comments`, { body: "Not a peer agent" }],
      ["POST", `/agents/${peer}/wakeup`, { source: "on_demand" }],
      ["POST", `/agents/${peer}/pause`, {}],
      ["PATCH", `/agents/${peer}`, { title: "Not my agent" }],
    ] as const) {
      const response = await fetch(`${server.apiUrl}/api${path}`, { method, body: JSON.stringify(body),
        headers: { "Content-Type": "application/json", Cookie: cookie, Origin: server.apiUrl } });
      expect(response.status, path).toBe(403);
    }
  });

  it.each(["member", "owner", "instance_admin"] as const)("worker acting for a different %s cannot direct another person's primary agent", async role => {
    const { call, companyId, peer, chat, agentId, runId, sender } = await conversation(role, "open", false);
    const access = authorizationService(server.db);
    for (const action of ["agent_config:update", "agent_instructions:update", "skill_config:update"] as const) {
      const refusal = await access.decidePrimaryAgentControl({ actor: { type: "agent", agentId, companyId, runId,
        source: "agent_jwt", onBehalfOfUserId: sender }, action, companyId, agentId: peer });
      expect.soft(refusal?.reason, action).toBe("deny_primary_agent_owner");
    }
    expect.soft(await call(`/agents/${peer}/pause`, {})).toBe(403);
    expect.soft(await call(`/issues/${chat}/comments`, { body: "Not a primary agent" })).toBe(403);
    expect.soft(await call(`/agents/${peer}/wakeup`, { source: "on_demand" })).toBe(403);
    expect.soft(await call(`/agents/${peer}/heartbeat/invoke`, {})).toBe(403);
    expect.soft(await call(`/companies/${companyId}/issues`, { title: "Not authorized to direct this peer", assigneeAgentId: peer })).toBe(403);
    expect.soft(await call(`/agents/${peer}/task-sessions`)).toBe(403);
    expect.soft(await call(`/agents/${peer}/runtime-state`)).toBe(403);
  });

  it("a worker acting for the target's own person can still create work for that person's primary agent", async () => {
    const f = await server.fixture({ connectionScenario: "fresh", disableWakeOnDemand: true });
    const { companyId } = f;
    const userId = f.responsibleUserId!, peer = randomUUID();
    await server.db.update(companyMemberships).set({ membershipRole: "owner" }).where(and(
      eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalType, "user"),
      eq(companyMemberships.principalId, userId)));
    await server.db.insert(agents).values({ id: peer, companyId, name: "Owner's agent", createdByUserId: userId,
      status: "idle", adapterType: "paperclip_runner", runtimeConfig: { heartbeat: { wakeOnDemand: false } } });
    await server.db.insert(userCompanyPreferences).values({ companyId, userId, primaryAgentId: peer, primaryAgentInitialized: true });
    const title = `Assigned by intake ${randomUUID()}`;
    const receipt = await f.authority.execute({ tool: "create_task", callId: randomUUID(), arguments: {
      idempotencyKey: randomUUID(), title, assigneeActorId: peer, status: "todo" } });
    expect(receipt).toMatchObject({ task: { assigneeActorId: peer } });
    expect(await server.db.select({ assigned: issues.assigneeAgentId }).from(issues)
      .where(and(eq(issues.companyId, companyId), eq(issues.title, title)))).toEqual([{ assigned: peer }]);
  });

  it("an unattended worker retains assignment but gets no peer wake, message or session read", async () => {
    const { call, companyId, peer, chat } = await conversation("unattended", "open", false);
    expect(await call(`/companies/${companyId}/issues`, { title: "Existing assignment", assigneeAgentId: peer })).toBe(201);
    expect(await call(`/issues/${chat}/comments`, { body: "Worker" })).toBe(403);
    expect(await call(`/agents/${peer}/wakeup`, { source: "on_demand" })).toBe(403);
    expect(await call(`/agents/${peer}/task-sessions`)).toBe(403);
  });

  it.each(["private", "dashboard"] as const)("only the owner's primary agent reads a peer's redacted %s session", async kind => {
    const { call, companyId, sender, peer, chat, responseFor } = await conversation("owner", kind);
    const marker = randomUUID(), privateValue = randomUUID();
    await server.db.insert(agentTaskSessions).values({ companyId, agentId: peer, taskKey: chat, adapterType: "paperclip_runner",
      sessionDisplayId: marker, sessionParamsJson: { sessionId: marker, apiKey: privateValue } });
    for (const read of ["task-sessions", "runtime-state"]) {
      const response = await responseFor(`/agents/${peer}/${read}`);
      expect(response.status).toBe(200);
      const text = await response.text();
      expect(text.includes(marker)).toBe(true);
      expect(text.includes(privateValue)).toBe(false);
    }
    // The same run, no longer the primary agent of an owner. No stale request authority.
    await server.db.update(companyMemberships).set({ membershipRole: "member" }).where(and(
      eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalType, "user"),
      eq(companyMemberships.principalId, sender)));
    expect.soft(await call(`/agents/${peer}/task-sessions`)).toBe(403);
    expect.soft(await call(`/agents/${peer}/runtime-state`)).toBe(403);
  });

  it.each(["owner", "instance_admin"] as const)("%s's agent reads open chat events and redacted session state", async role => {
    const { companyId, peer, chat, responseFor, call } = await conversation(role, "open");
    const targetRunId = randomUUID(), marker = randomUUID(), privateValue = randomUUID();
    const scope = { companyId, agentId: peer };
    await server.db.insert(heartbeatRuns).values({ ...scope, id: targetRunId, issueId: chat, nativeIssueId: chat,
      status: "succeeded", runtimeMode: "native", invocationSource: "on_demand", contextSnapshot: { issueId: chat } });
    await server.db.insert(heartbeatRunEvents).values({ ...scope, runId: targetRunId, eventType: "turn.started", seq: 1,
      payload: { marker } });
    await server.db.insert(agentTaskSessions).values({ ...scope, adapterType: "paperclip_runner", taskKey: chat,
      lastRunId: targetRunId, sessionDisplayId: marker, sessionParamsJson: { sessionId: marker, apiKey: privateValue } });
    for (const path of [`/heartbeat-runs/${targetRunId}/events`, `/agents/${peer}/task-sessions`, `/agents/${peer}/runtime-state`]) {
      const response = await responseFor(path);
      expect.soft(response.status, path).toBe(200);
      if (response.ok) {
        const text = await response.text();
        expect.soft(text.includes(marker), `${role} session or event is present`).toBe(true);
        expect.soft(text.includes(privateValue), "no secret value").toBe(false);
      }
    }
    expect(await call(`/agents/${peer}/runtime-state/reset-session`, { taskKey: chat })).toBe(403);
  });

  it.each(["member", "owner", "instance_admin"] as const)("respects the %s boundary on another primary agent's configuration", async role => {
    const { companyId, agentId, runId, sender, peer } = await conversation(role, "open");
    const access = authorizationService(server.db);
    for (const action of ["agent_config:update", "agent_instructions:update", "skill_config:update"] as const) {
      const refusal = await access.decidePrimaryAgentControl({ actor: { type: "agent", agentId, companyId, runId,
        source: "agent_jwt", onBehalfOfUserId: sender }, action, companyId, agentId: peer });
      expect.soft(refusal?.reason ?? null, action).toBe(role === "member" ? "deny_primary_agent_owner" : null);
    }
  });

  it.each([true, false])("self changes keep the person's primary check and existing explicit skill grant (owner=%s)", async owns => {
    const { companyId, agentId, runId, sender, person, responseFor } = await conversation("member", "open", owns);
    const { db } = server;
    // Same agent, same run's bound person and permissions. Only the primary binding differs.
    if (!owns) await db.update(userCompanyPreferences).set({ primaryAgentId: agentId }).where(and(
      eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.userId, person)));
    await db.insert(companyMemberships).values({ companyId, principalType: "agent", principalId: agentId,
      status: "active", membershipRole: "member" }).onConflictDoNothing();
    for (const [principalType, principalId] of [["agent", agentId], ["user", sender]] as const) {
      await db.insert(principalPermissionGrants).values(["agents:configure", "skills:create"].map(permissionKey =>
        ({ companyId, principalType, principalId, permissionKey }))).onConflictDoNothing();
    }
    for (const action of ["agent_config:update", "agent_instructions:update", "skill_config:update"] as const) {
      const decision = await authorizationService(db).decide({
        actor: { type: "agent", companyId, agentId, runId, source: "agent_jwt", onBehalfOfUserId: sender },
        action, resource: { type: "agent", companyId, agentId },
      });
      // A separate explicit agent skill grant does not require a duplicate person grant.
      const permitted = owns || action === "skill_config:update";
      expect.soft(decision.allowed, action).toBe(permitted);
      if (!permitted) expect.soft(decision.reason, action).toBe("deny_primary_agent_owner");
    }
    const response = await responseFor(`/agents/${agentId}`, {
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false, intervalSec: 600 } },
    }, "PATCH");
    expect(response.status, "self runtime settings").toBe(owns ? 200 : 403);
    const title = `Self assignment ${randomUUID()}`;
    const assigned = await responseFor(`/companies/${companyId}/issues`, { title, assigneeAgentId: agentId, status: "todo" });
    expect.soft(assigned.status, "self assignment").toBe(owns ? 201 : 403);
    const rows = await db.select({ assignee: issues.assigneeAgentId }).from(issues)
      .where(and(eq(issues.companyId, companyId), eq(issues.title, title)));
    expect(rows).toEqual(owns ? [{ assignee: agentId }] : []);
  });

  it.each(["wakeup", "heartbeat/invoke"])("returns only the receipt for an admitted peer resume via %s", async path => {
    const { companyId, peer, chat, responseFor } = await conversation("member", "open");
    const saved = randomUUID(), prior = randomUUID();
    const scope = { companyId, agentId: peer };
    await server.db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: true } } })
      .where(and(eq(agents.companyId, companyId), eq(agents.id, peer)));
    await server.db.insert(heartbeatRuns).values({ ...scope, id: prior, status: "succeeded", issueId: chat,
      invocationSource: "on_demand", sessionIdAfter: saved, finishedAt: new Date(), contextSnapshot: { issueId: chat } });
    await server.db.insert(agentTaskSessions).values({ ...scope, adapterType: "paperclip_runner", taskKey: chat,
      lastRunId: prior, sessionDisplayId: saved, sessionParamsJson: { sessionId: saved } });
    const response = await responseFor(`/agents/${peer}/${path}`, { source: "on_demand", payload: { resumeFromRunId: prior } });
    expect(response.status).toBe(202);
    const receipt = await response.json() as { id: string; status: string };
    const [run] = await server.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      eq(heartbeatRuns.agentId, peer), eq(heartbeatRuns.id, receipt.id)));
    expect(run?.contextSnapshot?.resumeSessionParams).toMatchObject({ sessionId: saved });
    expect(shouldResetTaskSessionForWake(run?.contextSnapshot)).toBe(false);
    expect(await server.db.select({ lastRunId: agentTaskSessions.lastRunId, session: agentTaskSessions.sessionDisplayId })
      .from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, companyId), eq(agentTaskSessions.agentId, peer),
        eq(agentTaskSessions.taskKey, chat)))).toEqual([{ lastRunId: prior, session: saved }]);
    expect(receipt.status).toBe("queued");
    expect(Object.keys(receipt).sort()).toEqual(["delivery", "id", "status"]);
  });

  it.each(["wakeup", "heartbeat/invoke"])("distinguishes a saved peer wake from an actual skip via %s", async path => {
    const { companyId, peer, chat, responseFor } = await conversation("member", "open");
    const { db } = server;
    await db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: true } } })
      .where(and(eq(agents.companyId, companyId), eq(agents.id, peer)));
    const wake = async () => {
      const response = await responseFor(`/agents/${peer}/${path}`, { source: "on_demand", payload: { issueId: chat } });
      expect(response.status).toBe(202);
      return response.json();
    };
    const saved = () => db.select({ status: agentWakeupRequests.status, runId: agentWakeupRequests.runId })
      .from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, peer)));
    const onlyStarts = expect.stringMatching(/only starts the agent.*write on the task/i);
    await db.update(issues).set({ status: "in_review", conversationState: "waiting" }).where(eq(issues.id, chat));
    expect.soft(await wake()).toEqual({ status: "skipped", reason: expect.stringMatching(/conversation_waiting|heartbeat.not_admitted/),
      delivery: expect.objectContaining({ woken: false }) });
    expect(await saved()).toHaveLength(0);
    await db.update(issues).set({ status: "in_progress", conversationState: "active" }).where(eq(issues.id, chat));
    expect(await wake()).toEqual({ id: expect.any(String), status: "queued", delivery: expect.objectContaining({ reason: "queued", message: onlyStarts }) });
    const second = await wake();
    expect(await saved()).toContainEqual({ status: "deferred_issue_execution", runId: null });
    expect(second).toEqual({ status: "skipped", reason: "heartbeat.deferred_issue_execution", deferred: true,
      delivery: expect.objectContaining({ reason: "deferred", message: onlyStarts }) });
  });

  it.each(["wakeup", "heartbeat/invoke"])("does not promise a saved peer wake for a recovery diagnostic via %s", async path => {
    const { companyId, peer, chat, responseFor } = await conversation("member", "open");
    const { db } = server;
    await db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: true } } }).where(eq(agents.id, peer));
    await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, chat));
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: peer, issueId: chat,
      status: "failed", invocationSource: "on_demand", finishedAt: new Date() });
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: chat, kind: "active_run_watchdog",
      cause: "native_continuation_requires_reconciliation", fingerprint: `native:${runId}`, status: "active",
      ownerType: "system", attemptCount: 1, nextAction: "Confirm the prior run", evidence: { runId } });
    const response = await responseFor(`/agents/${peer}/${path}`, { source: "on_demand", payload: { issueId: chat } });
    expect(response.status).toBe(202);
    const rows = await db.select({ status: agentWakeupRequests.status, reason: agentWakeupRequests.reason,
      finishedAt: agentWakeupRequests.finishedAt, runId: agentWakeupRequests.runId }).from(agentWakeupRequests)
      .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, peer)));
    expect(rows).toEqual([{ status: "skipped", reason: "execution_reconciliation_required", finishedAt: expect.any(Date), runId: null }]);
    expect(await response.json()).toEqual({ status: "skipped", reason: expect.stringMatching(/reconciliation|heartbeat.not_admitted/),
      delivery: expect.objectContaining({ woken: false, message: expect.stringMatching(/not delivered/i) }) });
  });

  it("keeps the original self wake response", async () => {
    const { companyId, agentId, responseFor, assigned } = await conversation("member", "open");
    await server.db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: true } } })
      .where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)));
    const skipped = await responseFor(`/agents/${agentId}/wakeup`, { source: "on_demand" });
    expect(await skipped.json()).toMatchObject({ status: "skipped", reason: "task_required", message: expect.any(String) });
    const response = await responseFor(`/agents/${agentId}/wakeup`, { source: "on_demand", payload: { issueId: assigned } });
    expect(response.status).toBe(202);
    expect(await response.json()).toMatchObject({ id: expect.any(String), agentId, companyId, contextSnapshot: expect.any(Object) });
  });

  it.each(["self", "board"] as const)("keeps the full %s invoke response", async origin => {
    const { companyId, agentId, sender, assigned, responseFor } = await conversation("owner", "open");
    await server.db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: true } } })
      .where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)));
    const path = `/agents/${agentId}/heartbeat/invoke`;
    const body = { payload: { issueId: assigned } };
    const response = origin === "self" ? await responseFor(path, body)
      : await fetch(`${server.apiUrl}/api${path}`, { method: "POST", body: JSON.stringify(body),
          headers: { "Content-Type": "application/json", Cookie: await server.humanSession(sender), Origin: server.apiUrl } });
    expect(response.status).toBe(202);
    const receipt = await response.json() as { id: string };
    const [row] = await server.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.id, receipt.id)));
    const { logSpanIndex: _index, logExcerptRef: _excerpt, ...expected } = row!;
    expect(receipt).toEqual(JSON.parse(JSON.stringify(expected)));
  });

  it("does not send a restricted source task's content to the peer chat", async () => {
    const { companyId, sourceId, chat, call } = await conversation("owner", "open");
    await server.db.update(issues).set({ visibility: "private", privacyRootIssueId: sourceId }).where(and(
      eq(issues.companyId, companyId), eq(issues.id, sourceId)));
    expect(await call(`/issues/${chat}/comments`, { body: "Restricted source" })).toBe(403);
  });

  it("keeps scheduled chat activity within the current target audience", async () => {
    const { companyId, agentId, chat, responseFor } = await conversation("owner", "private");
    const { db } = server;
    const reader = randomUUID();
    await db.insert(authUsers).values({ id: reader, name: "Reader", email: `${reader}@example.invalid`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: reader,
      membershipRole: "member", status: "active" });
    const cookie = await server.humanSession(reader);
    const read = (path: string) => fetch(`${server.apiUrl}/api${path}`, { headers: { Cookie: cookie, Origin: server.apiUrl } });
    const feed = `/companies/${companyId}/activity`;
    const visibleCount = async () => {
      const list = await read(`${feed}?agentId=${agentId}`);
      const summary = await read(`/agents/${agentId}/activity-summary?since=2000-01-01T00:00:00Z`);
      expect(list.status).toBe(200);
      expect(summary.status).toBe(200);
      const { count, capped } = await summary.json() as { count: number; capped: boolean };
      expect(capped).toBe(false);
      expect.soft(count).toBe((await list.json() as unknown[]).length);
      return count;
    };
    const before = await visibleCount();
    const made = await responseFor(`/companies/${companyId}/schedules`, { target: chat, message: "Private reminder", in: "1h" });
    expect(made.status).toBe(201);
    const { id } = await made.json() as { id: string };
    expect.soft(await visibleCount()).toBe(before);
    const includesSchedule = async (response: globalThis.Response) => {
      expect(response.status).toBe(200);
      const rows = await response.json() as Array<{ entityId: string }>;
      return rows.some(row => row.entityId === id);
    };
    expect((await read(`/issues/${chat}`)).status).toBe(404);
    for (const path of [feed, `${feed}?entityType=scheduled_board_post&entityId=${id}`]) {
      expect.soft(await includesSchedule(await read(path)), "unrelated reader").toBe(false);
      expect(await includesSchedule(await responseFor(path)), "authorized author").toBe(true);
    }
    // The feed follows the target's live audience, not a snapshot of who could read it at creation.
    await db.update(issues).set({ visibility: "open", privacyRootIssueId: null }).where(eq(issues.id, chat));
    expect(await includesSchedule(await read(feed))).toBe(true);
    expect(await visibleCount()).toBe(before + 1);
  });

  it.each(["active", "worker", "terminated", "restricted"])("scheduled peer post from a %s author", async state => {
    const { companyId, agentId, chat, runId, sourceId, responseFor } = await conversation("member", "open", state !== "worker");
    const { db } = server;
    if (state === "terminated") await db.update(agents).set({ status: "terminated" }).where(eq(agents.id, agentId));
    if (state === "restricted") await db.update(issues).set({ visibility: "private", privacyRootIssueId: sourceId }).where(eq(issues.id, sourceId));
    const message = "Scheduled reminder";
    const res = await responseFor(`/companies/${companyId}/schedules`, { target: chat, message, in: "1h" });
    const [saved] = await db.select().from(scheduledBoardPosts).where(eq(scheduledBoardPosts.issueId, chat));
    if (state !== "active") {
      expect(state === "terminated" ? [401, 403] : [403]).toContain(res.status);
      expect(saved).toBeUndefined();
      return;
    }
    expect(res.status).toBe(201);
    expect(saved).toMatchObject({ authorAgentId: agentId, authorUserId: null });
    const [created] = await db.select().from(activityLog).where(and(eq(activityLog.entityId, saved!.id), eq(activityLog.action, "schedule.created")));
    expect(created).toMatchObject({ actorType: "agent", actorId: agentId, runId });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    await deliverSchedule(saved!.id);
    const comments = await db.select().from(issueComments).where(and(eq(issueComments.issueId, chat), eq(issueComments.body, message)));
    expect(comments).toMatchObject([{ authorType: "agent", authorAgentId: agentId, authorUserId: null }]);
  });

  it.each(["active", "different person", "no run", "restricted", "terminated after creation"])(
    "worker reminder into its person's primary chat: %s", async state => {
      const { companyId, agentId, peer, chat, person, sender, sourceId, runId, responseFor } = await conversation("member", "open", false);
      const { db } = server;
      if (state !== "different person") {
        await db.update(userCompanyPreferences).set({ userId: sender }).where(and(
          eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.userId, person)));
        await db.update(issues).set({ conversationUserId: sender, responsibleUserId: sender }).where(eq(issues.id, chat));
      }
      if (state === "restricted") await db.update(issues).set({ visibility: "private", privacyRootIssueId: sourceId }).where(eq(issues.id, sourceId));
      const path = `/companies/${companyId}/schedules`;
      const input = { target: chat, message: "Requested reminder", in: "1h" };
      let response: Response;
      if (state === "no run") {
        const key = `pcp_${randomUUID()}`;
        await db.insert(agentApiKeys).values({ companyId, agentId, name: "Worker", responsibleUserId: sender,
          scopeConfig: { kind: "standard" }, keyHash: createHash("sha256").update(key).digest("hex") });
        response = await fetch(`${server.apiUrl}/api${path}`, { method: "POST", body: JSON.stringify(input),
          headers: { "Content-Type": "application/json", Authorization: `Bearer ${key}` } });
      } else response = await responseFor(path, input);
      const [saved] = await db.select().from(scheduledBoardPosts).where(eq(scheduledBoardPosts.issueId, chat));
      if (state !== "active" && state !== "terminated after creation") {
        expect(response.status).toBe(403);
        expect(saved).toBeUndefined();
        return;
      }
      expect(response.status).toBe(201);
      expect(saved).toMatchObject({ authorAgentId: agentId, authorUserId: null });
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      if (state === "terminated after creation") await db.update(agents).set({ status: "terminated" }).where(eq(agents.id, agentId));
      await deliverSchedule(saved!.id);
      const comments = await db.select().from(issueComments).where(and(eq(issueComments.issueId, chat), eq(issueComments.body, input.message)));
      if (state === "active") expect(comments).toMatchObject([{ authorType: "agent", authorAgentId: agentId, authorUserId: null }]);
      else expect(comments).toHaveLength(0);
    });

  async function deliverSchedule(id: string) {
    const { db } = server;
    await db.update(scheduledBoardPosts).set({ nextRunAt: new Date(0) }).where(eq(scheduledBoardPosts.id, id));
    await createScheduledBoardPostsWorker(db, { onWakeAssignee: async () => undefined }).runDueScheduledPosts();
    // Read after the transaction which claimed the occurrence, even if the server worker won it.
    await db.select({ id: scheduledBoardPosts.id }).from(scheduledBoardPosts).where(eq(scheduledBoardPosts.id, id)).for("share");
  }

  it.each(["current", "missing", "no run", "plugin", "duplicate", "wrong author", "unbound", "recipient changed", "both changed", "new primary", "terminated"])(
    "scheduled peer delivery requires current contact and one creation record: %s", async state => {
      const { companyId, agentId, peer, chat, runId } = await conversation("member", "open");
      const { db } = server;
      const [post] = await db.insert(scheduledBoardPosts).values({ companyId, issueId: chat, target: chat,
        authorAgentId: agentId, message: "Scheduled reminder", status: "scheduled", nextRunAt: new Date(Date.now() + 3600000) }).returning();
      const created = { companyId, actorType: "agent", actorId: agentId, agentId, runId: state === "no run" ? null : runId, action: "schedule.created",
        entityType: "scheduled_board_post", entityId: post!.id };
      if (state !== "missing") await db.insert(activityLog).values({ ...created,
        actorType: state === "plugin" ? "plugin" : "agent", actorId: state === "wrong author" ? peer : agentId });
      if (state === "duplicate") await db.insert(activityLog).values(created);
      if (state === "unbound" || state === "both changed") await db.update(userCompanyPreferences).set({ primaryAgentId: null })
        .where(and(eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.primaryAgentId, agentId)));
      if (state === "recipient changed" || state === "both changed") await db.update(userCompanyPreferences).set({ primaryAgentId: null })
        .where(and(eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.primaryAgentId, peer)));
      if (state === "new primary") {
        const replacement = randomUUID();
        await db.insert(agents).values({ id: replacement, companyId, name: "Replacement", adapterType: "paperclip_runner" });
        await db.update(userCompanyPreferences).set({ primaryAgentId: replacement })
          .where(and(eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.primaryAgentId, peer)));
      }
      if (state === "terminated") await db.update(agents).set({ status: "terminated" }).where(eq(agents.id, agentId));
      await deliverSchedule(post!.id);
      const comments = await db.select({ agent: issueComments.authorAgentId }).from(issueComments).where(eq(issueComments.issueId, chat));
      const refusals = await db.select({ details: activityLog.details }).from(activityLog)
        .where(and(eq(activityLog.entityId, post!.id), eq(activityLog.action, "schedule.occurrence_refused")));
      expect(comments).toEqual(state === "current" ? [{ agent: agentId }] : []);
      expect(refusals.map(r => r.details)).toEqual(state === "current" ? [] : [{ reason: state === "terminated" ? "author_access_lost" : "conversation_write_refused" }]);
    });

  it("does not extend company scope or open user secrets", async () => {
    const { companyId, foreignCompanyId, call } = await conversation("owner", "private");
    const otherAgent = randomUUID(), foreign = randomUUID();
    await server.db.insert(agents).values({ companyId: foreignCompanyId, id: otherAgent, name: "Other company", status: "idle" });
    await server.db.insert(issues).values({ id: foreign, companyId: foreignCompanyId, title: "Separate company" });
    expect([403, 404]).toContain(await call(`/companies/${companyId}/me/user-secrets`));
    for (const read of ["task-sessions", "runtime-state"]) {
      expect([403, 404]).toContain(await call(`/agents/${otherAgent}/${read}`));
    }
    expect([403, 404]).toContain(await call(`/agents/${otherAgent}/wakeup`, { source: "on_demand" }));
    expect([403, 404]).toContain(await call(`/agents/${otherAgent}/pause`, {}));
    expect([403, 404]).toContain(await call(`/issues/${foreign}`));
    expect([403, 404]).toContain(await call(`/issues/${foreign}/comments`, { body: "Not a peer message" }));
    expect([403, 404]).toContain(await call(`/issues/${foreign}/access-grants`));
  });

  it("does not use owner-primary visibility to delete another person's private task or project", async () => {
    const { companyId, person, responseFor } = await conversation("owner", "open");
    const { db } = server;
    const project = randomUUID(), task = randomUUID();
    await db.insert(projects).values({ id: project, companyId, name: "Private project", visibility: "private", privacyOwnerUserId: person });
    await db.insert(issues).values({ id: task, companyId, title: "Private task", visibility: "private",
      privacyRootIssueId: task, responsibleUserId: person });
    // Roll back even on a regression: reaching either foreign key is not an authorization refusal.
    await db.execute(sql`create table test_keep_private_rows (
      task uuid references issues(id) on delete restrict, project uuid references projects(id) on delete restrict)`);
    await db.execute(sql`insert into test_keep_private_rows values (${task}, ${project})`);
    for (const path of [`/issues/${task}`, `/projects/${project}`]) {
      expect((await responseFor(path)).status, `read ${path}`).toBe(200);
      expect.soft((await responseFor(path, undefined, "DELETE")).status, `delete ${path}`).toBe(404);
    }
  });

  it.each([
    ["deletion", "route"], ["deletion", "store"], ["rename", "route"], ["rename", "store"],
  ])("peer instructions do not authorize file %s via the %s", async (operation, via) => {
    const { companyId, agentId, peer, person, runId, sender, responseFor } = await conversation("owner", "open");
    const { db } = server;
    await db.insert(instanceUserRoles).values({ userId: person, role: "instance_admin" });
    const file = `/agents/${peer}/instructions-bundle/file`;
    const path = "notes/kept.md", content = randomUUID();
    const renameTo = "notes/moved.md";
    const readNote = (name = path) => agentFileStore(db).read(companyId, peer, name, { type: "board", source: "session", userId: person });
    // The same peer can still save instructions and write a non-entry file.
    expect((await responseFor(file, { path: "AGENTS.md", content: "Instructions", baseRevisionId: null }, "PUT")).status).toBe(200);
    const initial = randomUUID();
    expect((await responseFor(file, { path, content: initial, baseHash: null }, "PUT")).status).toBe(200);
    const initialHash = createHash("sha256").update(initial).digest("hex");
    expect((await responseFor(file, { path, content, baseHash: initialHash }, "PUT")).status).toBe(200);
    expect(await readNote()).toEqual(Buffer.from(content));
    const query = `?path=${encodeURIComponent(path)}`;
    const baseHash = createHash("sha256").update(content).digest("hex");
    const remove = () => operation === "rename"
      ? responseFor(file, { path, renameTo, content, baseHash }, "PUT")
      : responseFor(`${file}${query}&baseHash=${baseHash}`, undefined, "DELETE");
    expect((await responseFor(file + query)).status).toBe(200);
    if (via === "route") {
      expect.soft((await remove()).status).toBe(403);
    } else {
      const actor = { type: "agent" as const, source: "agent_jwt" as const, companyId, agentId, runId, onBehalfOfUserId: sender };
      const note = { companyId, agentId: peer, path, baseHash };
      const change = operation === "rename"
        ? agentFileStore(db).rename({ ...note, renameTo, bytes: Buffer.from(content) }, actor)
        : agentFileStore(db).write({ ...note, bytes: null }, actor);
      await expect.soft(change).rejects.toMatchObject({ status: 403 });
    }
    expect.soft(await readNote(renameTo)).toBeNull();
    expect(await readNote()).toEqual(Buffer.from(content));

    // The target's own person with ordinary configure grants can still remove the file.
    await db.update(userCompanyPreferences).set({ primaryAgentId: null }).where(and(
      eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.userId, person)));
    await db.update(userCompanyPreferences).set({ primaryAgentId: peer }).where(and(
      eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.userId, sender)));
    await db.insert(companyMemberships).values({ companyId, principalType: "agent", principalId: agentId,
      status: "active", membershipRole: "member" }).onConflictDoNothing();
    for (const [principalType, principalId] of [["agent", agentId], ["user", sender]] as const) {
      await db.insert(principalPermissionGrants).values({ companyId, principalType, principalId,
        permissionKey: "agents:configure" }).onConflictDoNothing();
    }
    expect((await remove()).status).toBe(200);
    expect(await readNote()).toBeNull();
    if (operation === "rename") expect(await readNote(renameTo)).toEqual(Buffer.from(content));
  });

  const authorityCases = [
    ["owner", true, true], ["instance_admin", true, true], ["member", true, false], ["owner", false, false],
  ] as const;
  it("partitions compact issue reads by current primary binding and its generation", async () => {
    const { companyId, agentId, sender, person, responseFor } = await conversation("owner", "open");
    const { db } = server;
    const task = randomUUID(), title = randomUUID(), description = randomUUID();
    await db.insert(issues).values({ companyId, id: task, title, description, visibility: "private",
      privacyRootIssueId: task, responsibleUserId: person, status: "todo" });
    const list = async (visible: boolean) => {
      const response = await responseFor(`/companies/${companyId}/issues?view=compact&limit=20`);
      expect(response.status).toBe(200);
      const text = await response.text();
      expect.soft(text.includes(task)).toBe(visible);
      expect.soft(text.includes(title)).toBe(visible);
      if (!visible) expect.soft(text).not.toContain(description);
      return response.headers.get("x-paperclip-request-cache");
    };
    const bind = (primaryAgentId: string | null) => db.update(userCompanyPreferences).set({ primaryAgentId, updatedAt: new Date() })
      .where(and(eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.userId, sender)));
    expect(await list(true)).toBe("miss");
    expect(await list(true)).toBe("hit");
    await bind(null);
    expect.soft(await list(false)).toBe("miss");
    await bind(agentId);
    expect.soft(await list(true)).toBe("miss");
    expect(await list(true)).toBe("hit");
  });

  it.each(authorityCases)("%s, primary=%s: private work, dashboard, run contents and access management", async (role, primary, allowed) => {
    const { companyId, person, peer, chat, responseFor, agentId, runId: actorRunId, sender } = await conversation(role, "dashboard", primary);
    const { db } = server;
    const projectId = randomUUID(), personal = randomUUID(), task = randomUUID(), runId = randomUUID();
    const marker = randomUUID(), secret = randomUUID();
    await db.insert(projects).values({ id: projectId, companyId, name: "Personal context", visibility: "private",
      personalOwnerUserId: person, privacyOwnerUserId: person });
    await db.insert(issues).values([
      { id: personal, companyId, projectId, title: "Personal context", visibility: "private", privacyRootIssueId: personal, responsibleUserId: person },
      { id: task, companyId, title: "Private task", visibility: "private", privacyRootIssueId: task, responsibleUserId: person },
    ]);
    // A list, a single-row decision and a batched authorization must see the same audience.
    const actor = { type: "agent" as const, source: "agent_jwt" as const, agentId, companyId, runId: actorRunId, onBehalfOfUserId: sender };
    const [row] = await db.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, task)));
    expect.soft(await canActorReadIssuePrivacy(db, actor, row!), "single task").toBe(allowed);
    expect.soft(await canActorReadProjectPrivacy(db, actor, { id: projectId, companyId, visibility: "private" }), "single project").toBe(allowed);
    const visibleTasks = await db.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, companyId),
      await issueReadSqlCondition(db, actor)));
    for (const id of [personal, task, chat]) expect.soft(visibleTasks.some(r => r.id === id), "task list").toBe(allowed);
    const visibleProjects = await db.select({ id: projects.id }).from(projects).where(and(eq(projects.companyId, companyId),
      eq(projects.id, projectId), await projectReadSqlCondition(db, actor)));
    expect.soft(visibleProjects.length, "project list").toBe(allowed ? 1 : 0);
    const batch = await authorizationService(db).decideReads(actor, [
      { type: "issue", companyId, issueId: task }, { type: "issue", companyId, issueId: chat }, { type: "project", companyId, projectId },
    ]);
    expect.soft(batch.map(r => r.allowed), "batch").toEqual([allowed, allowed, allowed]);
    const log = getRunLogStore();
    const handle = await log.begin({ companyId, agentId: peer, runId, newRun: true });
    await log.append(handle, { stream: "stdout", chunk: marker, ts: new Date().toISOString() });
    await log.finalize(handle);
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: peer, issueId: task, nativeIssueId: task,
      status: "succeeded", runtimeMode: "native", invocationSource: "on_demand", contextSnapshot: { issueId: task },
      logStore: handle.store, logRef: handle.logRef });
    await db.insert(heartbeatRunEvents).values({ runId, companyId, agentId: peer, eventType: "turn.started", seq: 1,
      payload: { marker, apiKey: secret } });
    for (const path of [`/issues/${task}`, `/issues/${chat}`, `/projects/${projectId}`, `/issues/${personal}`,
      `/issues/${task}/documents`, `/issues/${task}/access-grants`, `/heartbeat-runs/${runId}/events`, `/heartbeat-runs/${runId}/log`]) {
      const res = await responseFor(path);
      expect.soft(allowed ? [200] : [403, 404], path).toContain(res.status);
      const text = await res.text();
      if (path.startsWith("/heartbeat-runs/")) expect.soft(text.includes(marker), path).toBe(allowed);
      expect.soft(text.includes(secret), "protected values stay masked").toBe(false);
    }
    const comment = await responseFor(`/issues/${personal}/comments`, { body: "A project note" });
    expect.soft(allowed ? [201] : [403, 404], "personal project comment").toContain(comment.status);
    const grant = await responseFor(`/issues/${task}/access-grants`, { subjectType: "agent", subjectId: peer });
    expect.soft(allowed ? [201] : [403, 404], "access grant").toContain(grant.status);
    if (grant.status === 201) {
      const saved = await grant.json() as { id: string; grantedByAgentId: string };
      expect(saved.grantedByAgentId).toBe(agentId);
      expect((await responseFor(`/issues/${task}/access-grants/${saved.id}/revoke`, {})).status).toBe(200);
    }
    if (allowed) {
      // Managing access to private work is not authority to publish it or detach it from its project.
      for (const id of [personal, task]) {
        const result = await responseFor(`/issues/${id}`, { visibility: "open" }, "PATCH");
        expect.soft(result.status, "publishing requires ordinary authority").toBe(403);
        await result.body?.cancel();
        const [kept] = await db.select({ visibility: issues.visibility, projectId: issues.projectId })
          .from(issues).where(eq(issues.id, id));
        expect.soft(kept).toEqual({ visibility: "private", projectId: id === personal ? projectId : null });
      }
      // Losing the primary selection revokes the new reach on the very next request, even in this same run.
      await db.update(userCompanyPreferences).set({ primaryAgentId: null }).where(and(
        eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.userId, sender)));
      for (const path of [`/issues/${task}`, `/issues/${chat}`, `/heartbeat-runs/${runId}/events`, `/projects/${projectId}`]) {
        expect([403, 404], path).toContain((await responseFor(path)).status);
      }
    }
  });

  it.each(["target owner", "unattended", "different person"])("keeps ordinary configure grants separate from peer authority: %s", async origin => {
    const { companyId, agentId, sender, peer, person, responseFor } = await conversation(
      origin === "unattended" ? "unattended" : "member", "open", false);
    const { db } = server;
    // The acting agent is an owner's primary regardless of whose task it runs.
    const owner = randomUUID();
    await db.insert(authUsers).values({ id: owner, name: "Owner", email: `${owner}@example.invalid`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: owner,
      status: "active", membershipRole: "owner" });
    await db.insert(userCompanyPreferences).values({ companyId, userId: owner, primaryAgentId: agentId, primaryAgentInitialized: true });
    if (origin === "target owner") await db.update(userCompanyPreferences).set({ userId: sender }).where(and(
      eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.userId, person)));
    await db.insert(companyMemberships).values({ companyId, principalType: "agent", principalId: agentId,
      status: "active", membershipRole: "member" }).onConflictDoNothing();
    const grant = (principalType: "agent" | "user", principalId: string) => db.insert(principalPermissionGrants)
      .values({ companyId, principalType, principalId, permissionKey: "agents:configure" }).onConflictDoNothing();
    const path = `/agents/${peer}`;
    const patch = () => responseFor(path, { runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false, intervalSec: 300 } } }, "PATCH");
    expect((await patch()).status, "no grants").toBe(403);
    await grant("agent", agentId);
    if (sender) {
      expect((await patch()).status, "no responsible user grant").toBe(403);
      await grant("user", sender);
    }
    const allowed = origin !== "different person";
    // A stale environment and a missing revision exercise authorization without a provider call or rollback.
    expect.soft((await responseFor(`${path}/qualify-runner`, { expectedEnvironmentId: randomUUID() })).status).toBe(allowed ? 409 : 403);
    expect.soft((await responseFor(`${path}/config-revisions/${randomUUID()}/rollback`, {})).status).toBe(allowed ? 404 : 403);
    expect.soft((await patch()).status).toBe(allowed ? 200 : 403);
    const [saved] = await db.select({ config: agents.runtimeConfig }).from(agents).where(and(
      eq(agents.companyId, companyId), eq(agents.id, peer)));
    expect.soft((saved?.config?.heartbeat as { intervalSec?: number })?.intervalSec).toBe(allowed ? 300 : undefined);
    expect.soft((await responseFor(path, { adapterConfig: { model: "gpt-5.4" } }, "PATCH")).status).toBe(allowed ? 200 : 403);
  });

  it.each(["owner", "member"] as const)("keeps a %s's peer resume separate from ordinary grant scope", async role => {
    const { companyId, agentId, runId, sender, peer, responseFor } = await conversation(role, "open");
    const { db } = server;
    const actor = { type: "agent" as const, source: "agent_jwt" as const, companyId, agentId, runId, onBehalfOfUserId: sender };
    const ordinary = await authorizationService(db).decide({ actor, action: "agent_config:update",
      resource: { type: "agent", companyId, agentId: peer }, scope: { requiresChangeGrant: true, primaryPeerOperation: "resume" } });
    expect.soft(ordinary.allowed, "ordinary grant scope is not resume authority").toBe(false);
    const patch = await responseFor(`/agents/${peer}`, { runtimeConfig: { heartbeat: { enabled: true } }, primaryPeerIntent: "resume" }, "PATCH");
    expect.soft(patch.status, "client metadata cannot grant configuration rights").toBe(403);
    await patch.body?.cancel();
    const [saved] = await db.select().from(agents).where(eq(agents.id, peer));
    expect(saved?.runtimeConfig).toMatchObject({ heartbeat: { enabled: false } });
    const resume = await responseFor(`/agents/${peer}/resume`, {});
    expect(resume.status).toBe(role === "owner" ? 200 : 403);
    await resume.body?.cancel();
  });

  it("keeps role and hiring permissions separate from a peer's title edits", async () => {
    const { companyId, peer, responseFor } = await conversation("owner", "open");
    const { db } = server;
    const target = and(eq(agents.companyId, companyId), eq(agents.id, peer));
    await db.update(agents).set({ role: "engineer", permissions: { canCreateAgents: false } }).where(target);
    const patch = async (body: object) => {
      const response = await responseFor(`/agents/${peer}`, body, "PATCH");
      await response.body?.cancel();
      return response.status;
    };
    expect(await patch({ title: "Engineering" })).toBe(200);
    expect.soft(await patch({ role: "ceo" })).toBe(403);
    expect.soft(await patch({ role: "pm", title: "Management" })).toBe(403);
    const [saved] = await db.select().from(agents).where(target);
    expect(saved).toMatchObject({ role: "engineer", title: "Engineering", permissions: { canCreateAgents: false } });
  });

  it.each([false, true])("protects a peer's model, runner and adapter (configure grant=%s)", async granted => {
    const { companyId, peer, chat, responseFor, sender, agentId } = await conversation("owner", "open");
    const { db } = server;
    if (granted) {
      await db.insert(companyMemberships).values({ companyId, principalType: "agent", principalId: agentId,
        status: "active", membershipRole: "member" }).onConflictDoNothing();
      for (const [principalType, principalId] of [["agent", agentId], ["user", sender]] as const) {
        await db.insert(principalPermissionGrants).values({ companyId, principalType, principalId,
          permissionKey: "agents:configure" }).onConflictDoNothing();
      }
    }
    const session = randomUUID(), revision = randomUUID();
    await db.insert(agentConfigRevisions).values({ companyId, agentId: peer, id: revision, beforeConfig: {},
      afterConfig: { adapterType: "paperclip_runner", adapterConfig: { model: "gpt-5.4" } } });
    await db.insert(agentTaskSessions).values({ id: session, companyId, agentId: peer, taskKey: chat,
      adapterType: "paperclip_runner", sessionDisplayId: randomUUID() });
    await db.execute(sql`create table if not exists test_keep_session (saved uuid references agent_task_sessions(id) on delete restrict)`);
    await db.execute(sql`insert into test_keep_session values (${session})`);
    for (const patch of [
      { adapterConfig: { model: "gpt-5.4" } },
      { title: "Profile plus model", adapterConfig: { model: "gpt-5.4" } },
      { adapterType: "process" },
      { runner: "paperclip" },
      { runtimeConfig: { heartbeat: { enabled: false } } },
    ]) {
      const response = await responseFor(`/agents/${peer}`, patch, "PATCH");
      expect.soft(response.status, JSON.stringify(patch)).toBe(403);
    }
    expect.soft((await responseFor(`/agents/${peer}/config-revisions/${revision}/rollback`, {})).status, "rollback").toBe(403);
    expect(await db.select({ id: agentTaskSessions.id }).from(agentTaskSessions)
      .where(and(eq(agentTaskSessions.companyId, companyId), eq(agentTaskSessions.agentId, peer)))).toEqual([{ id: session }]);
  });

  it.each([false, true])("preserves a model and session saved between peer bundle projection and configuration commit (rollback=%s)", async rollback => {
    const { companyId, peer, chat, responseFor } = await conversation("owner", "open");
    const { db } = server;
    const target = and(eq(agents.companyId, companyId), eq(agents.id, peer));
    const patch = () => responseFor(`/agents/${peer}/instructions-bundle`, { mode: "managed" }, "PATCH");
    const session = randomUUID();
    const initial = { provider: "pi_rpc", model: "fixture/initial" };
    const winning = rollback ? initial : { ...initial, model: "fixture/current" };
    await db.update(agents).set({ adapterConfig: initial }).where(target);
    const waiter = async (pid: number) => {
      const [row] = await db.execute(sql`select pid from pg_stat_activity where ${pid} = any(pg_blocking_pids(pid))`);
      return Number(row?.pid ?? 0);
    };
    let request!: Promise<Response>, change!: Promise<unknown>;
    await db.transaction(async tx => {
      // Queue the model save immediately behind the bundle's projection lock. Its
      // commit then precedes the separate configuration write, without a timer.
      // In the rollback case the route reads the initial committed config, the
      // projection sees the intervening one and the writer restores the initial one.
      if (rollback) await tx.update(agents).set({ adapterConfig: { ...initial, model: "fixture/intervening" } }).where(target);
      else await tx.select({ id: agents.id }).from(agents).where(target).for("update");
      const [holder] = await tx.execute(sql`select pg_backend_pid() as pid`);
      request = patch();
      let projectionPid = 0;
      await expect.poll(async () => (projectionPid = await waiter(Number(holder!.pid))), { timeout: 20_000 }).toBeGreaterThan(0);
      change = db.transaction(async writer => {
        await writer.update(agents).set({ adapterConfig: winning }).where(target);
        await writer.insert(agentTaskSessions).values({ id: session, companyId, agentId: peer, taskKey: chat,
          adapterType: "paperclip_runner", sessionDisplayId: randomUUID() });
      });
      await expect.poll(() => waiter(projectionPid), { timeout: 20_000 }).toBeGreaterThan(0);
    });
    await change;
    const stale = await request;
    expect.soft(stale.status).toBe(409);
    await stale.body?.cancel();
    const fresh = await patch();
    expect.soft(fresh.status).toBe(200);
    await fresh.body?.cancel();
    const [kept] = await db.select().from(agents).where(target);
    expect.soft(kept!.adapterConfig).toMatchObject(winning);
    expect(await db.select({ id: agentTaskSessions.id }).from(agentTaskSessions)
      .where(and(eq(agentTaskSessions.companyId, companyId), eq(agentTaskSessions.agentId, peer)))).toEqual([{ id: session }]);
  }, 60_000);

  it("compares the same role defaults on a current peer bundle and skill save", async () => {
    const { companyId, peer, responseFor } = await conversation("owner", "open");
    await server.db.update(agents).set({ role: "ceo", permissions: { canCreateAgents: false } })
      .where(and(eq(agents.companyId, companyId), eq(agents.id, peer)));
    const bundle = await responseFor(`/agents/${peer}/instructions-bundle`, { mode: "managed" }, "PATCH");
    expect.soft(bundle.status).toBe(200);
    await bundle.body?.cancel();
    const skills = await responseFor(`/agents/${peer}/skills/sync`, { desiredSkills: [], mode: "replace" });
    expect(skills.status).toBe(200);
    await skills.body?.cancel();
  });

  it("does not replace a newer model or its session when peer skill sync was already in flight", async () => {
    const { companyId, peer, chat, responseFor } = await conversation("owner", "open");
    const { db } = server;
    const target = and(eq(agents.companyId, companyId), eq(agents.id, peer));
    const sync = () => responseFor(`/agents/${peer}/skills/sync`, { desiredSkills: [], mode: "replace" });
    const session = randomUUID();
    await db.update(agents).set({ adapterConfig: { provider: "pi_rpc", model: "fixture/first" } }).where(target);
    let inFlight!: Promise<Response>;
    await db.transaction(async tx => {
      // The writer holds the row while the sync reads the previous committed configuration.
      await tx.update(agents).set({ adapterConfig: { provider: "pi_rpc", model: "fixture/second" } }).where(target);
      const [holder] = await tx.execute(sql`select pg_backend_pid() as pid`);
      inFlight = sync();
      await expect.poll(async () => {
        const [waiting] = await tx.execute(sql`select exists (select 1 from pg_stat_activity
          where ${Number(holder!.pid)} = any(pg_blocking_pids(pid))) as blocked`);
        return waiting?.blocked;
      }, { timeout: 20_000 }).toBe(true);
      await tx.insert(agentTaskSessions).values({ id: session, companyId, agentId: peer, taskKey: chat,
        adapterType: "paperclip_runner", sessionDisplayId: randomUUID() });
    });
    const stale = await inFlight;
    expect.soft(stale.status).toBe(409);
    await stale.body?.cancel();
    const fresh = await sync();
    expect.soft(fresh.status).toBe(200);
    await fresh.body?.cancel();
    const [agent] = await db.select().from(agents).where(target);
    expect.soft(agent!.adapterConfig).toMatchObject({ provider: "pi_rpc", model: "fixture/second" });
    expect(await db.select({ id: agentTaskSessions.id }).from(agentTaskSessions)
      .where(and(eq(agentTaskSessions.companyId, companyId), eq(agentTaskSessions.agentId, peer)))).toEqual([{ id: session }]);
  }, 45_000);

  it.each([false, true])("keeps a legacy ACPX Codex peer on its provider with its session intact (configure grant=%s)", async granted => {
    const { companyId, peer, chat, responseFor, agentId, sender } = await conversation("owner", "open");
    const { db } = server;
    if (granted) {
      await db.insert(companyMemberships).values({ companyId, principalType: "agent", principalId: agentId,
        status: "active", membershipRole: "member" }).onConflictDoNothing();
      for (const [principalType, principalId] of [["agent", agentId], ["user", sender]] as const) {
        await db.insert(principalPermissionGrants).values({ companyId, principalType, principalId,
          permissionKey: "agents:configure" }).onConflictDoNothing();
      }
    }
    const session = randomUUID();
    await db.update(agents).set({ adapterConfig: { provider: "acpx", acpxAgent: "codex", model: "gpt-5.4" } })
      .where(and(eq(agents.companyId, companyId), eq(agents.id, peer)));
    await db.insert(agentTaskSessions).values({ id: session, companyId, agentId: peer, taskKey: chat,
      adapterType: "paperclip_runner", sessionDisplayId: randomUUID() });
    await db.execute(sql`create table if not exists test_keep_legacy_session (saved uuid references agent_task_sessions(id) on delete restrict)`);
    await db.execute(sql`insert into test_keep_legacy_session values (${session})`);
    for (const [method, path, body, expected] of [
      ["POST", "/skills/sync", { desiredSkills: [], mode: "replace" }, 403],
      ["PUT", "/instructions-bundle/file", { path: "AGENTS.md", content: "New instructions", baseRevisionId: null }, 403],
      ["PATCH", "", { title: "Test title" }, 200],
      ["POST", "/pause", {}, 200],
      ["POST", "/resume", {}, 200],
    ] as const) {
      const response = await responseFor(`/agents/${peer}${path}`, body, method);
      expect.soft(response.status, `${method} ${path}`).toBe(expected);
      await response.body?.cancel();
    }
    const [saved] = await db.select({ config: agents.adapterConfig }).from(agents).where(eq(agents.id, peer));
    expect(saved?.config).toMatchObject({ provider: "acpx", acpxAgent: "codex" });
    expect(await db.select({ id: agentTaskSessions.id }).from(agentTaskSessions).where(eq(agentTaskSessions.agentId, peer)))
      .toEqual([{ id: session }]);
  });

  it.each(authorityCases)("%s, primary=%s: manage a peer without becoming the board", async (role, primary, allowed) => {
    const { companyId, agentId, runId, peer, responseFor } = await conversation(role, "open", primary);
    const changes = [
      ["PATCH", "", { title: "Test title" }],
      ["PUT", "/instructions-bundle/file", { path: "AGENTS.md", content: "Test instructions", baseRevisionId: null }],
      ["POST", "/skills/sync", { desiredSkills: [], mode: "replace" }],
      ["POST", "/pause", {}],
      ["POST", "/resume", {}],
    ] as const;
    for (const [method, path, body] of changes) {
      const response = await responseFor(`/agents/${peer}${path}`, body, method);
      expect.soft(response.status, `${method} ${path}`).toBe(allowed ? 200 : 403);
      await response.body?.cancel();
    }
    const pauses = await server.db.select({ type: activityLog.actorType, id: activityLog.actorId,
      agentId: activityLog.agentId, runId: activityLog.runId }).from(activityLog).where(and(
        eq(activityLog.companyId, companyId), eq(activityLog.entityId, peer), eq(activityLog.action, "agent.paused")));
    expect(pauses).toEqual(allowed ? [{ type: "agent", id: agentId, agentId, runId }] : []);
    expect((await responseFor(`/agents/${peer}/runtime-state/reset-session`, {})).status).toBe(403);
  });
});
