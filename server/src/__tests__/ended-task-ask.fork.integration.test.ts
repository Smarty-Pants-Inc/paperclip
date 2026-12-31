// test-budget:allow-standalone-db: check the sender's actual Runner and HTTP receipts alongside persisted wakes.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agentMessages, agents, agentTaskSessions, agentWakeupRequests, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { registerServerAdapter, unregisterServerAdapter } from "../adapters/index.js";
import { heartbeatService } from "../services/heartbeat.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

describe("a peer asking for a second read", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  const secret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
  const reviewAdapter = "plan_review";
  const receivedSession = new Map<string, string | null>();
  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    server = await startRunnerApiTestServer({ humanSessions: true });
    registerServerAdapter({ type: reviewAdapter, supportsLocalAgentJwt: false,
      testEnvironment: async () => ({ adapterType: reviewAdapter, status: "pass", checks: [], testedAt: new Date().toISOString() }),
      execute: async ({ runId, runtime, context }) => {
        receivedSession.set(runId, runtime.sessionId);
        await server.db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, String(context.issueId)));
        return { exitCode: 0, signal: null, timedOut: false, sessionId: "plan-review" };
      } });
  }, 90_000);
  afterAll(async () => {
    try { await server?.close(); } finally {
      unregisterServerAdapter(reviewAdapter);
      if (secret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
      else process.env.PAPERCLIP_AGENT_JWT_SECRET = secret;
    }
  });

  it.each([
    ["done", false, "comment_on_task"], ["cancelled", false, "comment_on_task"],
    ["done", false, "call_api"], ["cancelled", false, "call_api"],
    ["in_progress", false, "comment_on_task"], ["done", true, "comment_on_task"],
    ["done", false, "board"], ["cancelled", false, "board"], ["cancelled", true, "board"],
  ] as const)("reports delivery on %s, resume=%s via %s", async (status, resume, sender) => {
    const { db } = server;
    const f = await server.fixture({ connectionScenario: "fresh" });
    const target = randomUUID(), taskId = randomUUID();
    const keepSession = resume && sender !== "board";
    await db.insert(agents).values({ id: target, companyId: f.companyId, name: "Reviewer", status: "active",
      adapterType: keepSession ? reviewAdapter : "process", adapterConfig: { command: "/usr/bin/true" } });
    await db.insert(issues).values({ id: taskId, companyId: f.companyId, assigneeAgentId: target, title: "Check plan",
      ...(keepSession ? { responsibleUserId: f.userId } : {}),
      status: keepSession ? "todo" : status, completedAt: !keepSession && status === "done" ? new Date() : null,
      cancelledAt: status === "cancelled" ? new Date() : null });
    if (keepSession) {
      // Let a real turn save its session and configuration. A display name alone cannot be resumed.
      const heartbeat = heartbeatService(db);
      const prior = await heartbeat.wakeup(target, { source: "on_demand", triggerDetail: "manual", reason: "manual",
        payload: { issueId: taskId }, contextSnapshot: { issueId: taskId } });
      expect(prior).not.toBeNull();
      await heartbeat.drainActiveRunExecutions();
      expect(await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.agentId, target)))
        .toMatchObject([{ taskKey: taskId, sessionParamsJson: { sessionId: "plan-review" }, lastRunId: prior!.id }]);
      expect((await db.select().from(issues).where(eq(issues.id, taskId)))[0]?.status).toBe("done");
    }
    const body = { body: "Can you check the revised plan and reply?", ...(resume ? { resume: true } : {}) };
    const send = async () => {
      if (sender !== "board") return f.authority.execute({ tool: sender, callId: randomUUID(), arguments: sender === "comment_on_task"
        ? { taskId, ...body } : { operationId: "POST /api/issues/{id}/comments", pathParams: { id: taskId }, body } });
      const cookie = await server.humanSession(f.userId!);
      const res = await fetch(`${server.apiUrl}/api/issues/${taskId}/comments`, { method: "POST",
        headers: { cookie, origin: server.apiUrl, "content-type": "application/json" }, body: JSON.stringify(body) });
      return { ok: res.ok, status: res.status, data: await res.json() };
    };
    const result = await send();
    const saved = (await db.select().from(issueComments).where(eq(issueComments.issueId, taskId))).find(c => c.body === body.body);
    expect(saved).toMatchObject(sender === "board" ? { authorUserId: f.userId } : { authorAgentId: f.agentId, createdByRunId: f.runId });
    expect(result).toMatchObject({ ok: true, status: 201, data: { id: saved!.id } });
    const wakes = async () => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, target)))
      .filter(w => w.payload?.commentId === saved!.id).map(w => w.reason);
    const reopened = resume || (sender === "board" && status === "done");
    if (status === "in_progress" || reopened) {
      await expect.poll(wakes, { timeout: 5_000 }).toEqual([reopened ? "issue_reopened_via_comment" : "issue_commented"]);
    }
    await heartbeatService(db).drainActiveRunExecutions();
    if (sender === "board") expect(result).not.toHaveProperty("data.delivery");
    else if (status === "in_progress" || reopened) {
      expect(result).toMatchObject({ data: { delivery: { reason: expect.any(String), woken: expect.any(Boolean),
        message: reopened ? expect.stringMatching(/open again/i) : expect.any(String) } } });
      if (reopened) {
        const runs = (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, target)))
          .filter(run => run.contextSnapshot?.wakeCommentId === saved!.id);
        expect(runs).toMatchObject([{ status: "succeeded", sessionIdBefore: "plan-review", contextSnapshot: { wakeCommentId: saved!.id } }]);
        expect(receivedSession.get(runs[0]!.id)).toBe("plan-review");
      }
    }
    if (status !== "in_progress" && !reopened) {
      const [after] = await db.select().from(issues).where(eq(issues.id, taskId));
      expect(after?.status).toBe(status);
      expect(await wakes()).toEqual([]);
      if (sender !== "board") {
        // Saving a note is not a notification. State the reason and the sender's next action.
        expect(result).toMatchObject({ data: { delivery: { woken: false, reason: `issue_${status}`,
          message: expect.stringMatching(/(?:not woken|nobody was woken|no one was woken).*(?:resume|owner)/i) } } });
        if (status === "cancelled") expect(result).not.toHaveProperty("data.delivery.message", expect.stringMatching(/resume/i));
      }
    }
  }, 30_000);

  it.each(["POST", "PATCH"])("does not report a new delivery for a same-run repeat via %s after the owner answered", async route => {
    const { db } = server;
    const f = await server.fixture({ connectionScenario: "fresh" });
    const target = randomUUID(), taskId = randomUUID();
    await db.insert(agents).values({ id: target, companyId: f.companyId, name: "Reviewer", status: "active",
      adapterType: "process", adapterConfig: { command: "/usr/bin/true" } });
    await db.insert(issues).values({ id: taskId, companyId: f.companyId, assigneeAgentId: target, title: "Check plan",
      status: route === "POST" ? "in_progress" : "in_review" });
    const text = "Can you check the revised plan?";
    const send = () => f.authority.execute({ tool: "call_api", callId: randomUUID(), arguments: {
      operationId: route === "POST" ? "POST /api/issues/{id}/comments" : "PATCH /api/issues/{id}", pathParams: { id: taskId },
      body: route === "POST" ? { body: text } : { comment: text },
    } });
    const first = await send();
    const [saved] = await db.select().from(issueComments).where(eq(issueComments.issueId, taskId));
    expect(saved).toMatchObject({ createdByRunId: f.runId, body: text });
    const receipt = { ok: true, status: route === "POST" ? 201 : 200,
      data: route === "POST" ? { id: saved!.id } : { comment: { id: saved!.id } } };
    expect(first).toMatchObject(receipt);
    await expect.poll(async () => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, target)))
      .some(w => w.payload?.commentId === saved!.id), { timeout: 5_000 }).toBe(true);
    await heartbeatService(db).drainActiveRunExecutions();
    await db.insert(issueComments).values({ companyId: f.companyId, issueId: taskId, authorType: "agent", authorAgentId: target, body: "Checked." });
    await db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, taskId));
    const wakes = async () => (await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests)
      .where(eq(agentWakeupRequests.companyId, f.companyId))).map(w => w.id).sort();
    const messages = () => db.select().from(agentMessages).where(eq(agentMessages.senderRunId, f.runId));
    const original = await messages();
    expect(original).toMatchObject([{ commentId: saved!.id, kind: "request", state: "read" }]);
    const before = await wakes();
    const repeat = await send();
    await heartbeatService(db).drainActiveRunExecutions();
    expect(repeat).toMatchObject(receipt);
    expect((await db.select().from(issueComments).where(eq(issueComments.issueId, taskId))).filter(c => c.body === text)).toHaveLength(1);
    expect(await messages()).toEqual(original);
    expect(await wakes()).toEqual(before);
    expect(repeat).toMatchObject({ data: { delivery: { reason: "read", woken: false, message: expect.stringMatching(/already read/i) } } });
  }, 30_000);

  it.each([
    ["POST", "message"], ["PATCH", "message"], ["POST", "task"], ["PATCH", "cancellation"],
  ] as const)("returns the saved %s without a receipt while its lookup is still pending (%s)", async (route, lookup) => {
    const { db } = server;
    const f = await server.fixture({ connectionScenario: "fresh" });
    const taskId = randomUUID(), patch = route === "PATCH";
    await db.insert(issues).values({ id: taskId, companyId: f.companyId, title: "Check plan",
      ...(patch ? { status: "cancelled", cancelledAt: new Date() } : { status: "done", completedAt: new Date() }) });
    // Block the saved message or the detail used to describe it, not a concurrent wake check.
    const unsafe = db.$client.unsafe;
    let messageId: unknown, lookupAt = 0, blocked = false, release!: () => void;
    const gate = new Promise<void>(resolve => { release = resolve; });
    db.$client.unsafe = ((...args: Parameters<typeof unsafe>) => {
      const [query, params] = args;
      if (!Array.isArray(params)) return unsafe(...args);
      const messageRead = query.includes('from "agent_messages"') && query.includes('"sender_run_id"') && params.length === 1;
      if (messageRead) {
        messageId = params[0];
        lookupAt = performance.now();
      }
      if (lookup === "message" ? messageRead : lookupAt && params.includes(taskId) && (lookup === "task"
        ? query.includes('"execution_state"') && query.includes('"cancelled_at" from "issues"')
        : query.includes("issue.tree_cancel_status_updated"))) {
        blocked = true;
        return { values: () => gate.then(() => unsafe(...args).values()) };
      }
      return unsafe(...args);
    }) as typeof unsafe;
    const send = f.authority.execute({ tool: "call_api", callId: randomUUID(), arguments: {
      operationId: patch ? "PATCH /api/issues/{id}" : "POST /api/issues/{id}/comments", pathParams: { id: taskId },
      body: patch ? { comment: "Please check.", resume: true } : { body: "Please check." },
    } });
    let answeredAt = 0;
    send.then(() => { answeredAt = performance.now(); }, () => { answeredAt = performance.now(); });
    try {
      await expect.poll(() => blocked, { timeout: 5_000 }).toBe(true);
      const [saved] = await db.select().from(issueComments).where(eq(issueComments.issueId, taskId));
      expect(saved).toMatchObject({ body: "Please check.", createdByRunId: f.runId });
      expect(messageId).toBe(saved!.id);
      expect(await db.execute(sql`select kind, state from agent_messages where comment_id = ${saved!.id}`))
        .toMatchObject([{ kind: "note", state: "withdrawn" }]);
      await expect.poll(() => answeredAt, { timeout: 3_500 }).toBeGreaterThan(0);
      expect(answeredAt - lookupAt).toBeGreaterThanOrEqual(1_900);
      expect(answeredAt - lookupAt).toBeLessThan(3_000);
      expect(await send).toMatchObject({ ok: true, status: patch ? 200 : 201,
        data: patch ? { comment: { id: saved!.id } } : { id: saved!.id } });
      expect(await send).not.toHaveProperty("data.delivery");
    } finally {
      db.$client.unsafe = unsafe;
      release();
      await send;
    }
  }, 15_000);

  it.each(["comment_on_task", "POST", "PATCH", "PATCH with status"] as const)(
    "returns a cancelled follow-up to the sender via %s without starting work", async route => {
      const { db } = server;
      const f = await server.fixture({ connectionScenario: "fresh" });
      const target = randomUUID(), taskId = randomUUID();
      await db.insert(agents).values({ id: target, companyId: f.companyId, name: "Reviewer", status: "active",
        adapterType: "process", adapterConfig: { command: "/usr/bin/true" } });
      await db.insert(issues).values({ id: taskId, companyId: f.companyId, title: "Check plan", status: "todo",
        assigneeAgentId: target, priority: "low" });
      const cancel = await fetch(`${server.apiUrl}/api/issues/${taskId}`, { method: "PATCH",
        headers: { cookie: await server.humanSession(f.userId!), origin: server.apiUrl, "content-type": "application/json" },
        body: JSON.stringify({ status: "cancelled" }) });
      expect(cancel.status).toBe(200);
      const { cancelledAt } = await cancel.json();
      expect(cancelledAt).toBeTruthy();

      const text = "Please check the revised plan and reply.";
      const patch = route.startsWith("PATCH");
      const result = await f.authority.execute({ tool: route === "comment_on_task" ? route : "call_api", callId: randomUUID(),
        arguments: route === "comment_on_task" ? { taskId, body: text, resume: true } : {
          operationId: patch ? "PATCH /api/issues/{id}" : "POST /api/issues/{id}/comments", pathParams: { id: taskId },
          body: patch ? { comment: text, resume: true, priority: "high",
            ...(route === "PATCH with status" ? { status: "todo", reopen: true } : {}) } : { body: text, resume: true },
        } });
      await heartbeatService(db).drainActiveRunExecutions();
      const notes = await db.select().from(issueComments).where(eq(issueComments.issueId, taskId));
      expect(notes).toMatchObject([{ body: text, authorAgentId: f.agentId, createdByRunId: f.runId }]);
      expect(result).toMatchObject({ ok: true, status: patch ? 200 : 201, data: {
        ...(patch ? { id: taskId, comment: { id: notes[0]!.id }, priority: "high" } : { id: notes[0]!.id }),
        delivery: { woken: false, reason: "issue_cancelled", message: expect.stringMatching(/nobody was woken.*owner.*restore/i) },
      } });
      expect(result).toHaveProperty("data.delivery.message", expect.stringContaining(f.userId!));
      expect(result).toHaveProperty("data.delivery.message", expect.stringContaining(cancelledAt));
      expect(result).not.toHaveProperty("data.delivery.message", expect.stringMatching(/resume/i));
      const [after] = await db.select().from(issues).where(eq(issues.id, taskId));
      expect(after?.status).toBe("cancelled");
      expect(after?.cancelledAt?.toISOString()).toBe(cancelledAt);
      expect(await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, target))).toEqual([]);
      expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, target))).toEqual([]);
    }, 30_000);

  it.each(["done", "in_progress"] as const)("a marked note on %s starts nobody, even by tool", async status => {
    const { db } = server;
    const f = await server.fixture({ connectionScenario: "fresh" });
    const target = randomUUID(), taskId = randomUUID();
    await db.insert(agents).values({ id: target, companyId: f.companyId, name: "Reader", adapterType: "process",
      adapterConfig: { command: "/usr/bin/true" } });
    await db.insert(issues).values({ id: taskId, companyId: f.companyId, title: "Results", status, assigneeAgentId: target });
    const reply = await f.authority.execute({ tool: "comment_on_task", callId: randomUUID(),
      arguments: { taskId, note: true, body: "For the record, the figures agree." } });
    expect(reply).toMatchObject({ ok: true, data: { delivery: { woken: false, message: expect.stringMatching(/note/i) } } });
    expect(await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, target))).toHaveLength(0);
    expect(await db.execute(sql`select kind, state from agent_messages where issue_id = ${taskId}`))
      .toMatchObject([{ kind: "note", state: "withdrawn" }]);
  });

  it("a lead's completion and thanks are one act, not a new request", async () => {
    const { db } = server;
    const f = await server.fixture({ connectionScenario: "fresh" });
    const target = randomUUID(), taskId = randomUUID();
    await db.insert(agents).values({ id: target, companyId: f.companyId, name: "Author", adapterType: "process", reportsTo: f.agentId });
    await db.insert(issues).values({ id: taskId, companyId: f.companyId, title: "Check", status: "in_review",
      assigneeAgentId: target, createdByAgentId: f.agentId });
    const reply = await f.authority.execute({ tool: "call_api", callId: randomUUID(), arguments: {
      operationId: "PATCH /api/issues/{id}", pathParams: { id: taskId }, body: { status: "done", comment: "Checked, thanks" } } });
    expect(reply).toMatchObject({ ok: true, data: { status: "done", delivery: { woken: false, message: expect.stringMatching(/note/i) } } });
    expect(await db.execute(sql`select kind from agent_messages where issue_id = ${taskId}`)).toMatchObject([{ kind: "note" }]);
    expect(await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, target))).toHaveLength(0);
    expect((await db.select().from(issues).where(eq(issues.id, taskId)))[0]?.status).toBe("done");
  });

  // "told" = the answer describes a closed task; "woken" = the owner is woken once; "silent" = no wake.
  it.each([
    ["done", "other", "told", {}], ["cancelled", "other", "told", {}], ["done", "other", "told", { priority: "high" }],
    ["done", "handed over", "told", {}], ["done", "nobody", "told", {}],
    ["done", "other", "woken", { resume: true }], ["in_review", "other", "woken", {}], ["done", "own", "silent", {}],
    ["done", "person", "woken", {}], ["cancelled", "person", "silent", {}], ["cancelled", "person", "woken", { resume: true }],
    ["cancelled", "own", "told", { resume: true }], ["cancelled", "nobody", "told", { resume: true }],
    // Setting it to done can wake the chat that asked for the task, which this route doesn't see.
    ["cancelled", "other", "silent", { status: "done" }],
  ] as const)("a comment sent with a change of a task: %s, %s, %s %j", async (status, whose, expected, change) => {
    const { db } = server;
    const f = await server.fixture({ connectionScenario: "fresh" });
    const peer = randomUUID(), taskId = randomUUID();
    await db.insert(agents).values({ id: peer, companyId: f.companyId, name: "Reviewer", status: "active",
      adapterType: "process", adapterConfig: { command: "/usr/bin/true" } });
    await db.insert(issues).values({ id: taskId, companyId: f.companyId, title: "Check plan", status, priority: "low",
      assigneeAgentId: whose === "nobody" ? null : whose === "own" || whose === "handed over" ? f.agentId : peer,
      completedAt: status === "done" ? new Date() : null, cancelledAt: status === "cancelled" ? new Date() : null });
    const body = { comment: "Can you check the revised plan and reply?", ...change, ...(whose === "handed over" ? { assigneeAgentId: peer } : {}) };
    const send = async () => {
      if (whose !== "person") return f.authority.execute({ tool: "call_api", callId: randomUUID(),
        arguments: { operationId: "PATCH /api/issues/{id}", pathParams: { id: taskId }, body } });
      const res = await fetch(`${server.apiUrl}/api/issues/${taskId}`, { method: "PATCH", body: JSON.stringify(body),
        headers: { cookie: await server.humanSession(f.userId!), origin: server.apiUrl, "content-type": "application/json" } });
      return { ok: res.ok, status: res.status, data: await res.json() };
    };
    const result = await send();
    const [saved] = await db.select().from(issueComments).where(eq(issueComments.issueId, taskId));
    expect(result).toMatchObject({ ok: true, status: 200, data: { id: taskId, ...("priority" in change ? { priority: change.priority } : {}), comment: { id: saved!.id } } });
    const wakes = async () => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId)))
      .filter(w => w.payload?.issueId === taskId && (expected !== "woken" || w.payload?.commentId === saved!.id)).length;
    if (expected === "woken") await expect.poll(wakes, { timeout: 5_000 }).toBe(1);
    await heartbeatService(db).drainActiveRunExecutions();
    expect(await wakes()).toBe(expected === "woken" ? 1 : 0);
    if (whose === "person") return expect(result).not.toHaveProperty("data.delivery");
    if (expected !== "told") return expect(result).toHaveProperty("data.delivery.message");
    const [after] = await db.select().from(issues).where(eq(issues.id, taskId));
    expect(after?.status).toBe(status);
    expect(result).toMatchObject({ data: { delivery: { woken: false, reason: `issue_${status}`, message: expect.stringMatching(/nobody was woken/) } } });
    // Resume is advised only where it would be accepted.
    const advice = expect.stringMatching(/resume/i), advised = expect(result);
    if (status === "done" && whose !== "nobody") advised.toHaveProperty("data.delivery.message", advice);
    else advised.not.toHaveProperty("data.delivery.message", advice);
  }, 30_000);
});
