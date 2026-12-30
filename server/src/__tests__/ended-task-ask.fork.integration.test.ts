// test-budget:allow-standalone-db: check the sender's actual Runner and HTTP receipts alongside persisted wakes.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, issueComments, issueRelations, issues } from "@paperclipai/db";
import { heartbeatService } from "../services/heartbeat.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

describe("a peer asking for a second read", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  const secret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    server = await startRunnerApiTestServer({ humanSessions: true });
  }, 90_000);
  afterAll(async () => {
    try { await server?.close(); } finally {
      if (secret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
      else process.env.PAPERCLIP_AGENT_JWT_SECRET = secret;
    }
  });

  it.each([
    ["done", false, "comment_on_task"], ["cancelled", false, "comment_on_task"],
    ["done", false, "call_api"], ["cancelled", false, "call_api"],
    ["in_progress", false, "comment_on_task"], ["done", true, "comment_on_task"],
    ["done", false, "board"], ["cancelled", false, "board"],
  ] as const)("reports delivery on %s, resume=%s via %s", async (status, resume, sender) => {
    const { db } = server;
    const f = await server.fixture({ connectionScenario: "fresh" });
    const target = randomUUID(), taskId = randomUUID();
    await db.insert(agents).values({ id: target, companyId: f.companyId, name: "Reviewer", status: "active",
      adapterType: "process", adapterConfig: { command: "/usr/bin/true" } });
    await db.insert(issues).values({ id: taskId, companyId: f.companyId, assigneeAgentId: target, title: "Check plan", status,
      completedAt: status === "done" ? new Date() : null, cancelledAt: status === "cancelled" ? new Date() : null });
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
    const [saved] = await db.select().from(issueComments).where(eq(issueComments.issueId, taskId));
    expect(saved).toMatchObject(sender === "board" ? { authorUserId: f.userId } : { authorAgentId: f.agentId, createdByRunId: f.runId });
    expect(result).toMatchObject({ ok: true, status: 201, data: { id: saved!.id } });
    const wakes = async () => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, target)))
      .filter(w => w.payload?.commentId === saved!.id).map(w => w.reason);
    const reopened = resume || (sender === "board" && status === "done");
    if (status === "in_progress" || reopened) {
      await expect.poll(wakes, { timeout: 5_000 }).toEqual([reopened ? "issue_reopened_via_comment" : "issue_commented"]);
    }
    await heartbeatService(db).drainActiveRunExecutions();
    if (status === "in_progress" || reopened || sender === "board") expect(result).not.toHaveProperty("data.delivery");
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

  // "told" = the answer says that nobody was woken; "woken" = the owner is woken once; "silent" = neither.
  it.each([
    ["done", "other", "told", {}], ["cancelled", "other", "told", {}], ["done", "other", "told", { priority: "high" }],
    ["done", "handed over", "told", {}], ["done", "nobody", "told", {}],
    ["done", "other", "woken", { resume: true }], ["in_review", "other", "woken", {}], ["done", "own", "silent", {}],
    ["done", "person", "woken", {}], ["cancelled", "person", "silent", {}],
    // The change itself ends the task. A parent or a waiting task that hears of the end is somebody who was woken.
    ["in_review", "other", "told", { status: "done" }], ["in_review", "other", "told", { status: "cancelled" }],
    ["in_review", "parent waits", "silent", { status: "done" }], ["in_review", "another task waits", "silent", { status: "done" }],
    ["in_review", "own", "silent", { status: "done" }],
  ] as const)("a comment sent with a change of a task: %s, %s, %s %j", async (status, whose, expected, change) => {
    const { db } = server;
    const f = await server.fixture({ connectionScenario: "fresh" });
    const peer = randomUUID(), taskId = randomUUID();
    await db.insert(agents).values({ id: peer, companyId: f.companyId, name: "Reviewer", status: "active",
      adapterType: "process", adapterConfig: { command: "/usr/bin/true" } });
    await db.insert(issues).values({ id: taskId, companyId: f.companyId, title: "Check plan", status, priority: "low",
      assigneeAgentId: whose === "nobody" ? null : whose === "own" || whose === "handed over" ? f.agentId : peer,
      completedAt: status === "done" ? new Date() : null, cancelledAt: status === "cancelled" ? new Date() : null });
    if (whose.endsWith("waits")) {
      const waiting = randomUUID();
      await db.insert(issues).values({ id: waiting, companyId: f.companyId, title: "Use the plan", assigneeAgentId: peer,
        status: whose === "parent waits" ? "in_progress" : "blocked" });
      if (whose === "parent waits") await db.update(issues).set({ parentId: waiting }).where(eq(issues.id, taskId));
      else await db.insert(issueRelations).values({ companyId: f.companyId, issueId: taskId, relatedIssueId: waiting, type: "blocks" });
    }
    const ended = "status" in change ? change.status : status;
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
    if (whose.endsWith("waits")) await expect.poll(async () => (await db.select().from(agentWakeupRequests)
      .where(eq(agentWakeupRequests.agentId, peer))).map(w => w.reason), { timeout: 10_000 })
      .toContain(whose === "parent waits" ? "issue_children_completed" : "issue_blockers_resolved");
    await heartbeatService(db).drainActiveRunExecutions();
    expect(await wakes()).toBe(expected === "woken" ? 1 : 0);
    if (expected !== "told") return expect(result).not.toHaveProperty("data.delivery");
    const [after] = await db.select().from(issues).where(eq(issues.id, taskId));
    expect(after?.status).toBe(ended);
    expect(result).toMatchObject({ data: { delivery: { woken: false, reason: `issue_${ended}`, message: expect.stringMatching(/nobody was woken/) } } });
    // Resume is advised only where it would be accepted.
    const advice = expect.stringMatching(/resume/i), advised = expect(result);
    if (ended === "done" && whose !== "nobody") advised.toHaveProperty("data.delivery.message", advice);
    else advised.not.toHaveProperty("data.delivery.message", advice);
  }, 30_000);
});
