// test-budget:allow-standalone-db: check the sender's actual Runner and HTTP receipts alongside persisted wakes.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentTaskSessions, agentWakeupRequests, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { heartbeatService } from "../services/heartbeat.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

describe("a peer asking for a second read", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  const secret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
  const split = process.env.PAPERCLIP_CROSS_PROCESS_WORK;
  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true";
    server = await startRunnerApiTestServer({ humanSessions: true });
  }, 90_000);
  afterAll(async () => {
    await server?.close();
    if (secret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
    else process.env.PAPERCLIP_AGENT_JWT_SECRET = secret;
    if (split === undefined) delete process.env.PAPERCLIP_CROSS_PROCESS_WORK;
    else process.env.PAPERCLIP_CROSS_PROCESS_WORK = split;
  });

  async function pair(status: string) {
    const { db } = server;
    const f = await server.fixture({ connectionScenario: "fresh" });
    const target = randomUUID(), taskId = randomUUID();
    await db.insert(agents).values({ id: target, companyId: f.companyId, name: "Reviewer", reportsTo: f.agentId,
      status: "idle", adapterType: "process", adapterConfig: { command: "/usr/bin/true" } });
    await db.insert(issues).values({ id: taskId, companyId: f.companyId, assigneeAgentId: target, title: "Check plan", status,
      createdByAgentId: f.agentId, responsibleUserId: f.userId,
      completedAt: status === "done" ? new Date() : null, cancelledAt: status === "cancelled" ? new Date() : null });
    const wakes = () => db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, target));
    const task = async () => (await db.select().from(issues).where(eq(issues.id, taskId)))[0]!;
    return { db, f, target, taskId, wakes, task };
  }

  for (const sender of ["comment_on_task", "call_api"] as const) {
    it.each([
      ["done", "resume", true], ["done", "request", true], ["done", "unmarked", false],
      ["cancelled", "resume", false], ["cancelled", "request", false], ["cancelled", "unmarked", false],
      ["in_progress", "unmarked", true], ["in_progress", "note", false], ["done", "note", false],
    ] as const)(`${sender} on %s with %s: starts=%s`, async (status, intent, starts) => {
      const { db, f, target, taskId, task, wakes } = await pair(status);
      const reopened = starts && status === "done";
      if (reopened) await db.insert(agentTaskSessions).values({ companyId: f.companyId,
        agentId: target, taskKey: taskId, adapterType: "process", sessionDisplayId: "plan-review" });
      const body = "Can you check the revised plan and reply?";
      const flags = intent === "unmarked" ? {} : { [intent]: true };
      const result = await f.authority.execute({ tool: sender, callId: randomUUID(), arguments: sender === "comment_on_task"
        ? { taskId, body, ...flags }
        : { operationId: "PATCH /api/issues/{id}", pathParams: { id: taskId }, body: { comment: body, ...flags, priority: "high",
          ...(status === "cancelled" && intent === "resume" ? { status: "todo" } : {}) } } });
      expect(result).toMatchObject({ ok: true, data: { delivery: { reason: expect.any(String), woken: expect.any(Boolean),
        message: reopened ? expect.stringMatching(/open again/i) : expect.any(String) } } });
      const saved = await db.select().from(issueComments).where(eq(issueComments.issueId, taskId));
      expect(saved).toMatchObject([{ body, authorAgentId: f.agentId, createdByRunId: f.runId }]);
      await heartbeatService(db).drainActiveRunExecutions();
      expect(await db.execute(sql`select kind, state from agent_messages where comment_id = ${saved[0]!.id}`))
        .toMatchObject([starts ? { kind: "request", state: "waiting" } : { kind: "note", state: "withdrawn" }]);
      if (sender === "call_api") expect((await task()).priority).toBe("high");
      if (starts) {
        expect(await wakes()).toMatchObject([{ reason: reopened ? "issue_reopened_via_comment" : "issue_commented" }]);
        expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, target)))
          .toMatchObject([{ ...(reopened ? { sessionIdBefore: "plan-review" } : {}), contextSnapshot: { wakeCommentId: saved[0]!.id } }]);
        if (reopened) expect((await task()).status).toBe("todo");
      } else {
        expect((await task()).status).toBe(status);
        expect(result).toMatchObject({ data: { delivery: { woken: false, reason: status === "in_progress" ? "note" : `issue_${status}`,
          message: expect.stringMatching(/nobody was woken/i) } } });
        expect(await wakes()).toEqual([]);
        expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, target))).toEqual([]);
      }
    }, 30_000);
  }

  it("a lead's completion and thanks are one act, not a new request", async () => {
    const { db, f, taskId, task, wakes } = await pair("in_review");
    const reply = await f.authority.execute({ tool: "call_api", callId: randomUUID(), arguments: {
      operationId: "PATCH /api/issues/{id}", pathParams: { id: taskId }, body: { status: "done", comment: "Checked, thanks" } } });
    expect(reply).toMatchObject({ ok: true, data: { status: "done", delivery: { woken: false, message: expect.stringMatching(/note/i) } } });
    expect(await db.execute(sql`select kind from agent_messages where issue_id = ${taskId}`)).toMatchObject([{ kind: "note" }]);
    expect(await wakes()).toHaveLength(0);
    expect((await task()).status).toBe("done");
  });

  it.each(["done", "cancelled"])("a person's follow-up on %s has no agent receipt", async status => {
    const { db, f, taskId, task, wakes } = await pair(status);
    const response = await fetch(`${server.apiUrl}/api/issues/${taskId}/comments`, {
      method: "POST", body: JSON.stringify({ body: "Please continue.", resume: true }),
      headers: { cookie: await server.humanSession(f.userId!), origin: server.apiUrl, "content-type": "application/json" },
    });
    expect(response.status).toBe(201);
    expect(await response.json()).not.toHaveProperty("delivery");
    expect(await db.execute(sql`select kind from agent_messages where issue_id = ${taskId}`)).toHaveLength(0);
    expect((await task()).status).toBe("todo");
    await expect.poll(wakes).toHaveLength(1);
  }, 30_000);
});
