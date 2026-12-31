// test-budget:allow-standalone-db: check the sender's actual Runner and HTTP receipts alongside persisted wakes.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, issueComments, issues } from "@paperclipai/db";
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
});
