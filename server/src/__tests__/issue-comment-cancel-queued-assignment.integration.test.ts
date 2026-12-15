import { randomUUID } from "node:crypto";
import request from "supertest";
import { eq } from "drizzle-orm";
import { describe, expect, it } from "vitest";
import { agentWakeupRequests, agents, companies, companyMemberships, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport } from "./helpers/embedded-postgres.js";
import { createIssueQueuedCommentsHarness, type QueuedCommentsDb } from "./helpers/issue-queued-comments-harness.js";

const support = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = support.supported ? describe : describe.skip;

// A task's assignment run waits behind the agent's only slot. A person writes on the task and
// discards the message as soon as its save answers, as the board does for a message discarded
// while its save is in flight.
describeEmbeddedPostgres("cancel a message written while the task's assignment run is queued", () => {
  const h = createIssueQueuedCommentsHarness("paperclip-cancel-queued-assignment-");

  async function seed(db: QueuedCommentsDb) {
    const companyId = randomUUID(), agentId = randomUUID(), holderId = randomUUID(), taskId = randomUUID();
    const holderRunId = randomUUID(), runId = randomUUID(), wakeId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Cancel Test Company", issuePrefix: "CAN",
      requireBoardApprovalForNewAgents: false });
    await db.insert(agents).values({ id: agentId, companyId, name: "Pilot", role: "engineer", status: "running",
      adapterType: "paperclip_runner", adapterConfig: {}, permissions: {},
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: "queue-owner",
      status: "active", membershipRole: "operator" });
    // The agent's only slot: a running run on another task.
    await db.insert(heartbeatRuns).values({ id: holderRunId, companyId, agentId, invocationSource: "assignment",
      status: "running", runtimeMode: "native", startedAt: new Date(), contextSnapshot: { issueId: holderId } });
    await db.insert(issues).values({ id: holderId, companyId, identifier: "CAN-1", title: "Holder", status: "in_progress",
      priority: "medium", assigneeAgentId: agentId, executionRunId: holderRunId });
    // The task's assignment wake and its queued run, as task creation leaves them behind a busy slot.
    const context = { issueId: taskId, taskId, wakeReason: "issue_assigned", source: "issue.create",
      wakeSource: "assignment", wakeTriggerDetail: "system" };
    await db.insert(agentWakeupRequests).values({ id: wakeId, companyId, agentId, source: "assignment",
      triggerDetail: "system", reason: "issue_assigned", status: "queued", runId,
      requestedByActorType: "user", requestedByActorId: "queue-owner",
      payload: { issueId: taskId, mutation: "create", _paperclipWakeContext: context } });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "assignment",
      triggerDetail: "system", status: "queued", wakeupRequestId: wakeId, contextSnapshot: context });
    await db.insert(issues).values({ id: taskId, companyId, identifier: "CAN-2", title: "Task", status: "todo",
      priority: "medium", assigneeAgentId: agentId, executionRunId: runId, executionLockedAt: new Date() });
    return { companyId, taskId, runId, wakeId };
  }

  it("cancels the message at once and still runs the assignment without it", async () => {
    const f = await seed(h.db);
    const app = h.app(f.companyId);
    const saved = await request(app).post(`/api/issues/${f.taskId}/comments`)
      .send({ body: "TEST discarded note", clientRequestId: randomUUID() });
    expect(saved.status).toBe(201);
    const cancel = await request(app).delete(`/api/issues/${f.taskId}/comments/${saved.body.id}?mode=cancel`);
    expect({ status: cancel.status, body: cancel.body }).toMatchObject({ status: 200, body: { id: saved.body.id } });

    expect(await h.db.select().from(issueComments).where(eq(issueComments.id, saved.body.id))).toEqual([]);
    const [run] = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    expect(run).toMatchObject({ status: "queued",
      contextSnapshot: expect.objectContaining({ wakeReason: "issue_assigned", source: "issue.create" }) });
    expect(JSON.stringify(run!.contextSnapshot)).not.toContain(saved.body.id);
    const [wake] = await h.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, f.wakeId));
    expect(wake).toMatchObject({ status: "queued", runId: f.runId });
    expect(JSON.stringify(wake!.payload)).not.toContain(saved.body.id);
  });
});
