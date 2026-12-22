// test-budget:allow-standalone-db: fork-only caught RED for a non-UUID client request id comment that is stored without waking the assignee; the owning route suites are upstream files that fork cases may not extend
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, issueComments, issues } from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { recoveryPostgresSupport } from "./helpers/recovery-postgres.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

describe.skipIf(!recoveryPostgresSupport.supported)("agent task comments and assignee wakes", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  const oldSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
  const oldCrossProcess = process.env.PAPERCLIP_CROSS_PROCESS_WORK;

  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    // The API admits the wake. No controller or model runs in this test process.
    process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true";
    server = await startRunnerApiTestServer();
  }, 90_000);

  afterAll(async () => {
    await server?.close();
    if (oldSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
    else process.env.PAPERCLIP_AGENT_JWT_SECRET = oldSecret;
    if (oldCrossProcess === undefined) delete process.env.PAPERCLIP_CROSS_PROCESS_WORK;
    else process.env.PAPERCLIP_CROSS_PROCESS_WORK = oldCrossProcess;
  });

  async function taskForAnotherAgent() {
    const f = await server.fixture({ conversation: true, disableWakeOnDemand: true });
    const assigneeId = randomUUID();
    const issueId = randomUUID();
    await server.db.insert(agents).values({
      id: assigneeId,
      companyId: f.companyId,
      name: "Task assignee",
      adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", cwd: f.workspace },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
      status: "active",
    });
    const prefix = `C${f.companyId.replaceAll("-", "").slice(0, 8)}`;
    await server.db.insert(issues).values({
      id: issueId,
      companyId: f.companyId,
      issueNumber: 3,
      identifier: `${prefix}-3`,
      title: "Work assigned to another agent",
      status: "in_progress",
      assigneeAgentId: assigneeId,
      responsibleUserId: f.responsibleUserId,
    });
    const token = createLocalAgentJwt(f.agentId, f.companyId, "paperclip_runner", f.runId, f.responsibleUserId);
    if (!token) throw new Error("Missing test agent identity");
    return { f, assigneeId, issueId, token };
  }

  async function postAgentComment(
    target: Awaited<ReturnType<typeof taskForAnotherAgent>>,
    body: Record<string, unknown>,
  ) {
    const response = await fetch(`${server.apiUrl}/api/issues/${target.issueId}/comments`, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${target.token}`,
        "Content-Type": "application/json",
        "X-Paperclip-Run-Id": target.f.runId,
      },
      body: JSON.stringify(body),
    });
    const result = await response.json() as { id?: string; error?: string };
    expect(response.status, JSON.stringify(result)).toBe(201);
    const stored = await server.db.select().from(issueComments).where(and(
      eq(issueComments.companyId, target.f.companyId),
      eq(issueComments.issueId, target.issueId),
      eq(issueComments.body, String(body.body)),
    ));
    expect(stored).toHaveLength(1);
    expect(stored[0]).toMatchObject({
      id: result.id,
      authorType: "agent",
      authorAgentId: target.f.agentId,
    });
    return result.id!;
  }

  function assigneeWakes(assigneeId: string, companyId: string) {
    return server.db.select({
      reason: agentWakeupRequests.reason,
      status: agentWakeupRequests.status,
      runId: agentWakeupRequests.runId,
      payload: agentWakeupRequests.payload,
    }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.agentId, assigneeId),
    ));
  }

  async function expectAssigneeWake(target: Awaited<ReturnType<typeof taskForAnotherAgent>>, commentId: string) {
    await expect.poll(
      () => assigneeWakes(target.assigneeId, target.f.companyId),
      { timeout: 5_000 },
    ).toEqual([{
      reason: "issue_commented",
      status: "queued",
      runId: expect.any(String),
      payload: expect.objectContaining({ issueId: target.issueId, commentId }),
    }]);
  }

  it("RED: a plain-text clientRequestId still wakes the assignee", async () => {
    const target = await taskForAnotherAgent();
    const commentId = await postAgentComment(target, {
      body: "Comment with a non-UUID request id",
      clientRequestId: "plain-text-id-1",
    });
    await expectAssigneeWake(target, commentId);
  }, 30_000);

  it("Control 1: a UUID clientRequestId wakes the assignee", async () => {
    const target = await taskForAnotherAgent();
    const commentId = await postAgentComment(target, {
      body: "Comment with a UUID request id",
      clientRequestId: randomUUID(),
    });
    await expectAssigneeWake(target, commentId);
  }, 30_000);

  it("Control 2: no clientRequestId wakes the assignee", async () => {
    const target = await taskForAnotherAgent();
    const commentId = await postAgentComment(target, {
      body: "Comment without a request id",
    });
    await expectAssigneeWake(target, commentId);
  }, 30_000);
});
