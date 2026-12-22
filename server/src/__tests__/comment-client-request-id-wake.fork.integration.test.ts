// test-budget:allow-standalone-db: fork-only caught RED for a non-UUID client request id comment that is stored without waking the assignee; the owning route suites are upstream files that fork cases may not extend
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog, agents, agentWakeupRequests, issueComments, issues } from "@paperclipai/db";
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

  async function send(target: Awaited<ReturnType<typeof taskForAnotherAgent>>, method: "POST" | "PATCH", text: string, requestId?: string, extra = {}) {
    const response = await fetch(`${server.apiUrl}/api/issues/${target.issueId}${method === "POST" ? "/comments" : ""}`, {
      method,
      headers: {
        Authorization: `Bearer ${target.token}`,
        "Content-Type": "application/json",
        "X-Paperclip-Run-Id": target.f.runId,
      },
      body: JSON.stringify(method === "POST"
        ? { body: text, clientRequestId: requestId, ...extra }
        : { comment: text, commentClientRequestId: requestId, ...extra }),
    });
    const result = await response.json() as { id?: string; comment?: { id: string }; error?: string };
    return { status: response.status, commentId: method === "POST" ? result.id : result.comment?.id, error: result.error };
  }

  function savedComments(target: Awaited<ReturnType<typeof taskForAnotherAgent>>) {
    return server.db.select({ id: issueComments.id, body: issueComments.body }).from(issueComments)
      .where(and(eq(issueComments.companyId, target.f.companyId), eq(issueComments.issueId, target.issueId))).orderBy(issueComments.createdAt, issueComments.id);
  }

  async function commentActivityIds(target: Awaited<ReturnType<typeof taskForAnotherAgent>>) {
    const rows = await server.db.select({ details: activityLog.details }).from(activityLog).where(and(
      eq(activityLog.companyId, target.f.companyId), eq(activityLog.entityId, target.issueId), eq(activityLog.action, "issue.comment_added"))).orderBy(activityLog.createdAt);
    return rows.map(row => row.details?.commentId);
  }

  /** Every wake names its comment, so a later comment's wake proves that the ones before it were decided. */
  async function wokenFor(target: Awaited<ReturnType<typeof taskForAnotherAgent>>, lastCommentId: string) {
    const ids = async () => (await assigneeWakes(target.assigneeId, target.f.companyId)).map(wake => wake.payload?.commentId);
    await expect.poll(ids, { timeout: 5_000 }).toContain(lastCommentId);
    return (await ids()).sort();
  }

  describe.each([
    { name: "a comment with a readable id", method: "POST" as const, id: (n: number) => `review-note-${n}` },
    { name: "a comment with a UUID", method: "POST" as const, id: (n: number) => `7c1f0a52-3b0e-4c55-9d53-00000000000${n}` },
    { name: "a task update with a comment", method: "PATCH" as const, id: (n: number) => `7c1f0a52-3b0e-4c55-9d53-00000000000${n}` },
  ])("the agent's own request id on $name", ({ method, id }) => {
    const ok = method === "POST" ? 201 : 200;

    it("saves the same text under two ids as two comments", async () => {
      const target = await taskForAnotherAgent();
      const first = await send(target, method, "Still waiting on the build", id(1));
      const second = await send(target, method, "Still waiting on the build", id(2));
      expect([first.status, second.status]).toEqual([ok, ok]);
      expect(second.commentId).not.toBe(first.commentId);
      expect((await savedComments(target)).map(comment => comment.id)).toEqual([first.commentId, second.commentId]);
    }, 30_000);

    it("refuses other text under a used id", async () => {
      const target = await taskForAnotherAgent();
      const first = await send(target, method, "The build passed", id(1));
      const changed = await send(target, method, "The build failed", id(1));
      expect(first.status).toBe(ok);
      expect(changed).toMatchObject({ status: 409, error: "Message request ID was already used for different content" });
      expect(await savedComments(target)).toEqual([{ id: first.commentId, body: "The build passed" }]);
    }, 30_000);

    it("answers a repeat with the first comment and wakes nobody again", async () => {
      const target = await taskForAnotherAgent();
      const first = await send(target, method, "The build passed", id(1));
      await wokenFor(target, first.commentId!);
      const repeat = await send(target, method, "The build passed", id(1));
      const next = await send(target, method, "The release is out", id(2));
      expect(repeat).toEqual(first);
      expect(await savedComments(target)).toHaveLength(2);
      expect(await wokenFor(target, next.commentId!)).toEqual([first.commentId, next.commentId].sort());
      // A repeated task update still writes a second activity row, for a person as for an agent: not changed here.
      if (method === "POST") expect(await commentActivityIds(target)).toEqual([first.commentId, next.commentId]);
    }, 30_000);

    it("does not reopen a finished task again for a repeat", async () => {
      const target = await taskForAnotherAgent();
      const task = and(eq(issues.companyId, target.f.companyId), eq(issues.id, target.issueId));
      const finish = () => server.db.update(issues).set({ status: "done", assigneeAgentId: target.f.agentId }).where(task);
      const status = async () => (await server.db.select({ status: issues.status }).from(issues).where(task))[0]!.status;
      await finish();
      const first = await send(target, method, "One more thing to do", id(1), { resume: true });
      expect({ ...first, task: await status() }).toMatchObject({ status: ok, task: "todo" });
      await finish();
      expect(await send(target, method, "One more thing to do", id(1), { resume: true })).toEqual(first);
      expect(await status()).toBe("done");
    }, 30_000);
  });

  it("saves one comment and one wake for two copies of a request sent at once", async () => {
    const target = await taskForAnotherAgent();
    const [first, second] = await Promise.all([1, 2].map(() => send(target, "POST", "The build passed", "review-note-1")));
    const next = await send(target, "POST", "The release is out", "review-note-2");
    expect([first!.status, second!.status]).toEqual([201, 201]);
    expect(second!.commentId).toBe(first!.commentId);
    expect(await savedComments(target)).toHaveLength(2);
    expect({ wakes: await wokenFor(target, next.commentId!), activity: await commentActivityIds(target) })
      .toEqual({ wakes: [first!.commentId, next.commentId].sort(), activity: [first!.commentId, next.commentId] });
  }, 30_000);

  it("Control 3: without an id, the same text in one run stays one comment", async () => {
    const target = await taskForAnotherAgent();
    const first = await send(target, "POST", "Still waiting on the build");
    const second = await send(target, "POST", "Still waiting on the build");
    expect(second.commentId).toBe(first.commentId);
    expect(await savedComments(target)).toHaveLength(1);
  }, 30_000);
});
