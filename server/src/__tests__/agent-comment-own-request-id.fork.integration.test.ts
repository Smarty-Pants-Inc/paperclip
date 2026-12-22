// test-budget:allow-standalone-db: fork-only cases for an agent's own comment request id over the real routes; the owning route suites are upstream files that fork cases may not extend
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog, agents, agentWakeupRequests, issueAttachments, issueComments, issueExecutionDecisions, issues } from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { normalizeIssueExecutionPolicy } from "../services/issue-execution-policy.js";
import { recoveryPostgresSupport } from "./helpers/recovery-postgres.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

type Method = "POST" | "PATCH";
type Sent = { status: number; commentId?: string; error?: string };
const CHANGED = "Message request ID was already used for different content";
const uuid = (n: number) => `7c1f0a52-3b0e-4c55-9d53-00000000000${n}`;

describe.skipIf(!recoveryPostgresSupport.supported)("an agent's own comment request id", () => {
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

  /** The sending agent has a running run. The task belongs to another agent, whom a comment wakes. */
  async function setUp() {
    const f = await server.fixture({ connectionScenario: "fresh", disableWakeOnDemand: true });
    const assigneeId = randomUUID(), taskId = randomUUID();
    await server.db.insert(agents).values({
      id: assigneeId, companyId: f.companyId, name: "Task assignee", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", cwd: f.workspace },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } }, status: "active",
    });
    await server.db.insert(issues).values({
      id: taskId, companyId: f.companyId, issueNumber: 3, identifier: `C${f.companyId.replaceAll("-", "").slice(0, 8)}-3`,
      title: "Work assigned to another agent", status: "in_progress", assigneeAgentId: assigneeId,
      responsibleUserId: f.responsibleUserId,
    });
    const token = createLocalAgentJwt(f.agentId, f.companyId, "paperclip_runner", f.runId, f.responsibleUserId);
    if (!token) throw new Error("Missing test agent identity");
    const headers = { Authorization: `Bearer ${token}`, "X-Paperclip-Run-Id": f.runId };
    const task = (id: string) => and(eq(issues.companyId, f.companyId), eq(issues.id, id));
    return {
      f, taskId, ownTaskId: f.issueId, assigneeId,
      async send(method: Method, text: string, requestId?: string, extra: Record<string, unknown> = {}, id: string = taskId): Promise<Sent> {
        const response = await fetch(`${server.apiUrl}/api/issues/${id}${method === "POST" ? "/comments" : ""}`, {
          method, headers: { ...headers, "Content-Type": "application/json" },
          body: JSON.stringify(method === "POST" ? { body: text, clientRequestId: requestId, ...extra }
            : { comment: text, commentClientRequestId: requestId, ...extra }),
        });
        const result = await response.json() as { id?: string; comment?: { id: string }; error?: string };
        return { status: response.status, commentId: method === "POST" ? result.id : result.comment?.id, error: result.error };
      },
      async upload(name: string) {
        const form = new FormData();
        form.append("file", new Blob([name], { type: "text/plain" }), name);
        const response = await fetch(`${server.apiUrl}/api/companies/${f.companyId}/issues/${f.issueId}/attachments`,
          { method: "POST", headers, body: form });
        const result = await response.json() as { id: string };
        expect(response.status, JSON.stringify(result)).toBe(201);
        return result.id;
      },
      comments: (id: string = taskId) => server.db.select({ id: issueComments.id, body: issueComments.body }).from(issueComments)
        .where(and(eq(issueComments.companyId, f.companyId), eq(issueComments.issueId, id))).orderBy(issueComments.createdAt, issueComments.id),
      async activity(id: string = taskId) {
        const rows = await server.db.select({ details: activityLog.details }).from(activityLog).where(and(eq(activityLog.companyId, f.companyId),
          eq(activityLog.entityId, id), eq(activityLog.action, "issue.comment_added"))).orderBy(activityLog.createdAt);
        return rows.map(row => row.details?.commentId);
      },
      async files(commentId: string) {
        const rows = await server.db.select({ id: issueAttachments.id }).from(issueAttachments)
          .where(and(eq(issueAttachments.companyId, f.companyId), eq(issueAttachments.issueCommentId, commentId)));
        return rows.map(row => row.id).sort();
      },
      wakes: async () => (await server.db.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests)
        .where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.agentId, assigneeId)))).map(wake => wake.payload?.commentId ?? null),
      /** Every wake names its comment, so a later comment's wake proves that the ones before it were decided. */
      async wokenFor(lastCommentId: string) {
        await expect.poll(this.wakes, { timeout: 5_000 }).toContain(lastCommentId);
        return (await this.wakes()).sort();
      },
      set: (patch: Partial<typeof issues.$inferInsert>, id: string = taskId) => server.db.update(issues).set(patch).where(task(id)),
      status: async (id: string = taskId) => (await server.db.select({ status: issues.status }).from(issues).where(task(id)))[0]!.status,
    };
  }

  const lockWaiters = async () => Number((await server.db.execute<{ count: string }>(sql`select count(*)::text as count from pg_stat_activity
    where datname = current_database() and wait_event_type = 'Lock'`))[0]!.count);

  /** Starts two copies of one request and lets them go on once both wait to save their comment. */
  async function twoAtOnce(taskId: string, send: () => Promise<Sent>, beforeRelease?: () => Promise<void>) {
    let copies: Array<Promise<Sent>> = [];
    await server.db.transaction(async tx => {
      await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, taskId)).for("update");
      copies = [send(), send()];
      await expect.poll(lockWaiters, { timeout: 10_000 }).toBeGreaterThanOrEqual(2);
      await beforeRelease?.();
    });
    return copies;
  }

  /** Runs `during` while each new "comment added" activity row first runs this statement in PostgreSQL. */
  async function withActivityTrigger<T>(statement: string, during: () => Promise<T>) {
    await server.db.execute(sql.raw(`create or replace function on_comment_activity() returns trigger language plpgsql as $$
      begin if new.action = 'issue.comment_added' then ${statement}; end if; return new; end $$`));
    await server.db.execute(sql.raw("create trigger on_comment_activity before insert on activity_log for each row execute function on_comment_activity()"));
    try {
      return await during();
    } finally {
      await server.db.execute(sql.raw("drop trigger on_comment_activity on activity_log"));
    }
  }

  describe.each([
    { name: "a comment", method: "POST" as const, ok: 201 },
    { name: "a task update with a comment", method: "PATCH" as const, ok: 200 },
  ])("on $name", ({ method, ok }) => {
    it("saves the same text under two ids as two comments", async () => {
      const t = await setUp();
      const first = await t.send(method, "Still waiting on the build", uuid(1));
      const second = await t.send(method, "Still waiting on the build", uuid(2));
      expect([first.status, second.status]).toEqual([ok, ok]);
      expect((await t.comments()).map(comment => comment.id)).toEqual([first.commentId, second.commentId]);
      expect(second.commentId).not.toBe(first.commentId);
    }, 30_000);

    it("refuses other text under a used id", async () => {
      const t = await setUp();
      const first = await t.send(method, "The build passed", uuid(1));
      expect(first.status).toBe(ok);
      expect(await t.send(method, "The build failed", uuid(1))).toMatchObject({ status: 409, error: CHANGED });
      expect(await t.comments()).toEqual([{ id: first.commentId, body: "The build passed" }]);
    }, 30_000);

    it("refuses other files under a used id, and answers a true repeat with its files", async () => {
      const t = await setUp();
      const [report, late] = [await t.upload("report.txt"), await t.upload("late.txt")];
      const send = (attachmentIds?: string[]) => t.send(method, "The report", uuid(1), { attachmentIds }, t.ownTaskId);
      const first = await send([report]);
      expect(first.status).toBe(ok);
      expect(await send([report])).toEqual(first);
      expect(await send([report, late])).toMatchObject({ status: 409, error: CHANGED });
      expect(await send([late])).toMatchObject({ status: 409, error: CHANGED });
      expect(await send()).toMatchObject({ status: 409, error: CHANGED });
      expect(await t.files(first.commentId!)).toEqual([report]);
      expect(await t.comments(t.ownTaskId)).toHaveLength(1);
    }, 30_000);

    it("answers a repeat with the first comment and wakes nobody again", async () => {
      const t = await setUp();
      const first = await t.send(method, "The build passed", uuid(1));
      await t.wokenFor(first.commentId!);
      const repeat = await t.send(method, "The build passed", uuid(1));
      const next = await t.send(method, "The release is out", uuid(2));
      expect(repeat).toEqual(first);
      expect(await t.comments()).toHaveLength(2);
      expect(await t.wokenFor(next.commentId!)).toEqual([first.commentId, next.commentId].sort());
      // A repeated task update still writes a second activity row, for a person as for an agent: not changed here.
      if (method === "POST") expect(await t.activity()).toEqual([first.commentId, next.commentId]);
    }, 30_000);

    it("does not reopen a finished task again for a repeat", async () => {
      const t = await setUp();
      await t.set({ status: "done", assigneeAgentId: t.f.agentId });
      const first = await t.send(method, "One more thing to do", uuid(1), { resume: true });
      expect({ status: first.status, task: await t.status() }).toEqual({ status: ok, task: "todo" });
      await t.set({ status: "done" });
      expect(await t.send(method, "One more thing to do", uuid(1), { resume: true })).toEqual(first);
      expect(await t.status()).toBe("done");
    }, 30_000);

    it("delivers the comment on a retry when the first request failed after it was saved, and only once", async () => {
      const t = await setUp();
      const first = await withActivityTrigger("raise exception 'the activity log is not available'", () => t.send(method, "The build passed", uuid(1)));
      expect(first.status).toBe(500);
      const [saved] = await t.comments();
      expect(await t.wakes()).toEqual([]);
      const retry = await t.send(method, "The build passed", uuid(1));
      expect(retry).toEqual({ status: ok, commentId: saved!.id, error: undefined });
      expect(await t.wokenFor(saved!.id)).toEqual([saved!.id]);
      expect(await t.send(method, "The build passed", uuid(1))).toEqual(retry);
      const next = await t.send(method, "The release is out", uuid(2));
      expect(await t.wokenFor(next.commentId!)).toEqual([saved!.id, next.commentId].sort());
      expect(await t.comments()).toHaveLength(2);
      if (method === "POST") expect(await t.activity()).toEqual([saved!.id, next.commentId]);
    }, 30_000);

    it("keeps two companies apart when their agents use the same id", async () => {
      const [ours, theirs] = [await setUp(), await setUp()];
      const own = await ours.send(method, "Our numbers", uuid(1));
      expect(own.status).toBe(ok);
      const across = await theirs.send(method, "Our numbers", uuid(1), {}, ours.taskId);
      expect([403, 404]).toContain(across.status);
      expect(across.commentId).toBeUndefined();
      const other = await theirs.send(method, "Our numbers", uuid(1));
      expect(other.status).toBe(ok);
      expect(other.commentId).not.toBe(own.commentId);
      expect(await ours.comments()).toEqual([{ id: own.commentId, body: "Our numbers" }]);
      expect(await theirs.comments()).toEqual([{ id: other.commentId, body: "Our numbers" }]);
      expect(await theirs.wokenFor(other.commentId!)).toEqual([other.commentId]);
      expect(await ours.wokenFor(own.commentId!)).toEqual([own.commentId]);
    }, 30_000);

    it("saves one comment and one wake for two copies sent at once", async () => {
      const t = await setUp();
      const [first, second] = await Promise.all(await twoAtOnce(t.taskId, () => t.send(method, "The build passed", uuid(1))));
      const next = await t.send(method, "The release is out", uuid(2));
      expect(first!.status).toBe(ok);
      expect(second).toEqual(first);
      expect(await t.comments()).toHaveLength(2);
      expect(await t.wokenFor(next.commentId!)).toEqual([first!.commentId, next.commentId].sort());
      if (method === "POST") expect(await t.activity()).toEqual([first!.commentId, next.commentId]);
    }, 30_000);
  });

  it("does not answer the second of two copies before the comment's activity is saved", async () => {
    const t = await setUp();
    const key = 19511;
    await withActivityTrigger(`perform pg_advisory_xact_lock_shared(${key})`, async () => {
      const answers: Sent[] = [];
      let copies: Array<Promise<Sent>> = [];
      await server.db.transaction(async tx => {
        await tx.execute(sql`select pg_advisory_xact_lock(${key})`);
        copies = await twoAtOnce(t.taskId, async () => { const sent = await t.send("POST", "The build passed", uuid(1)); answers.push(sent); return sent; });
        // The first copy waits to write the activity. The other one waits with it, or has answered already.
        await expect.poll(async () => await lockWaiters() + answers.length, { timeout: 10_000 }).toBeGreaterThanOrEqual(2);
        expect(answers).toEqual([]);
      });
      const [first, second] = await Promise.all(copies);
      expect(first!.status).toBe(201);
      expect(second).toEqual(first);
      expect(await t.activity()).toEqual([first!.commentId]);
    });
  }, 30_000);

  it("records one approval for two copies of an approving comment", async () => {
    const t = await setUp();
    const policy = normalizeIssueExecutionPolicy({ stages: [{ id: randomUUID(), type: "review", participants: [{ type: "agent", agentId: t.f.agentId }] }] })!;
    const participant = { type: "agent" as const, agentId: t.f.agentId, userId: null };
    await t.set({
      status: "in_review", assigneeAgentId: t.f.agentId, executionPolicy: policy as unknown as Record<string, unknown>,
      executionState: { status: "pending", currentStageId: policy.stages[0]!.id, currentStageIndex: 0, currentStageType: "review",
        currentParticipant: participant, returnAssignee: { type: "agent", agentId: t.assigneeId, userId: null }, reviewRequest: null,
        completedStageIds: [], lastDecisionId: null, lastDecisionOutcome: null },
    });
    const [first, second] = await Promise.all(await twoAtOnce(t.taskId, () => t.send("POST", "## Review: APPROVED\n\nLooks good.", uuid(1))));
    expect(first!.status).toBe(201);
    expect(second).toEqual(first);
    expect(await t.status()).toBe("done");
    expect(await server.db.select({ outcome: issueExecutionDecisions.outcome }).from(issueExecutionDecisions)
      .where(and(eq(issueExecutionDecisions.companyId, t.f.companyId), eq(issueExecutionDecisions.issueId, t.taskId)))).toEqual([{ outcome: "approved" }]);
  }, 30_000);

  it("wakes the next reviewer once for an approving comment and its repeat", async () => {
    const t = await setUp();
    const policy = normalizeIssueExecutionPolicy({ stages: [t.f.agentId, t.assigneeId].map(agentId => (
      { id: randomUUID(), type: "review", participants: [{ type: "agent", agentId }] })) })!;
    await t.set({
      status: "in_review", assigneeAgentId: t.f.agentId, executionPolicy: policy as unknown as Record<string, unknown>,
      executionState: { status: "pending", currentStageId: policy.stages[0]!.id, currentStageIndex: 0, currentStageType: "review",
        currentParticipant: { type: "agent", agentId: t.f.agentId, userId: null }, returnAssignee: null, reviewRequest: null,
        completedStageIds: [], lastDecisionId: null, lastDecisionOutcome: null },
    });
    const first = await t.send("POST", "## Review: APPROVED\n\nLooks good.", uuid(1));
    expect(first.status).toBe(201);
    await expect.poll(t.wakes, { timeout: 5_000 }).toHaveLength(1);
    expect(await t.send("POST", "## Review: APPROVED\n\nLooks good.", uuid(1))).toEqual(first);
    const next = await t.send("POST", "One more note", uuid(2));
    expect(await t.wokenFor(next.commentId!)).toHaveLength(2);
  }, 30_000);

  it("Control: a readable id keeps the same text under two ids as two comments", async () => {
    const t = await setUp();
    await t.send("POST", "Still waiting on the build", "review-note-1");
    await t.send("POST", "Still waiting on the build", "review-note-2");
    expect(await t.comments()).toHaveLength(2);
  }, 30_000);

  it("Control: without an id, the same text in one run stays one comment", async () => {
    const t = await setUp();
    const first = await t.send("POST", "Still waiting on the build");
    expect(await t.send("POST", "Still waiting on the build")).toEqual(first);
    expect(await t.comments()).toHaveLength(1);
  }, 30_000);
});
