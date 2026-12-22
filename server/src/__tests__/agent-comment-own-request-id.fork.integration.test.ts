// test-budget:allow-standalone-db: fork-only cases for an agent's own comment request id over the real routes; the owning route suites are upstream files that fork cases may not extend
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, heartbeatRuns, issueAttachments, issueComments, issues } from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { initializeRunIdentity } from "../services/run-identity.js";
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
    const headersFor = (runId: string) => {
      const token = createLocalAgentJwt(f.agentId, f.companyId, "paperclip_runner", runId, f.responsibleUserId);
      if (!token) throw new Error("Missing test agent identity");
      return { Authorization: `Bearer ${token}`, "X-Paperclip-Run-Id": runId };
    };
    let headers = headersFor(f.runId);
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
      /** The agent's first run is over, and its next one sends from here on. */
      async startNextRun() {
        const runId = randomUUID();
        await server.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() })
          .where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.id, f.runId)));
        await server.db.insert(heartbeatRuns).values({ id: runId, companyId: f.companyId, agentId: f.agentId, status: "running",
          responsibleUserId: f.responsibleUserId, invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId: f.issueId } });
        await initializeRunIdentity(server.db, { companyId: f.companyId, runId, issueId: f.issueId, responsibleUserId: f.responsibleUserId!, cause: "instruction" });
        headers = headersFor(runId);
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
  async function twoAtOnce(taskId: string, send: () => Promise<Sent>) {
    let copies: Array<Promise<Sent>> = [];
    await server.db.transaction(async tx => {
      await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, taskId)).for("update");
      copies = [send(), send()];
      await expect.poll(lockWaiters, { timeout: 10_000 }).toBeGreaterThanOrEqual(2);
    });
    return copies;
  }

  /** Runs `during` while PostgreSQL runs this statement before each new row of the table. */
  async function withTrigger<T>(table: "activity_log" | "agent_wakeup_requests", statement: string, during: () => Promise<T>) {
    await server.db.execute(sql.raw(`create or replace function on_new_row() returns trigger language plpgsql as $$ begin ${statement}; return new; end $$`));
    await server.db.execute(sql.raw(`create trigger on_new_row before insert on ${table} for each row execute function on_new_row()`));
    try {
      return await during();
    } finally {
      await server.db.execute(sql.raw(`drop trigger on_new_row on ${table}`));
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

    it("answers a repeat with the first comment, and wakes for it as before", async () => {
      const t = await setUp();
      const first = await t.send(method, "The build passed", uuid(1));
      await t.wokenFor(first.commentId!);
      expect(await t.send(method, "The build passed", uuid(1))).toEqual(first);
      expect(await t.comments()).toEqual([{ id: first.commentId, body: "The build passed" }]);
      await expect.poll(t.wakes, { timeout: 5_000 }).toEqual([first.commentId, first.commentId]);
    }, 30_000);

    it("answers a repeat from the agent's next run with the first comment", async () => {
      const t = await setUp();
      const first = await t.send(method, "The build passed", uuid(1));
      expect(first.status).toBe(ok);
      await t.startNextRun();
      expect(await t.send(method, "The build passed", uuid(1))).toEqual(first);
      expect(await t.comments()).toEqual([{ id: first.commentId, body: "The build passed" }]);
    }, 30_000);

    it("adds a later file under a used id to the first comment, as before", async () => {
      const t = await setUp();
      const [report, late] = [await t.upload("report.txt"), await t.upload("late.txt")];
      const send = (attachmentIds: string[]) => t.send(method, "The report", uuid(1), { attachmentIds }, t.ownTaskId);
      const first = await send([report]);
      expect(first.status).toBe(ok);
      expect((await send([report, late])).commentId).toBe(first.commentId);
      expect(await t.files(first.commentId!)).toEqual([report, late].sort());
      expect(await t.comments(t.ownTaskId)).toHaveLength(1);
    }, 30_000);

    it("delivers the comment on a retry when the first request failed after it was saved", async () => {
      const t = await setUp();
      const first = await withTrigger("activity_log", "if new.action = 'issue.comment_added' then raise exception 'refused'; end if",
        () => t.send(method, "The build passed", uuid(1)));
      expect(first.status).toBe(500);
      const [saved] = await t.comments();
      expect(await t.wakes()).toEqual([]);
      expect(await t.send(method, "The build passed", uuid(1))).toMatchObject({ status: ok, commentId: saved!.id });
      expect(await t.wokenFor(saved!.id)).toEqual([saved!.id]);
      expect(await t.comments()).toHaveLength(1);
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

    it("saves one comment for two copies sent at once", async () => {
      const t = await setUp();
      const [first, second] = await Promise.all(await twoAtOnce(t.taskId, () => t.send(method, "The build passed", uuid(1))));
      expect(first!.status).toBe(ok);
      expect(second).toEqual(first);
      expect(await t.comments()).toHaveLength(1);
    }, 30_000);
  });

  /** The first send's wake is refused by the database. The send itself succeeds, so the agent only knows of it by its retry. */
  async function sendWithRefusedWake(send: () => Promise<Sent>) {
    await server.db.execute(sql.raw("create sequence if not exists refused_wakes"));
    const refused = async () => Number((await server.db.execute<{ n: string }>(sql`select (case when is_called then last_value else 0 end)::text as n from refused_wakes`))[0]!.n);
    const before = await refused();
    return withTrigger("agent_wakeup_requests", "perform nextval('refused_wakes'); raise exception 'refused'", async () => {
      const sent = await send();
      await expect.poll(refused, { timeout: 5_000 }).toBeGreaterThan(before);
      return sent;
    });
  }

  it("tells the next reviewer of an approval on a retry, when the first wake was refused", async () => {
    const t = await setUp();
    const policy = normalizeIssueExecutionPolicy({ stages: [t.f.agentId, t.assigneeId].map(agentId => (
      { id: randomUUID(), type: "review", participants: [{ type: "agent", agentId }] })) })!;
    await t.set({
      status: "in_review", assigneeAgentId: t.f.agentId, executionPolicy: policy as unknown as Record<string, unknown>,
      executionState: { status: "pending", currentStageId: policy.stages[0]!.id, currentStageIndex: 0, currentStageType: "review",
        currentParticipant: { type: "agent", agentId: t.f.agentId, userId: null }, returnAssignee: null, reviewRequest: null,
        completedStageIds: [], lastDecisionId: null, lastDecisionOutcome: null },
    });
    const send = () => t.send("POST", "## Review: APPROVED\n\nLooks good.", uuid(1));
    const first = await sendWithRefusedWake(send);
    expect(first.status).toBe(201);
    expect(await t.wakes()).toEqual([]);
    expect(await send()).toEqual(first);
    await expect.poll(t.wakes, { timeout: 5_000 }).toEqual([first.commentId]);
  }, 30_000);

  it("tells a new assignee of the comment on a retry, when the first wake was refused", async () => {
    const t = await setUp();
    await t.set({ status: "todo", assigneeAgentId: null });
    const send = () => t.send("PATCH", "Please take this", uuid(1), { assigneeAgentId: t.assigneeId });
    const first = await sendWithRefusedWake(send);
    expect(first.status).toBe(200);
    expect(await t.wakes()).toEqual([]);
    expect(await send()).toEqual(first);
    await expect.poll(t.wakes, { timeout: 5_000 }).toEqual([first.commentId]);
  }, 30_000);

  it("refuses the id of a comment that was deleted", async () => {
    const t = await setUp();
    const first = await t.send("POST", "The build passed", uuid(1));
    await server.db.update(issueComments).set({ deletedAt: new Date() })
      .where(and(eq(issueComments.companyId, t.f.companyId), eq(issueComments.id, first.commentId!)));
    expect(await t.send("POST", "The build passed", uuid(1))).toMatchObject({ status: 409, error: CHANGED });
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
