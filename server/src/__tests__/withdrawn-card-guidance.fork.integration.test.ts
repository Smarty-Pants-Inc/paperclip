import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, decisions, heartbeatRuns, issueApprovals, issueComments, issueRelations, issues, issueThreadInteractions } from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { recoveryPostgresSupport as support } from "./helpers/recovery-postgres.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

/**
 * An agent withdraws a card and its task stays in review with nothing open to
 * answer: the server's answer says so and names the way out that fits the run.
 * Real server, real database; cards are made and withdrawn as an agent does it,
 * with the call_api tool and with a plain API call.
 */
if (!support.supported) throw new Error(`Withdrawn-card guidance tests require PostgreSQL: ${support.reason}`);
describe("the answer to a card withdrawal names the way out of an empty review", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  const originalSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
  type Fixture = Awaited<ReturnType<typeof server.fixture>>;
  type Answer = { status: number; data: Record<string, any> };
  type Way = "call_api" | "plain API";
  const QUESTION = { kind: "ask_user_questions", continuationPolicy: "none",
    payload: { version: 1, questions: [{ id: "q", prompt: "Which one?", selectionMode: "single", options: [{ id: "a", label: "A" }] }] } };
  const CONFIRMATION = { kind: "request_confirmation", continuationPolicy: "none", payload: { version: 1, prompt: "Go ahead?" } };

  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    server = await startRunnerApiTestServer({ humanSessions: true });
  }, 90_000);
  afterAll(async () => {
    await server?.close();
    if (originalSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
    else process.env.PAPERCLIP_AGENT_JWT_SECRET = originalSecret;
  });

  // The fixture's run works on `issueId`; `blockerId` is another task of the same agent.
  const fixture = (options: Parameters<typeof server.fixture>[0] = {}) =>
    server.fixture({ connectionScenario: "fresh", disableWakeOnDemand: true, ...options });
  async function call(f: Fixture, way: Way, operationId: string, pathParams: Record<string, string>, body?: unknown, runId = f.runId): Promise<Answer> {
    if (way === "call_api") {
      return await f.authority.execute({ tool: "call_api", callId: randomUUID(),
        arguments: { operationId, pathParams, ...(body === undefined ? {} : { body }) } }) as Answer;
    }
    const [method, template] = operationId.split(" ") as [string, string];
    const token = createLocalAgentJwt(f.agentId, f.companyId, "paperclip_runner", runId, f.responsibleUserId);
    const response = await fetch(`${server.apiUrl}${template.replace(/\{(\w+)\}/g, (_, key: string) => pathParams[key]!)}`, {
      method, headers: { "Content-Type": "application/json", Authorization: `Bearer ${token}`, "X-Paperclip-Run-Id": runId },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    });
    return { status: response.status, data: await response.json() as Record<string, any> };
  }
  /** A card is made by a run on its own task: the fixture's run, or an earlier run of the other task. */
  async function ask(f: Fixture, id: string, card: Record<string, unknown> = QUESTION) {
    const runId = id === f.issueId ? f.runId : randomUUID();
    if (runId !== f.runId) {
      await server.db.insert(heartbeatRuns).values({ id: runId, companyId: f.companyId, agentId: f.agentId, status: "running",
        responsibleUserId: f.responsibleUserId, invocationSource: "assignment", contextSnapshot: { issueId: id } });
    }
    const made = await call(f, "plain API", "POST /api/issues/{id}/interactions", { id }, card, runId);
    expect(made.status, JSON.stringify(made.data)).toBe(201);
    if (runId !== f.runId) {
      await server.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    }
    return made.data.id as string;
  }
  const withdraw = (f: Fixture, way: Way, id: string, interactionId: string) =>
    call(f, way, "POST /api/issues/{id}/interactions/{interactionId}/withdraw", { id, interactionId }, {});
  const setStatus = (f: Fixture, id: string, status: string) => call(f, "plain API", "PATCH /api/issues/{id}", { id }, { status });
  const statusOf = async (id: string) =>
    (await server.db.select({ status: issues.status }).from(issues).where(eq(issues.id, id)))[0]!.status;
  /** Another task of the agent, in review behind one open card. */
  async function reviewedTask(f: Fixture) {
    const card = await ask(f, f.blockerId);
    expect((await setStatus(f, f.blockerId, "in_review")).status).toBe(200);
    return card;
  }

  it.each(["call_api", "plain API"] as const)("from another task's run (%s): set the status, and doing so ends the review", async (way) => {
    const f = await fixture();
    const card = await reviewedTask(f);
    const answer = await withdraw(f, way, f.blockerId, card);
    expect(answer.status).toBe(200);
    expect(answer.data).toMatchObject({ id: card, issueId: f.blockerId, status: "cancelled", result: { outcome: "withdrawn" } });
    expect(Object.keys(answer.data)[0], "the line comes first").toBe("guidance");
    expect(answer.data.guidance).toContain("still in review with nothing open to answer");
    expect(answer.data.guidance).toContain(`PATCH /api/issues/${f.blockerId} with status "done" if the task is finished`);
    expect(answer.data.guidance).toContain("resume: true");
    expect(answer.data.guidance).toContain("set_task_monitor");
    expect(answer.data.guidance).not.toContain("paperclip_finish");
    expect(await statusOf(f.blockerId), "the server changes no status by itself").toBe("in_review");
    expect((await setStatus(f, f.blockerId, "done")).status).toBe(200);
    expect(await statusOf(f.blockerId)).toBe("done");
  });

  // Keep the agent's one slot occupied so a wake can be observed without dispatching a worker.
  const runtimeConfig = { heartbeat: { enabled: false, wakeOnDemand: true, maxConcurrentRuns: 1 } };
  const enableWakes = (f: Fixture) => server.db.update(agents).set({ runtimeConfig }).where(eq(agents.id, f.agentId));
  const wakes = async (f: Fixture, id = f.blockerId) => (await server.db.select().from(agentWakeupRequests)
    .where(eq(agentWakeupRequests.companyId, f.companyId)))
    .filter(w => w.payload?.issueId === id && ["queued", "deferred_issue_execution", "claimed"].includes(w.status));
  async function reviewPaths(f: Fixture) {
    const read = await call(f, "plain API", "GET /api/issues/{id}", { id: f.blockerId });
    expect(read.status).toBe(200);
    expect(read.data.status).toBe("in_review");
    return read.data.reviewAttention.paths as { kind: string; ref: string | null }[];
  }

  it("a single PATCH combining the status and resume comment cannot take the task out of review", async () => {
    const f = await fixture();
    const answer = await withdraw(f, "call_api", f.blockerId, await reviewedTask(f));
    expect(answer.status).toBe(200);
    const combined = await call(f, "call_api", "PATCH /api/issues/{id}", { id: f.blockerId },
      { status: "in_progress", comment: "Please continue.", resume: true });
    expect(combined.status, JSON.stringify(combined.data)).toBe(409);
    expect(await statusOf(f.blockerId)).toBe("in_review");
    expect(answer.data.guidance).not.toContain("plus a comment");
  });

  it("runs now in two calls: PATCH in_progress first, then a resume comment queues work on that task", async () => {
    const f = await fixture();
    const card = await reviewedTask(f);
    await enableWakes(f);
    const answer = await withdraw(f, "call_api", f.blockerId, card);
    expect(answer.status).toBe(200);
    expect(await reviewPaths(f)).toEqual([]);
    const patch = await call(f, "call_api", "PATCH /api/issues/{id}", { id: f.blockerId }, { status: "in_progress" });
    expect(patch.status, JSON.stringify(patch.data)).toBe(200);
    expect(await statusOf(f.blockerId)).toBe("in_progress");
    const comment = await f.authority.execute({ tool: "comment_on_task", callId: randomUUID(),
      arguments: { taskId: f.blockerId, body: "Please continue.", resume: true } }) as Answer;
    expect(comment.status, JSON.stringify(comment.data)).toBe(201);
    // Comment delivery is asynchronous. Wait for this comment's own wake, not just any activity.
    await expect.poll(() => wakes(f), { timeout: 10_000 }).toContainEqual(expect.objectContaining({
      agentId: f.agentId, payload: expect.objectContaining({ commentId: comment.data.id, resumeIntent: true }),
    }));
    expect(answer.data.guidance).toContain('two calls: first PATCH with status "in_progress", then post a comment with resume: true (runs now)');
  });

  it("runs later: PATCH in_progress, then set_task_monitor with the withdrawn card's taskId", async () => {
    const f = await fixture();
    const answer = await withdraw(f, "call_api", f.blockerId, await reviewedTask(f));
    expect(answer.data.guidance).toContain(`set_task_monitor with taskId "${f.blockerId}" (later)`);
    expect(await statusOf(f.blockerId)).toBe("in_review");
    expect((await setStatus(f, f.blockerId, "in_progress")).status).toBe(200);
    const nextCheckAt = new Date(Date.now() + 3_600_000).toISOString();
    const scheduled = await f.authority.execute({ tool: "set_task_monitor", callId: randomUUID(),
      arguments: { taskId: f.blockerId, idempotencyKey: randomUUID(), monitor: { nextCheckAt, notes: "Look again" } } });
    expect(scheduled).toMatchObject({ taskId: f.blockerId, monitor: { nextCheckAt, status: "scheduled" } });
    const [saved] = await server.db.select({ status: issues.status, next: issues.monitorNextCheckAt })
      .from(issues).where(eq(issues.id, f.blockerId));
    expect(saved).toEqual({ status: "in_progress", next: new Date(nextCheckAt) });
  });

  it("stays away from another task's run while the target has a live run", async () => {
    const f = await fixture();
    const card = await reviewedTask(f);
    const runId = randomUUID();
    await server.db.insert(heartbeatRuns).values({ id: runId, companyId: f.companyId, agentId: f.agentId,
      status: "running", runtimeMode: "native", nativeIssueId: f.blockerId, contextSnapshot: { issueId: f.blockerId } });
    await server.db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, f.blockerId));
    const answer = await withdraw(f, "call_api", f.blockerId, card);
    expect(answer).toMatchObject({ status: 200, data: { id: card, status: "cancelled" } });
    expect(await reviewPaths(f)).toMatchObject([{ kind: "active_run", ref: runId }]);
    expect(answer.data).not.toHaveProperty("guidance");
  });

  async function claimedWake(f: Fixture, runId: string, id = f.blockerId) {
    const [wake] = await server.db.insert(agentWakeupRequests).values({
      companyId: f.companyId, agentId: f.agentId, source: "assignment", status: "claimed",
      claimedAt: new Date(), runId, payload: { issueId: id },
    }).returning();
    return wake!;
  }

  it("does not count the withdrawing run itself when it is not a native run", async () => {
    const f = await fixture();
    const card = await reviewedTask(f);
    const runId = randomUUID();
    await server.db.insert(heartbeatRuns).values({ id: runId, companyId: f.companyId, agentId: f.agentId,
      responsibleUserId: f.responsibleUserId, status: "running", runtimeMode: "legacy", contextSnapshot: { issueId: f.blockerId } });
    const wake = await claimedWake(f, runId);
    const answer = await call(f, "plain API", "POST /api/issues/{id}/interactions/{interactionId}/withdraw",
      { id: f.blockerId, interactionId: card }, {}, runId);
    expect(answer.status, JSON.stringify(answer.data)).toBe(200);
    expect(await reviewPaths(f)).toMatchObject([
      { kind: "active_run", ref: runId }, { kind: "queued_wake", ref: wake.id },
    ]);
    expect(await wakes(f)).toEqual([wake]);
    expect(answer.data.guidance).toContain(`PATCH /api/issues/${f.blockerId}`);
  });

  it("stays away for another run's claimed wake even when that run is no longer active", async () => {
    const f = await fixture();
    const card = await reviewedTask(f);
    // The earlier run made this card. Only its wake still covers the review.
    const [source] = await server.db.select({ runId: issueThreadInteractions.sourceRunId })
      .from(issueThreadInteractions).where(eq(issueThreadInteractions.id, card));
    expect(source?.runId).toEqual(expect.any(String));
    const wake = await claimedWake(f, source!.runId!);
    const answer = await withdraw(f, "call_api", f.blockerId, card);
    expect(answer).toMatchObject({ status: 200, data: { id: card, status: "cancelled" } });
    expect(await reviewPaths(f)).toMatchObject([{ kind: "queued_wake", ref: wake.id }]);
    expect(await wakes(f)).toEqual([wake]);
    expect(answer.data).not.toHaveProperty("guidance");
  });

  /** A person comments through their own route. */
  async function personComments(f: Fixture, id: string) {
    const response = await fetch(`${server.apiUrl}/api/issues/${id}/comments`, {
      method: "POST", body: JSON.stringify({ body: "Please check one more detail." }),
      headers: { "Content-Type": "application/json", Origin: server.apiUrl, Cookie: await server.humanSession(f.responsibleUserId!) },
    });
    expect(response.status).toBe(201);
    return await response.json() as { id: string };
  }

  it("stays away and preserves a person's queued comment and its queued run", async () => {
    const f = await fixture();
    const card = await reviewedTask(f);
    await enableWakes(f);
    const comment = await personComments(f, f.blockerId);
    await expect.poll(() => wakes(f), { timeout: 10_000 }).toMatchObject([{
      requestedByActorType: "user", payload: { commentId: comment.id }, status: "queued", runId: expect.any(String),
    }]);
    const [queued] = await wakes(f);
    const answer = await withdraw(f, "call_api", f.blockerId, card);
    expect(answer).toMatchObject({ status: 200, data: { id: card, status: "cancelled" } });
    expect(await wakes(f)).toEqual([queued]);
    expect(await reviewPaths(f)).toEqual(expect.arrayContaining([
      expect.objectContaining({ kind: "queued_wake", ref: queued!.id }),
      expect.objectContaining({ kind: "active_run", ref: queued!.runId }),
    ]));
    expect(answer.data).not.toHaveProperty("guidance");
  });

  it("stays away from the task's own run while a person's comment waits for its turn", async () => {
    const f = await fixture();
    const card = await ask(f, f.issueId);
    await server.db.update(issues).set({ status: "in_review" }).where(eq(issues.id, f.issueId));
    await enableWakes(f);
    const comment = await personComments(f, f.issueId);
    await expect.poll(() => wakes(f, f.issueId), { timeout: 10_000 }).toMatchObject([{
      requestedByActorType: "user", payload: { commentId: comment.id }, status: "deferred_issue_execution", runId: null,
    }]);
    const waiting = await wakes(f, f.issueId);
    const answer = await withdraw(f, "call_api", f.issueId, card);
    expect(answer).toMatchObject({ status: 200, data: { id: card, status: "cancelled" } });
    expect(await statusOf(f.issueId)).toBe("in_review");
    expect(await wakes(f, f.issueId), "the comment still gets its turn").toEqual(waiting);
    expect(answer.data).not.toHaveProperty("guidance");
  });

  it("stays away for a person's deferred wake even before there is a run", async () => {
    const f = await fixture();
    const card = await reviewedTask(f);
    const commentId = randomUUID();
    await server.db.insert(issueComments).values({ id: commentId, companyId: f.companyId, issueId: f.blockerId,
      authorUserId: f.responsibleUserId, body: "Please check the last page." });
    const [wake] = await server.db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId,
      source: "automation", reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user",
      requestedByActorId: f.responsibleUserId, payload: { issueId: f.blockerId, commentId, mutation: "comment" } }).returning();
    const answer = await withdraw(f, "plain API", f.blockerId, card);
    expect(answer).toMatchObject({ status: 200, data: { id: card, status: "cancelled" } });
    expect(await wakes(f)).toEqual([wake]);
    expect(await reviewPaths(f)).toMatchObject([{ kind: "queued_wake", ref: wake!.id }]);
    expect(answer.data).not.toHaveProperty("guidance");
  });

  it("stays away when the former assignee's withdrawal itself wakes the new assignee", async () => {
    const f = await fixture();
    const card = await reviewedTask(f);
    const agentId = randomUUID();
    await server.db.insert(agents).values({ id: agentId, companyId: f.companyId, name: "New assignee",
      adapterType: "paperclip_runner", adapterConfig: { provider: "codex" }, status: "active", runtimeConfig });
    await server.db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId, status: "running", invocationSource: "timer" });
    await server.db.update(issues).set({ assigneeAgentId: agentId }).where(eq(issues.id, f.blockerId));
    expect(await reviewPaths(f)).toMatchObject([{ kind: "interaction", ref: card }]);
    expect(await wakes(f)).toEqual([]);
    const answer = await withdraw(f, "call_api", f.blockerId, card);
    expect(answer).toMatchObject({ status: 200, data: { id: card, status: "cancelled" } });
    expect(await wakes(f)).toMatchObject([{ agentId, payload: { interactionId: card, interactionStatus: "cancelled" } }]);
    expect(await statusOf(f.blockerId)).toBe("in_review");
    expect(answer.data).not.toHaveProperty("guidance");
  });

  /** Waits until PostgreSQL shows a session that waits for a lock of `holder` with a statement like `statement`. */
  async function blockedBy(holder: number, statement: string) {
    await expect.poll(async () => (await server.db.$client.unsafe(
      "select count(*)::int as n from pg_stat_activity where $1::int = any(pg_blocking_pids(pid)) and query ilike $2",
      [holder, statement]))[0]!.n, { timeout: 10_000, interval: 20 }).toBe(1);
  }
  /**
   * Withdraws a card and runs `change` at one exact point of the answer: the
   * task's row is read, everything that is read after it is not. The service
   * reads the task's labels right after its row, so a lock on the label table
   * holds it there. The route reads the labels at its start, too; a lock on the
   * task's row holds the withdrawal behind that read until the labels are locked.
   */
  async function withdrawAndChangeBetweenReads(f: Fixture, id: string, card: string, change: (answer: Promise<Answer>) => Promise<void>) {
    const { answer } = await server.db.transaction(async (labels) => {
      const labelsPid = Number((await labels.execute(sql`select pg_backend_pid() as pid`))[0]!.pid);
      const held = await server.db.transaction(async (task) => {
        const taskPid = Number((await task.execute(sql`select pg_backend_pid() as pid`))[0]!.pid);
        await task.execute(sql`select 1 from issues where id = ${id} for update`);
        const answer = withdraw(f, "plain API", id, card);
        await blockedBy(taskPid, '%from "issues"%for %update%');
        await labels.execute(sql`lock table issue_labels in access exclusive mode`);
        return { answer };
      });
      await blockedBy(labelsPid, '%from "issue_labels"%');
      const [saved] = await server.db.select({ status: issueThreadInteractions.status })
        .from(issueThreadInteractions).where(eq(issueThreadInteractions.id, card));
      expect(saved?.status, "the withdrawal is saved, only its answer is held").toBe("cancelled");
      await change(held.answer);
      return held;
    });
    return await answer;
  }

  it.each([
    ["another task's run", "left review", ["in_progress"]],
    ["another task's run", "left review and came back", ["in_progress", "in_review"]],
    ["the task's own run", "left review", ["in_progress"]],
  ] as const)("stays away from %s when the task %s while the server looked for open answers", async (from, _, statuses) => {
    const f = await fixture();
    const own = from === "the task's own run";
    const id = own ? f.issueId : f.blockerId;
    const card = own ? await ask(f, id) : await reviewedTask(f);
    if (own) await server.db.update(issues).set({ status: "in_review" }).where(eq(issues.id, id));
    const answer = await withdrawAndChangeBetweenReads(f, id, card, async () => {
      // As a woken run does it when it starts. A route would wait for the label lock.
      for (const status of statuses) await server.db.update(issues).set({ status }).where(eq(issues.id, id));
    });
    expect(answer).toMatchObject({ status: 200, data: { id: card, status: "cancelled" } });
    expect(await statusOf(id)).toBe(statuses.at(-1));
    expect(answer.data).not.toHaveProperty("guidance");
  });

  it.each(["another task's run", "the task's own run"] as const)("still comes from %s when a read had to wait for a moment", async (from) => {
    const f = await fixture();
    const own = from === "the task's own run";
    const id = own ? f.issueId : f.blockerId;
    const card = own ? await ask(f, id) : await reviewedTask(f);
    if (own) await server.db.update(issues).set({ status: "in_review" }).where(eq(issues.id, id));
    const answer = await withdrawAndChangeBetweenReads(f, id, card, async () => {});
    expect(answer.data.guidance).toContain("still in review with nothing open to answer");
  });

  it("stays away from the task's own run when the task let go of that run while the server looked", async () => {
    const f = await fixture();
    const card = await ask(f, f.issueId);
    await server.db.update(issues).set({ status: "in_review" }).where(eq(issues.id, f.issueId));
    const answer = await withdrawAndChangeBetweenReads(f, f.issueId, card, async () => {
      await server.db.update(issues).set({ executionRunId: null, checkoutRunId: null }).where(eq(issues.id, f.issueId));
    });
    expect(answer).toMatchObject({ status: 200, data: { id: card, status: "cancelled" } });
    expect(answer.data).not.toHaveProperty("guidance");
  });

  it("answers without the line when a read stays blocked: the withdrawal is saved already", async () => {
    const f = await fixture();
    const card = await reviewedTask(f);
    let answered: Answer | undefined;
    const answer = await withdrawAndChangeBetweenReads(f, f.blockerId, card, async (pending) => {
      // The lock is still held here.
      void pending.then((value) => { answered = value; });
      await expect.poll(() => answered?.status, { timeout: 10_000 }).toBe(200);
    });
    expect(answer.data).toMatchObject({ id: card, status: "cancelled" });
    expect(answer.data).not.toHaveProperty("guidance");
  });

  /** The task's open decision is replaced by a card after the server looked for cards and before it looks for decisions. */
  async function withdrawWhileDecisionBecomesCard(replace: boolean) {
    const f = await fixture();
    const made = await call(f, "call_api", "POST /api/companies/{companyId}/decisions", { companyId: f.companyId }, {
      title: "Keep it?", body: "Pick one.", options: [{ id: "keep", label: "Keep", effects: [] }], continuationPolicy: "none",
    });
    expect(made.status, JSON.stringify(made)).toBe(201);
    const card = await ask(f, f.issueId);
    await server.db.update(issues).set({ status: "in_review" }).where(eq(issues.id, f.issueId));
    if (!replace) await server.db.update(decisions).set({ status: "cancelled" }).where(eq(decisions.id, made.data.id));
    const pending = await server.db.transaction(async (tx) => {
      const pid = Number((await tx.execute(sql`select pg_backend_pid() as pid`))[0]!.pid);
      await tx.execute(sql`lock table decisions in access exclusive mode`);
      const answer = withdraw(f, "plain API", f.issueId, card);
      await blockedBy(pid, '%from "decisions"%');
      if (replace) {
        const [old] = await tx.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.id, card));
        await tx.insert(issueThreadInteractions).values({ ...old!, id: randomUUID(), idempotencyKey: null, status: "pending", result: null, resolvedAt: null });
        await tx.update(decisions).set({ status: "cancelled" }).where(eq(decisions.id, made.data.id));
      }
      return { answer };
    });
    const answer = await pending.answer;
    expect(answer).toMatchObject({ status: 200, data: { id: card, status: "cancelled" } });
    return answer;
  }

  it("stays away when an open decision becomes a card between two reads: something was open all the time", async () => {
    expect((await withdrawWhileDecisionBecomesCard(true)).data).not.toHaveProperty("guidance");
    expect((await withdrawWhileDecisionBecomesCard(false)).data.guidance, "the same wait with nothing open").toContain("paperclip_finish");
  });

  it.each(["call_api", "plain API"] as const)("from the task's own run (%s): finish, because a status PATCH gets 409", async (way) => {
    const f = await fixture();
    const card = await ask(f, f.issueId);
    // A run woken on a task in review works while the task stays in review. The wake that started it is no waiting one.
    await server.db.update(issues).set({ status: "in_review" }).where(eq(issues.id, f.issueId));
    await claimedWake(f, f.runId, f.issueId);
    const answer = await withdraw(f, way, f.issueId, card);
    expect(answer.status).toBe(200);
    expect(answer.data.guidance).toContain('paperclip_finish as "done"');
    expect(answer.data.guidance).toContain('call set_task_monitor, then finish as "yielded" with continuation "monitor"');
    expect(answer.data.guidance, "a run cannot choose this continuation").not.toContain("same_agent");
    expect(answer.data.guidance).not.toContain("PATCH /api/issues/");
    const refused = await setStatus(f, f.issueId, "done");
    expect(refused.status).toBe(409);
    expect(refused.data.details.code).toBe("native_run_status_reported_by_finish");
  });

  it("stays away while another card is open, and comes with the last one", async () => {
    const f = await fixture();
    const first = await reviewedTask(f);
    const second = await ask(f, f.blockerId, CONFIRMATION);
    const kept = await withdraw(f, "call_api", f.blockerId, first);
    expect(kept.status).toBe(200);
    expect(kept.data).not.toHaveProperty("guidance");
    expect((await withdraw(f, "call_api", f.blockerId, second)).data.guidance).toContain("still in review");
  });

  /** The task already waits for one more task, which a run works on. */
  async function waitsFor(f: Fixture, id: string) {
    const [other] = await server.db.insert(issues).values({ companyId: f.companyId, title: "An earlier blocker",
      status: "in_progress", assigneeAgentId: f.agentId }).returning();
    const [run] = await server.db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "running",
      responsibleUserId: f.responsibleUserId, invocationSource: "assignment", contextSnapshot: { issueId: other!.id } }).returning();
    await server.db.update(issues).set({ executionRunId: run!.id }).where(eq(issues.id, other!.id));
    await server.db.insert(issueRelations).values({ companyId: f.companyId, issueId: other!.id, relatedIssueId: id, type: "blocks" });
    return other!.id;
  }

  it("names the way for a question that moved to another task's card, and that way works for both runs", async () => {
    // From another task's run: the new card is on the run's own task.
    const f = await fixture();
    const old = await reviewedTask(f);
    const earlier = await waitsFor(f, f.blockerId);
    await ask(f, f.issueId);
    const other = await withdraw(f, "call_api", f.blockerId, old);
    expect(other.data.guidance).toContain(
      'status "blocked" with that task\'s id and every id the task already waits for in blockedByIssueIds (it replaces the list)');
    const moved = await call(f, "call_api", "PATCH /api/issues/{id}", { id: f.blockerId }, { status: "blocked", blockedByIssueIds: [earlier, f.issueId] });
    expect(moved.status, JSON.stringify(moved.data)).toBe(200);
    expect(await statusOf(f.blockerId)).toBe("blocked");
    const read = await call(f, "plain API", "GET /api/issues/{id}", { id: f.blockerId });
    expect(read.data.blockerAttention.state).toBe("covered");
    expect(read.data.blockedBy.map((blocker: { id: string }) => blocker.id)).toHaveLength(2);
    expect(read.data.blockedBy.map((blocker: { id: string }) => blocker.id)).toEqual(expect.arrayContaining([earlier, f.issueId]));

    // From the task's own run: the new card is on the other task.
    const own = await fixture();
    await reviewedTask(own);
    const ownEarlier = await waitsFor(own, own.issueId);
    const card = await ask(own, own.issueId);
    await server.db.update(issues).set({ status: "in_review" }).where(eq(issues.id, own.issueId));
    const answer = await withdraw(own, "call_api", own.issueId, card);
    expect(answer.data.guidance).toContain(
      "call set_dependencies with that task's id and every id the task already waits for (it replaces the list), then paperclip_block");
    const set = await own.authority.execute({ tool: "set_dependencies", callId: randomUUID(),
      arguments: { blockedByTaskIds: [ownEarlier, own.blockerId], idempotencyKey: randomUUID() } }) as Record<string, unknown>;
    expect(set.disposition).toBe("applied");
    const after = await call(own, "plain API", "GET /api/issues/{id}", { id: own.issueId });
    expect(after.data.blockedBy.map((blocker: { id: string }) => blocker.id)).toHaveLength(2);
    expect(after.data.blockedBy.map((blocker: { id: string }) => blocker.id)).toEqual(expect.arrayContaining([ownEarlier, own.blockerId]));
  });

  it("from the task's own run: the monitor it names is a wait the server accepts, and with one set the line stays away", async () => {
    const f = await fixture();
    const first = await ask(f, f.issueId);
    await server.db.update(issues).set({ status: "in_review" }).where(eq(issues.id, f.issueId));
    expect((await withdraw(f, "call_api", f.issueId, first)).data.guidance).toContain("set_task_monitor");
    const nextCheckAt = new Date(Date.now() + 3_600_000).toISOString();
    const set = await f.authority.execute({ tool: "set_task_monitor", callId: randomUUID(),
      arguments: { idempotencyKey: randomUUID(), monitor: { nextCheckAt, notes: "Look again" } } }) as Record<string, any>;
    expect(set.monitor.nextCheckAt, JSON.stringify(set)).toBe(nextCheckAt);
    // What paperclip_finish takes a yielded run's continuation from.
    const context = await f.authority.execute({ tool: "get_task_context", callId: randomUUID(), arguments: {} }) as Record<string, any>;
    expect(context.completionContinuation?.kind).toBe("monitor");

    const second = await ask(f, f.issueId);
    const answer = await withdraw(f, "call_api", f.issueId, second);
    expect(answer.status).toBe(200);
    expect(await statusOf(f.issueId)).toBe("in_review");
    expect(answer.data).not.toHaveProperty("guidance");
  });

  it("comes from another task's run although a monitor is set: a monitor alone leaves the task in review", async () => {
    const f = await fixture();
    const card = await reviewedTask(f);
    await server.db.update(issues).set({ monitorNextCheckAt: new Date(Date.now() + 3_600_000) }).where(eq(issues.id, f.blockerId));
    expect((await withdraw(f, "call_api", f.blockerId, card)).data.guidance)
      .toMatch(/Without a next step it becomes.*A monitor without the status change keeps it in review/);
  });

  it("stays away while an approval is open on the task", async () => {
    const f = await fixture();
    const card = await reviewedTask(f);
    await server.db.insert(issueApprovals).values({ companyId: f.companyId, issueId: f.blockerId, approvalId: f.approvalId });
    const answer = await withdraw(f, "call_api", f.blockerId, card);
    expect(answer.status).toBe(200);
    expect(answer.data).not.toHaveProperty("guidance");
  });

  it("stays away while a human reviewer is assigned", async () => {
    const f = await fixture();
    const card = await reviewedTask(f);
    await server.db.update(issues).set({ assigneeAgentId: null, assigneeUserId: f.responsibleUserId }).where(eq(issues.id, f.blockerId));
    const answer = await withdraw(f, "call_api", f.blockerId, card);
    expect(answer.status).toBe(200);
    expect(await reviewPaths(f)).toMatchObject([{ kind: "human_reviewer", ref: f.responsibleUserId }]);
    expect(answer.data).not.toHaveProperty("guidance");
  });

  it("stays away while a recovery is open", async () => {
    const f = await fixture();
    const card = await reviewedTask(f);
    const [recovery] = await server.db.insert(issues).values({ companyId: f.companyId, title: "Recover the task",
      originKind: "stranded_issue_recovery", originId: f.blockerId, status: "todo", assigneeAgentId: f.agentId }).returning();
    const answer = await withdraw(f, "call_api", f.blockerId, card);
    expect(answer.status).toBe(200);
    expect(await reviewPaths(f)).toMatchObject([{ kind: "recovery", ref: recovery!.id }]);
    expect(answer.data).not.toHaveProperty("guidance");
  });

  it("stays away when the task is not in review, in a chat, and for a person", async () => {
    const working = await fixture();
    const card = await ask(working, working.issueId);
    const workingAnswer = await withdraw(working, "call_api", working.issueId, card);
    expect(workingAnswer.status).toBe(200);
    expect(workingAnswer.data).not.toHaveProperty("guidance");

    const chat = await fixture({ conversation: true });
    const chatCard = await ask(chat, chat.issueId);
    await server.db.update(issues).set({ status: "in_review" }).where(eq(issues.id, chat.issueId));
    const chatAnswer = await withdraw(chat, "call_api", chat.issueId, chatCard);
    expect(chatAnswer.status).toBe(200);
    expect(chatAnswer.data).not.toHaveProperty("guidance");

    const f = await fixture();
    const personCard = await reviewedTask(f);
    const response = await fetch(`${server.apiUrl}/api/issues/${f.blockerId}/interactions/${personCard}/withdraw`, {
      method: "POST", body: "{}",
      headers: { "Content-Type": "application/json", Origin: server.apiUrl, Cookie: await server.humanSession(f.responsibleUserId!) },
    });
    expect(response.status).toBe(200);
    expect(await response.json()).not.toHaveProperty("guidance");
  });

  it("comes when the withdrawn card is a decision, and an open decision keeps it away", async () => {
    const f = await fixture();
    const decide = async () => {
      const made = await call(f, "call_api", "POST /api/companies/{companyId}/decisions", { companyId: f.companyId }, {
        title: "Keep it?", body: "Pick one.", options: [{ id: "keep", label: "Keep", effects: [] }], continuationPolicy: "none",
      });
      expect(made.status, JSON.stringify(made)).toBe(201);
      return made.data.id as string;
    };
    const decision = await decide();
    const card = await ask(f, f.issueId);
    await server.db.update(issues).set({ status: "in_review" }).where(eq(issues.id, f.issueId));
    const withdrawn = await withdraw(f, "call_api", f.issueId, card);
    expect(withdrawn.status).toBe(200);
    expect(withdrawn.data).not.toHaveProperty("guidance");
    const answer = await call(f, "call_api", "POST /api/decisions/{id}/cancel", { id: decision });
    expect(answer.status, JSON.stringify(answer)).toBe(200);
    expect(answer.data.status).toBe("cancelled");
    expect(answer.data.guidance).toContain("paperclip_finish");
  });
});
