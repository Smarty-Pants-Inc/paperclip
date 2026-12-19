// Fork guard: the answer a run reads masked must not reappear in query parameters or agent-facing card responses.
import { randomUUID } from "node:crypto";
import { channel } from "node:diagnostics_channel";
import { and, eq, sql } from "drizzle-orm";
import request from "supertest";
import { expect, it } from "vitest";
import { agents, heartbeatRunEvents, heartbeatRuns, issueComments, issues, issueThreadInteractions } from "@paperclipai/db";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { PaperclipRunnerSemanticAuthority } from "../services/native-runtime/runner-semantic-authority.js";
import { issueRoutes } from "../routes/issues.js";
import { INTERACTION_RESPONSE_READ_EVENT, recordInteractionResponseRead, resultRevisionSql } from "../services/queued-interaction-response.js";
import { createRunOutputSecretStore } from "../services/run-secret-redaction.js";
import { describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("agent card disclosure", () => {
  const ctx = useEmbeddedPostgres("paperclip-card-disclosure-");

  async function task() {
    const { companyId, userId, actor } = await seedCompanyWithBoardAccess(ctx.db, "Card projection");
    const agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    await ctx.db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "running",
      adapterType: "paperclip_runner", adapterConfig: { provider: "codex" } });
    await ctx.db.insert(issues).values({ id: issueId, companyId, title: "Task", status: "in_progress", assigneeAgentId: agentId });
    await ctx.db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
      nativeIssueId: issueId, invocationSource: "on_demand", startedAt: new Date(), runtimeModeResolvedAt: new Date(),
      responsibleUserId: userId, contextSnapshot: { issueId, taskId: issueId } });
    await ctx.db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const marker = `fixture-${randomUUID()}`;
    await createRunOutputSecretStore(ctx.db).registerAll(companyId, runId, [marker]);
    const agent = { type: "agent", source: "agent_jwt", companyId, agentId, runId };
    return { companyId, userId, agentId, issueId, runId, marker,
      app: routeApp(ctx.db, agent as never, issueRoutes), board: routeApp(ctx.db, actor, issueRoutes) };
  }

  async function writtenAnswer(f: Awaited<ReturnType<typeof task>>) {
    const [card] = await ctx.db.insert(issueThreadInteractions).values({ companyId: f.companyId, issueId: f.issueId,
      kind: "ask_user_questions", sourceRunId: f.runId, status: "answered", continuationPolicy: "wake_assignee",
      createdByAgentId: f.agentId, resolvedByUserId: f.userId, resolvedAt: new Date(),
      payload: { version: 1, questions: [{ id: "tree", prompt: "Which tree?", selectionMode: "single", required: true, allowOther: true,
        options: [{ id: "pine", label: "Pine" }] }] },
      result: { version: 1, answers: [{ questionId: "tree", optionIds: [], otherText: `Cedar ${f.marker}` }] } }).returning();
    return card!;
  }

  it("keeps query details out of the log when the read receipt cannot be appended", async () => {
    const f = await task();
    await writtenAnswer(f);
    // Occupy the next event sequence: the real append fails on the run/sequence unique index after HTTP finish.
    await ctx.db.insert(heartbeatRunEvents).values({ companyId: f.companyId, agentId: f.agentId, runId: f.runId,
      seq: 1, eventType: "fixture", stream: "system", level: "info" });
    const log = channel("tracing:pino_asJson:end");
    let warning: { rawError: boolean; code: unknown } | undefined;
    const observe = (message: unknown) => {
      const result = (message as { result?: string }).result;
      if (!result?.includes("could not record the interaction responses a run read")) return;
      const fields = JSON.parse(result);
      if (fields.runId === f.runId) warning = { rawError: "err" in fields || result.includes("params:"), code: fields.errorCode };
    };
    log.subscribe(observe);
    try {
      await request(f.app).get(`/api/issues/${f.issueId}/interactions`).expect(200);
      await expect.poll(() => Boolean(warning), { timeout: 10_000 }).toBe(true);
      expect(warning).toEqual({ rawError: false, code: "23505" });
    } finally {
      log.unsubscribe(observe);
    }
  }, 60_000);

  it("never rebinds a masked answer to record or deduplicate its read receipt", async () => {
    const f = await task();
    const card = await writtenAnswer(f);
    const [revision] = await ctx.db.select({ digest: resultRevisionSql(sql`${issueThreadInteractions.result}`) })
      .from(issueThreadInteractions).where(eq(issueThreadInteractions.id, card.id));
    const listed = { ...card, resultSha256: revision!.digest };
    const read = () => recordInteractionResponseRead(ctx.db, { companyId: f.companyId, runId: f.runId, agentId: f.agentId,
      issue: { id: f.issueId, companyId: f.companyId, assigneeAgentId: f.agentId }, interactions: [listed] });
    const receipts = () => ctx.db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.runId, f.runId), eq(heartbeatRunEvents.eventType, INTERACTION_RESPONSE_READ_EVENT)));
    // Observe the real driver's binds after setup; retain only counts, not the values.
    const previous = ctx.db.$client.options.debug;
    let bound = 0, queries = 0;
    ctx.db.$client.options.debug = (_connection, query, params) => {
      queries++;
      if (query.includes(f.marker) || JSON.stringify(params).includes(f.marker)) bound++;
    };
    try {
      const res = await request(f.app).get(`/api/issues/${f.issueId}/interactions`).expect(200);
      expect(res.body[0]).not.toHaveProperty("resultSha256");
      expect(res.body[0].result.answers[0].otherText).toContain("Cedar");
      expect(JSON.stringify(res.body).includes(f.marker)).toBe(false);
      await expect.poll(async () => (await receipts()).length, { timeout: 10_000 }).toBe(1);
      const first = bound;
      await read();
      expect(await receipts()).toEqual([{ payload: { issueId: f.issueId, interactionId: card.id, status: "answered",
        resolvedAt: card.resolvedAt!.toISOString(), resultSha256: revision!.digest } }]);
      expect(queries).toBeGreaterThan(0);
      expect({ first, duplicate: bound - first }).toEqual({ first: 0, duplicate: 0 });
    } finally {
      ctx.db.$client.options.debug = previous;
    }
    // A different revision saved between listing the card and finishing the response was never shown to this run.
    await ctx.db.update(issueThreadInteractions).set({ result: { version: 1, answers: [
      { questionId: "tree", optionIds: ["pine"] },
    ] } }).where(eq(issueThreadInteractions.id, card.id));
    await read();
    expect(await receipts()).toHaveLength(1);
  }, 60_000);

  async function pendingQuestion(f: Awaited<ReturnType<typeof task>>, optionId = "pine") {
    const [card] = await ctx.db.insert(issueThreadInteractions).values({ companyId: f.companyId, issueId: f.issueId,
      kind: "ask_user_questions", status: "pending", createdByAgentId: f.agentId, continuationPolicy: "none",
      title: `Tree ${f.marker}`, summary: `Forest ${f.marker}`,
      payload: { version: 1, questions: [{ id: "tree", prompt: "Which tree?", selectionMode: "single", required: true,
        options: [{ id: optionId, label: "Pine" }] }] } }).returning();
    return card!;
  }

  it("projects the withdrawn card for the assignee without changing the board's stored copy", async () => {
    const f = await task();
    const card = await pendingQuestion(f);
    const refused = await pendingQuestion(f, `pine-${f.marker}`);
    const withdraw = (id: string) => request(f.app).post(`/api/issues/${f.issueId}/interactions/${id}/withdraw`).send({}).expect(200);
    const ordinary = await withdraw(card.id);
    const omitted = await withdraw(refused.id);
    const board = await request(f.board).get(`/api/issues/${f.issueId}/interactions`).expect(200);
    expect(board.body.find((entry: { id: string }) => entry.id === card.id)?.title === card.title).toBe(true);
    expect(ordinary.body).toMatchObject({ id: card.id, status: "cancelled", title: expect.stringContaining("Tree") });
    expect({ exposed: JSON.stringify([ordinary.body, omitted.body]).includes(f.marker), keys: Object.keys(omitted.body).sort() })
      .toEqual({ exposed: false, keys: ["id", "status"] });
  }, 60_000);

  it("projects the nested conversational confirmation on first resolution and replay", async () => {
    const f = await task();
    const [card] = await ctx.db.insert(issueThreadInteractions).values({ companyId: f.companyId, issueId: f.issueId,
      kind: "request_confirmation", status: "pending", continuationPolicy: "none",
      payload: { version: 1, prompt: `Use cedar ${f.marker}?` } }).returning();
    const [comment] = await ctx.db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId,
      authorType: "user", authorUserId: f.userId, body: "Yes, use cedar." }).returning();
    const resolve = () => request(f.app).post(`/api/issues/${f.issueId}/interactions/${card!.id}/resolve-from-comment`)
      .send({ commentId: comment!.id, decision: "accept" }).expect(200);
    const first = await resolve();
    const replay = await resolve();
    for (const [response, deduplicated] of [[first, false], [replay, true]] as const) {
      expect(response.body).toMatchObject({ deduplicated, interaction: { id: card!.id, status: "accepted",
        payload: { prompt: expect.stringContaining("Use cedar") }, result: { commentId: comment!.id } } });
    }
    expect([first, replay].map(res => JSON.stringify(res.body).includes(f.marker))).toEqual([false, false]);
  }, 60_000);

  it("projects pending question titles and summaries in both native task readers", async () => {
    const f = await task();
    const card = await pendingQuestion(f);
    await ctx.db.update(heartbeatRuns).set({ responsibleUserId: null }).where(eq(heartbeatRuns.id, f.runId));
    const binding = { companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, runId: f.runId };
    const tool = new PaperclipRunnerToolAuthority(ctx.db, binding);
    const semantic = new PaperclipRunnerSemanticAuthority(ctx.db, binding);
    const direct = await tool.execute({ tool: "get_task_context", callId: "context", arguments: {} });
    const dispatched = await semantic.dispatch({ callId: "context", operationId: "get_task_context", input: {},
      correlation: { runId: f.runId, normalizedSessionId: randomUUID(), turnId: "turn", itemId: "item" } });
    const expected = { taskQuestionContext: { questions: [{ id: card.id, title: expect.stringContaining("Tree"),
      summary: expect.stringContaining("Forest"), historical: false }], truncated: false } };
    expect(direct).toMatchObject(expected);
    expect(dispatched).toMatchObject({ ok: true, value: expected });
    expect([direct, dispatched].map(value => JSON.stringify(value).includes(f.marker))).toEqual([false, false]);
  }, 60_000);
});
