// Ours (fork-only), never-OK: an agent never reads back a card's question or choice id that holds one of the task's secret
// values (provider-input-redaction.ts: both registries of the task's runs and the reading run). A card whose ids hold one
// is left out of what the agent reads, and the task's other cards stay: the task's cards (GET /issues/:id/interactions),
// both chat-bootstrap forms, and the task's queue (GET /issues/:id/queued-comments). A board user still reads them as stored.
// Each case was caught RED: the agent read the value back. Real PostgreSQL and the real issue routes; nothing is mocked.
import { randomUUID } from "node:crypto";
import request from "supertest";
import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { agents, agentWakeupRequests, heartbeatRuns, issues, issueThreadInteractions } from "@paperclipai/db";
import { issueRoutes } from "../routes/issues.js";
import { createRunOutputSecretStore, createRunSecretRedactionRegistry } from "../services/run-secret-redaction.js";
import { describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

// A value registered for the task's run, and one its environment resolved to (the run's output registry only).
const REGISTERED = "QWRTXYZMNPKLHGVJQWRTXYZMNPKL";
const OUTPUT_ONLY = "ZXWVTSRQPNMLKJHGZXWVTSRQPN";

describeEmbeddedPostgres("an agent never reads back a card's id that holds a task's secret value", () => {
  const ctx = useEmbeddedPostgres("paperclip-provider-input-card-reads-");

  /** A task with a running native run that holds both kinds of registered values. */
  async function task() {
    const { companyId, userId, actor } = await seedCompanyWithBoardAccess(ctx.db, "Provider input");
    const [agent] = await ctx.db.insert(agents).values({ companyId, name: "Worker", role: "engineer", status: "running",
      adapterType: "paperclip_runner", adapterConfig: { provider: "codex" } }).returning();
    const issueId = randomUUID(), runId = randomUUID();
    await ctx.db.insert(issues).values({ id: issueId, companyId, title: "Task", status: "in_progress", assigneeAgentId: agent!.id });
    await ctx.db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: agent!.id, status: "running", runtimeMode: "native",
      nativeIssueId: issueId, invocationSource: "on_demand", startedAt: new Date(), runtimeModeResolvedAt: new Date(),
      responsibleUserId: userId, contextSnapshot: { issueId, taskId: issueId } });
    await ctx.db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    await createRunSecretRedactionRegistry(ctx.db).register(companyId, runId, REGISTERED);
    await createRunOutputSecretStore(ctx.db).registerAll(companyId, runId, [OUTPUT_ONLY]);
    return { companyId, userId, agentId: agent!.id, issueId, runId, app: routeApp(ctx.db, actor, issueRoutes) };
  }

  /** A card the agent asked, answered by the person, whose choice id holds `value`. */
  async function answeredCard(f: Awaited<ReturnType<typeof task>>, value: string) {
    const [interaction] = await ctx.db.insert(issueThreadInteractions).values({ companyId: f.companyId, issueId: f.issueId,
      kind: "ask_user_questions", sourceRunId: f.runId, status: "answered", continuationPolicy: "wake_assignee",
      createdByAgentId: f.agentId, resolvedByUserId: f.userId, resolvedAt: new Date(),
      payload: { version: 1, questions: [{ id: "which-key", prompt: "Which key?", selectionMode: "single", required: true, allowOther: false,
        options: [{ id: `key-${value}`, label: "The first" }] }] },
      result: { version: 1, answers: [{ questionId: "which-key", optionIds: [`key-${value}`] }] } }).returning();
    return interaction!;
  }

  it("(B) an agent reading the task's cards never reads back an id that holds a registered value; its other cards stay", async () => {
    const f = await task();
    const refused = await answeredCard(f, REGISTERED);
    const safe = await answeredCard(f, "plain-choice");
    const agent = { type: "agent", source: "agent_jwt", agentId: f.agentId, companyId: f.companyId, runId: f.runId };
    const res = await request(routeApp(ctx.db, agent as never, issueRoutes)).get(`/api/issues/${f.issueId}/interactions`);
    const ids = (res.body as Array<{ id: string }>).map(card => card.id);
    expect({ status: res.status, raw: JSON.stringify(res.body).includes(REGISTERED), refused: ids.includes(refused.id), safe: ids.includes(safe.id) })
      .toEqual({ status: 200, raw: false, refused: false, safe: true });
  }, 60_000);

  it("(B) an agent's chat bootstrap never carries back an id that holds a registered value; its other cards stay", async () => {
    const f = await task();
    const refused = await answeredCard(f, REGISTERED);
    // A value only the run's environment resolved to (its output registry).
    const outputOnly = await answeredCard(f, OUTPUT_ONLY);
    const safe = await answeredCard(f, "plain-choice");
    const agent = { type: "agent", source: "agent_jwt", agentId: f.agentId, companyId: f.companyId, runId: f.runId };
    const app = routeApp(ctx.db, agent as never, issueRoutes);
    const one = await request(app).get(`/api/issues/${f.issueId}/chat-bootstrap`);
    const many = await request(app).get(`/api/companies/${f.companyId}/issues/chat-bootstrap`).query({ ids: f.issueId });
    const cards = (payload: { interactions?: Array<{ id: string }> } | undefined) => (payload?.interactions ?? []).map(card => card.id);
    const seen = [cards(one.body), cards((many.body as { items?: Array<{ interactions?: Array<{ id: string }> }> }).items?.[0])];
    const sent = JSON.stringify([one.body, many.body]);
    expect({ status: [one.status, many.status], raw: sent.includes(REGISTERED) || sent.includes(OUTPUT_ONLY),
      refused: seen.map(ids => ids.includes(refused.id) || ids.includes(outputOnly.id)), safe: seen.map(ids => ids.includes(safe.id)) })
      .toEqual({ status: [200, 200], raw: false, refused: [false, false], safe: [true, true] });
  }, 60_000);

  it("(B) an agent reading the task's queue never reads back a queued card's id that holds a registered value", async () => {
    const f = await task();
    // A value only the run's environment resolved to (its output registry), in the card's choice id.
    const card = await answeredCard(f, OUTPUT_ONLY);
    await ctx.db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId, source: "automation",
      reason: "issue_commented", status: "deferred_issue_execution",
      payload: { issueId: f.issueId, mutation: "interaction", interactionId: card.id, interactionStatus: "answered" } });
    const agent = { type: "agent", source: "agent_jwt", agentId: f.agentId, companyId: f.companyId, runId: f.runId };
    const board = await request(f.app).get(`/api/issues/${f.issueId}/queued-comments`);
    const res = await request(routeApp(ctx.db, agent as never, issueRoutes)).get(`/api/issues/${f.issueId}/queued-comments`);
    expect({ boardSeesTheCard: JSON.stringify(board.body).includes(card.id), status: res.status, raw: JSON.stringify(res.body).includes(OUTPUT_ONLY) })
      .toEqual({ boardSeesTheCard: true, status: 200, raw: false });
  }, 60_000);
});
