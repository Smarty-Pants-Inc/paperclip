// Ours (fork-only), never-OK: an agent never reads back a card's question or choice id that holds one of the task's secret
// values (provider-input-redaction.ts: both registries of the task's runs and the reading run). A card whose ids hold one
// is withheld, and the task's other cards stay. In the task's cards (GET /issues/:id/interactions) and both chat-bootstrap
// forms a placeholder stands where it was, holding only what the server wrote; in the task's queue
// (GET /issues/:id/queued-comments) it is left out. A board user still reads them as stored.
// Each case was caught RED: the agent read the value back. Real PostgreSQL and the real issue routes; nothing is mocked.
import { randomUUID } from "node:crypto";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { agents, agentWakeupRequests, heartbeatRunEvents, heartbeatRuns, issueComments, issues, issueThreadInteractions } from "@paperclipai/db";
import { issueRoutes } from "../routes/issues.js";
import { createRunOutputSecretStore, createRunSecretRedactionRegistry } from "../services/run-secret-redaction.js";
import { describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";
import { hasConsumedInteractionResponse, INTERACTION_RESPONSE_READ_EVENT } from "../services/queued-interaction-response.js";
import { prepareHeartbeatTaskContext } from "../services/heartbeat/task-context.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";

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

  // Registered only after its card is answered: a card a person answered must not vanish from what the agent lists.
  const LATER = "MNBVCXZLKJHGFDSAPOIUMNBVCXZL";

  type Card = { id: string; withheld?: boolean } & Record<string, unknown>;

  it("an agent reads a placeholder where a withheld card stood, in all three reads, and it is not a read answer", async () => {
    const f = await task();
    const stored = async (values: Partial<typeof issueThreadInteractions.$inferInsert> & { kind: string; payload: unknown },
      at: number) => (await ctx.db.insert(issueThreadInteractions).values({ companyId: f.companyId, issueId: f.issueId,
      sourceRunId: f.runId, status: "answered", continuationPolicy: "wake_assignee", createdByAgentId: f.agentId,
      resolvedByUserId: f.userId, resolvedAt: new Date(), createdAt: new Date(Date.now() - 60_000 + at), ...values } as never)
      .returning())[0]!;
    const hidden = await stored({ kind: "ask_user_questions", title: "Lantern title", summary: "Lantern summary",
      idempotencyKey: "lantern-idempotency-key",
      payload: { version: 1, questions: [{ id: "which-lantern", prompt: "Which lantern should hang?", selectionMode: "single",
        required: true, allowOther: true, options: [{ id: `lantern-${LATER}`, label: "The harbor lantern" }] }] },
      result: { version: 1, answers: [{ questionId: "which-lantern", optionIds: [`lantern-${LATER}`],
        otherText: "Above the blue door" }] } }, 0);
    const safe = await answeredCard(f, "plain-choice");
    // A confirmation, which the resume-review projection reads the payload of; its resolver's id itself holds the value.
    const confirmation = await stored({ kind: "request_confirmation", status: "accepted", resolvedByUserId: `person-${LATER}`,
      payload: { version: 1, prompt: "Ship the lantern?" }, result: { version: 1, outcome: "accepted" } }, 120_000);
    // A readable completion review makes the card list run that projection too.
    const review = await stored({ kind: "request_confirmation", status: "pending", resolvedByUserId: null, resolvedAt: null,
      payload: { version: 1, prompt: "Is it done?", target: { type: "custom", key: "native_completion_review" } } }, 180_000);

    const agent = { type: "agent", source: "agent_jwt", agentId: f.agentId, companyId: f.companyId, runId: f.runId };
    const app = routeApp(ctx.db, agent as never, issueRoutes);
    const reads = async (as: typeof app) => {
      const list = await request(as).get(`/api/issues/${f.issueId}/interactions`);
      const one = await request(as).get(`/api/issues/${f.issueId}/chat-bootstrap`);
      const many = await request(as).get(`/api/companies/${f.companyId}/issues/chat-bootstrap`).query({ ids: f.issueId });
      return { status: [list.status, one.status, many.status],
        cards: [list.body, one.body.interactions, many.body.items?.[0]?.interactions] as Card[][] };
    };
    const person = await reads(f.app);
    await createRunSecretRedactionRegistry(ctx.db).register(f.companyId, f.runId, LATER);

    const seen = await reads(app);
    expect(seen.status).toEqual([200, 200, 200]);
    const placeholder = (card: typeof hidden, resolvedByUserId: string | null) => ({ id: card.id, companyId: f.companyId,
      issueId: f.issueId, kind: card.kind, status: card.status, createdByAgentId: f.agentId, createdByUserId: null,
      resolvedByAgentId: null, resolvedByUserId, createdAt: card.createdAt.toISOString(), updatedAt: card.updatedAt.toISOString(),
      resolvedAt: card.resolvedAt!.toISOString(), dismissedAt: null, withheld: true,
      withheldReason: "provider_input_id_holds_registered_value" });
    for (const cards of seen.cards) {
      expect(cards.map(card => card.id)).toEqual([hidden.id, safe.id, confirmation.id, review.id]);
      expect(cards[0]).toEqual(placeholder(hidden, f.userId));
      expect(cards[2]).toEqual(placeholder(confirmation, null));
      expect([cards[1]!.withheld, cards[3]!.withheld]).toEqual([undefined, undefined]);
      expect(JSON.stringify(cards)).not.toMatch(new RegExp(`${LATER}|lantern|blue door`, "i"));
    }
    // The run's read receipts name the card it was given, never the withheld one: that answer stays owed.
    const receipts = async () => (await ctx.db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.runId, f.runId), eq(heartbeatRunEvents.eventType, INTERACTION_RESPONSE_READ_EVENT))))
      .map(event => (event.payload as { interactionId: string }).interactionId);
    await expect.poll(receipts, { timeout: 10_000 }).toContain(safe.id);
    expect(await receipts()).toEqual([safe.id]);
    // What the person reads does not change.
    expect(await reads(f.app)).toEqual(person);
  }, 60_000);

  it("(B) an agent reading the task's cards never reads back an id that holds a registered value; its other cards stay", async () => {
    const f = await task();
    const refused = await answeredCard(f, REGISTERED);
    const safe = await answeredCard(f, "plain-choice");
    const agent = { type: "agent", source: "agent_jwt", agentId: f.agentId, companyId: f.companyId, runId: f.runId };
    const res = await request(routeApp(ctx.db, agent as never, issueRoutes)).get(`/api/issues/${f.issueId}/interactions`);
    const read = (id: string) => (res.body as Card[]).find(card => card.id === id);
    expect({ status: res.status, raw: JSON.stringify(res.body).includes(REGISTERED), refused: read(refused.id)?.withheld,
      safe: Boolean(read(safe.id)) && !read(safe.id)!.withheld })
      .toEqual({ status: 200, raw: false, refused: true, safe: true });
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
    const readable = (payload: { interactions?: Card[] } | undefined) =>
      (payload?.interactions ?? []).filter(card => !card.withheld).map(card => card.id);
    const seen = [readable(one.body), readable((many.body as { items?: Array<{ interactions?: Card[] }> }).items?.[0])];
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

  // A run's read receipt names the answer it read, in the answer's stored revision, so the answer counts as consumed once the
  // run replies and succeeds. The receipt must never keep the answer's text: an answer whose written text holds a registered
  // value is masked in what the agent reads, and its receipt is kept in the run's events.
  it("never-OK: a run's read receipt never stores a registered value, and still counts the answer as read", async () => {
    const f = await task();
    await answeredCard(f, REGISTERED);
    const [written] = await ctx.db.insert(issueThreadInteractions).values({ companyId: f.companyId, issueId: f.issueId,
      kind: "ask_user_questions", sourceRunId: f.runId, status: "answered", continuationPolicy: "wake_assignee",
      createdByAgentId: f.agentId, resolvedByUserId: f.userId, resolvedAt: new Date(),
      payload: { version: 1, questions: [{ id: "which-key", prompt: "Which key?", selectionMode: "single", required: true, allowOther: true,
        options: [{ id: "something-else", label: "Something else" }] }] },
      result: { version: 1, answers: [{ questionId: "which-key", optionIds: [], otherText: `Use ${REGISTERED} for it` }] } }).returning();
    const agent = { type: "agent", source: "agent_jwt", agentId: f.agentId, companyId: f.companyId, runId: f.runId };
    const res = await request(routeApp(ctx.db, agent as never, issueRoutes)).get(`/api/issues/${f.issueId}/interactions`);
    const receipts = async () => (await ctx.db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.runId, f.runId), eq(heartbeatRunEvents.eventType, INTERACTION_RESPONSE_READ_EVENT)))).map(event => event.payload);
    await expect.poll(async () => (await receipts()).some(payload => (payload as { interactionId?: string }).interactionId === written!.id),
      { timeout: 10_000 }).toBe(true);
    // The run replies on the task and succeeds: the answer it read counts as consumed.
    await ctx.db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorAgentId: f.agentId, createdByRunId: f.runId,
      authorType: "agent", body: "Done." });
    await ctx.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.runId));
    const consumed = await hasConsumedInteractionResponse(ctx.db, { companyId: f.companyId, issueId: f.issueId, runId: f.runId,
      agentId: f.agentId, payload: { mutation: "interaction", interactionId: written!.id, interactionStatus: "answered" } });
    expect({ status: res.status, response: JSON.stringify(res.body).includes(REGISTERED),
      receipt: JSON.stringify(await receipts()).includes(REGISTERED), consumed })
      .toEqual({ status: 200, response: false, receipt: false, consumed: true });
  }, 60_000);

  // An agent may accept or reject an ordinary confirmation (its resolver policy is 'anyone'). What the route returns to the
  // agent is the card as the agent may read it, never the stored card with a registered value in it.
  it("never-OK: an agent that accepts or rejects a card is never returned a registered value", async () => {
    const f = await task();
    const card = async () => (await ctx.db.insert(issueThreadInteractions).values({ companyId: f.companyId, issueId: f.issueId,
      kind: "request_confirmation", sourceRunId: f.runId, status: "pending", continuationPolicy: "none",
      payload: { version: 1, prompt: `Deploy with ${REGISTERED} and ${OUTPUT_ONLY}?` } }).returning())[0]!;
    const agent = { type: "agent", source: "agent_jwt", agentId: f.agentId, companyId: f.companyId, runId: f.runId };
    const app = routeApp(ctx.db, agent as never, issueRoutes);
    const accepted = await request(app).post(`/api/issues/${f.issueId}/interactions/${(await card()).id}/accept`).send({});
    const rejected = await request(app).post(`/api/issues/${f.issueId}/interactions/${(await card()).id}/reject`).send({});
    const sent = JSON.stringify([accepted.body, rejected.body]);
    expect({ status: [accepted.status, rejected.status], raw: sent.includes(REGISTERED) || sent.includes(OUTPUT_ONLY),
      resolved: [accepted.body?.status, rejected.body?.status] })
      .toEqual({ status: [200, 200], raw: false, resolved: ["accepted", "rejected"] });
  }, 60_000);

  // The continuation a run saves leaves out a card whose id holds a registered value, and keeps the task's other answers. An
  // agent reads the saved continuation back through its task-context tool (the full view): what it reads is masked like the
  // provider input, never the stored answer with a registered value in its text, and the refused card stays out.
  it("never-OK: an agent reading its run's saved continuation is never returned a registered value", async () => {
    const f = await task();
    const refused = await answeredCard(f, REGISTERED);
    const [written] = await ctx.db.insert(issueThreadInteractions).values({ companyId: f.companyId, issueId: f.issueId,
      kind: "ask_user_questions", sourceRunId: f.runId, status: "answered", continuationPolicy: "wake_assignee",
      createdByAgentId: f.agentId, resolvedByUserId: f.userId, resolvedAt: new Date(),
      payload: { version: 1, questions: [{ id: "why", prompt: "Why?", selectionMode: "single", required: true, allowOther: true,
        options: [{ id: "something-else", label: "Something else" }] }] },
      result: { version: 1, answers: [{ questionId: "why", optionIds: [], otherText: `Because ${REGISTERED} and ${OUTPUT_ONLY} expire` }] } })
      .returning();
    // The run's preparation for a plain message, and the continuation it saves on the run (as runtime selection saves it).
    const [comment] = await ctx.db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorUserId: f.userId,
      body: "Carry on, please." }).returning();
    const [run] = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const [agent] = await ctx.db.select().from(agents).where(eq(agents.id, f.agentId));
    const [issue] = await ctx.db.select().from(issues).where(eq(issues.id, f.issueId));
    const context: Record<string, unknown> = { issueId: f.issueId, taskId: f.issueId, wakeReason: "issue_commented",
      source: "issue.comment", wakeCommentId: comment!.id, wakeCommentIds: [comment!.id] };
    await prepareHeartbeatTaskContext(ctx.db, { run: run!, agent: agent!,
      task: { issueRef: issue as never, issueContext: issue as never, context, taskSession: null },
      policy: { trustPreset: { kind: "standard" } as never, experimentalInstanceSettings: {} as never, recovering: false },
      services: { issuesSvc: { getAncestors: async () => [] } as never, getPinnedSkillTestContext: async () => null } });
    const saved = JSON.stringify(context.executionContinuation ?? null);
    expect({ carriesSibling: saved.includes(written!.id), leftOut: !saved.includes(refused.id) }).toEqual({ carriesSibling: true, leftOut: true });
    await ctx.db.update(heartbeatRuns).set({ contextSnapshot: { ...(run!.contextSnapshot as Record<string, unknown>),
      executionContinuation: context.executionContinuation } }).where(eq(heartbeatRuns.id, f.runId));
    // The run's own binding, as the runner holds it (an assignment run, as the runner tools' own suite binds one).
    await ctx.db.update(heartbeatRuns).set({ responsibleUserId: null }).where(eq(heartbeatRuns.id, f.runId));
    const authority = new PaperclipRunnerToolAuthority(ctx.db, { companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, runId: f.runId });
    const read = JSON.stringify(await authority.execute({ tool: "get_task_context", callId: "full-context", arguments: { view: "full", offset: 0 } }));
    expect({ raw: read.includes(REGISTERED) || read.includes(OUTPUT_ONLY), refused: read.includes(`key-${REGISTERED}`),
      sibling: read.includes(written!.id) }).toEqual({ raw: false, refused: false, sibling: true });
  }, 60_000);
});
