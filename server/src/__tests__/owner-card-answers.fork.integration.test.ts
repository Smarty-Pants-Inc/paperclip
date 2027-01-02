import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import request from "supertest";
import { beforeEach, expect, it } from "vitest";
import {
  activityLog, agents, agentWakeupRequests, authUsers, companyMemberships, heartbeatRuns,
  issueComments, issues, issueThreadInteractions, runIdentityContexts, userCompanyPreferences,
} from "@paperclipai/db";
import { issueRoutes } from "../routes/issues.js";
import { primaryConversationWriteGate } from "../routes/primary-agent-gates.js";
import { primaryAgentListingRoutes } from "../routes/primary-agent-listing.js";
import { createRunSecretRedactionRegistry } from "../services/run-secret-redaction.js";
import { createIsolatedTestHome } from "./helpers/isolated-test-home.js";
import { recordCardOwner } from "../services/owner-answer-record.js";
import { describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";
import { statedAnswers } from "./helpers/stated-answers.fork.js";

describeEmbeddedPostgres("a card's answer by the person's own primary agent", () => {
  const ctx = useEmbeddedPostgres("owner-card-answers-");
  beforeEach(() => {
    // A registered value is encrypted with a key kept in the home folder.
    const home = createIsolatedTestHome();
    const previous = process.env.PAPERCLIP_HOME;
    process.env.PAPERCLIP_HOME = home.home;
    return () => {
      if (previous === undefined) delete process.env.PAPERCLIP_HOME;
      else process.env.PAPERCLIP_HOME = previous;
      home.cleanup();
    };
  });

  /** The person with the switch on, their primary agent in a run their own chat message started, and an agent that raises cards. */
  async function setup() {
    const { db } = ctx;
    const { companyId, userId, actor } = await seedCompanyWithBoardAccess(db, "Card answers");
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.test`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    const agentId = randomUUID();
    const askerId = randomUUID();
    for (const [id, name] of [[agentId, "Primary"], [askerId, "Asker"]] as const) {
      await db.insert(agents).values({ id, companyId, name, role: "general", status: "idle", adapterType: "process",
        runtimeConfig: { heartbeat: { wakeOnDemand: false } } });
      await db.insert(companyMemberships).values({ companyId, principalType: "agent", principalId: id,
        status: "active", membershipRole: "member" });
    }
    await db.insert(userCompanyPreferences).values({ companyId, userId, primaryAgentId: agentId, primaryAgentInitialized: true });
    const routes = (who: typeof actor | Express.Request["actor"]) =>
      routeApp(db, who as typeof actor, statedAnswers, primaryConversationWriteGate, primaryAgentListingRoutes, issueRoutes);
    const person = routes(actor);
    await request(person).put(`/api/companies/${companyId}/primary-agent/me/answers`).send({ enabled: true }).expect(200);

    // One direct message, one claimed wake and its accepted identity.
    const chatId = randomUUID();
    await db.insert(issues).values({ id: chatId, companyId, title: "Plan", status: "in_progress", assigneeAgentId: agentId,
      conversationAgentId: agentId, conversationUserId: userId, conversationState: "active", createdByUserId: userId });
    const commentId = randomUUID();
    await db.insert(issueComments).values({ id: commentId, companyId, issueId: chatId, authorUserId: userId, authorType: "user",
      clientRequestId: `chat-${randomUUID()}`, senderCredential: "session", body: "Please answer my card." });
    const context = { issueId: chatId, wakeCommentId: commentId, wakeCommentIds: [commentId] };
    const runId = randomUUID();
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, runId, source: "on_demand",
      triggerDetail: "manual", reason: "issue_commented", status: "claimed", requestedByActorType: "user",
      requestedByActorId: userId, idempotencyKey: `conversation-comment:${commentId}`,
      payload: { issueId: chatId, commentId, _paperclipWakeContext: { ...context, source: "issue.comment" } } }).returning();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", invocationSource: "on_demand",
      issueId: chatId, startedAt: new Date(), responsibleUserId: userId, wakeupRequestId: wake!.id,
      contextSnapshot: { ...context, taskId: chatId, conversationSessionGeneration: 0 } });
    const [identity] = await db.insert(runIdentityContexts).values({ companyId, runId, revision: 1, responsibleUserId: userId,
      messageId: commentId, cause: "conversation_message", correlationId: `chat-${runId}`, status: "accepted", acceptedAt: new Date() }).returning();
    await db.update(heartbeatRuns).set({ activeIdentityContextId: identity!.id }).where(eq(heartbeatRuns.id, runId));
    const agent = routes({ type: "agent", source: "agent_jwt", companyId, agentId, runId,
      onBehalfOfUserId: userId, onBehalfOfMemberships: [{ companyId, membershipRole: "owner", status: "active" }] });

    /**
     * A card for the person on its own open task: one agent's confirmations on one task replace each other. It was made a
     * minute ago, so it was there when the person wrote.
     */
    async function card(kind: string, payload: Record<string, unknown>, how: { onTheirTask?: boolean } = {}) {
      const issueId = randomUUID();
      // On the person's own task a card needs no addressee: it is theirs because the task is.
      await db.insert(issues).values({ id: issueId, companyId, title: "Draft", status: "in_progress", createdByAgentId: askerId,
        ...(how.onTheirTask ? { assigneeUserId: userId } : { assigneeAgentId: askerId }) });
      const sourceRunId = randomUUID();
      await db.insert(heartbeatRuns).values({ id: sourceRunId, companyId, agentId: askerId, status: "running",
        invocationSource: "assignment", issueId, startedAt: new Date() });
      const id = randomUUID();
      const made = new Date(Date.now() - 60_000);
      const [saved] = await db.insert(issueThreadInteractions).values({ id, companyId, issueId, sourceRunId, kind, status: "pending",
        continuationPolicy: "wake_assignee", createdByAgentId: askerId, requestedResolverPolicy: "human_only",
        effectiveResolverPolicy: "human_only", resolverPolicyProvenance: "explicit", effectiveResolverPolicySource: "requested",
        createdAt: made, updatedAt: made,
        addresseeUserId: how.onTheirTask ? null : userId, title: "For the person", payload: { version: 1, ...payload } } as typeof issueThreadInteractions.$inferInsert).returning();
      await recordCardOwner(db, saved!);
      const answer = (app: typeof person, verb: string, body: Record<string, unknown> = {}) =>
        request(app).post(`/api/issues/${issueId}/interactions/${id}/${verb}`).send(body);
      const read = async () => (await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.id, id)))[0]!;
      const events = async () => (await db.select().from(activityLog).where(and(eq(activityLog.companyId, companyId),
        eq(activityLog.entityId, issueId)))).filter(row => row.action.startsWith("issue.thread_interaction_"));
      return { id, issueId, sourceRunId, answer, read, events };
    }
    return { companyId, userId, agentId, askerId, chatId, runId, commentId, person, agent, card };
  }
  type World = Awaited<ReturnType<typeof setup>>;

  const confirmation = { prompt: "Publish the draft?", acceptLabel: "Publish", rejectLabel: "Hold" };
  const sections = { prompt: "Review each section", verdicts: ["approve", "reject"],
    items: [{ id: "intro", label: "Intro" }, { id: "pricing", label: "Pricing" }] };
  const approved = (...ids: string[]) => ({ verdicts: ids.map(id => ({ id, verdict: "approve" })) });
  /** Each answer route: the card, the answer, the saved status, the activity and what its row says besides the common part. */
  const answers = {
    "accept a confirmation": ["request_confirmation", confirmation, "accept", {}, "accepted", "accepted",
      { createdTaskCount: 0, skippedTaskCount: 0 }, "approved"],
    "reject a confirmation": ["request_confirmation", confirmation, "reject", { reason: "Not yet" }, "rejected", "rejected",
      { rejectionReason: "Not yet" }, "changes_requested"],
    "respond to questions": ["ask_user_questions", { questions: [{ id: "color", prompt: "Which color?", selectionMode: "single", required: true,
      options: [{ id: "green", label: "Green" }, { id: "blue", label: "Blue" }] }] }, "respond",
      { answers: [{ questionId: "color", optionIds: ["green"] }] }, "answered", "answered", { answeredQuestionCount: 1 }, "answered"],
    "give item verdicts": ["request_item_verdicts", sections, "verdicts", approved("pricing", "intro"), "answered", "item_verdicts_submitted",
      { submittedVerdictCount: 2, newlyResolvedItemCount: 2, newlyResolvedItemIds: ["pricing", "intro"], complete: true }, "answered"],
    "submit a decision": ["request_decision_view", { prompt: "Pick the posts", html: "<p>Posts</p>" }, "decision",
      { value: { approved: ["blog"] }, summary: "Approve blog" }, "answered", "decision_submitted", { summary: "Approve blog" }, "answered"],
  } as const;
  const names = Object.keys(answers) as Array<keyof typeof answers>;
  type Card = Awaited<ReturnType<World["card"]>>;

  /** The whole row of an answer for the person: it alone keeps the message that authorised it. */
  const rowOf = (w: World, answered: Card, name: keyof typeof answers) => {
    const [kind, , , body, status, event, details, outcome] = answers[name];
    return { action: `issue.thread_interaction_${event}`, actorType: "agent", actorId: w.agentId, agentId: w.agentId, runId: w.runId,
      details: { interactionId: answered.id, interactionKind: kind, interactionStatus: status, resolutionActorKind: "agent",
        requestedResolverPolicy: "human_only", effectiveResolverPolicy: "human_only", resolverPolicyProvenance: "explicit",
        effectiveResolverPolicySource: "requested", resolverAuthorizationReason: "allow_owner_primary_agent",
        answeredForUserId: w.userId, originCommentId: w.commentId, ownerAudienceReason: "addressee", ...details,
        handledForUserId: w.userId, receipt: { outcome, sourceKind: "issue_thread_interaction", sourceId: answered.id,
          issueId: answered.issueId, title: "For the person", actorUserId: null, actorAgentId: w.agentId } } };
  };
  const seen = ({ action, actorType, actorId, agentId, runId, details }: typeof activityLog.$inferSelect) =>
    ({ action, actorType, actorId, agentId, runId, details });

  it.each(names)("writes exactly one activity row when the agent answers: %s", async (name) => {
    const w = await setup();
    const [kind, payload, verb, body, status] = answers[name];
    const asked = await w.card(kind, payload);
    await asked.answer(w.agent, verb, body).expect(200);
    expect(await asked.read()).toMatchObject({ status, resolvedByAgentId: w.agentId, resolvedByRunId: w.runId, resolvedForUserId: w.userId });
    expect((await asked.events()).map(seen)).toEqual([rowOf(w, asked, name)]);
  }, 60_000);

  it.each(names)("leaves the card pending when the activity insert fails, then answers once: %s", async (name) => {
    const w = await setup();
    const [kind, payload, verb, body, status, event] = answers[name];
    const asked = await w.card(kind, payload);
    const pending = await asked.read();
    // Fail the actual INSERT, not the caller. NOT VALID leaves prior cases' events alone.
    await ctx.db.execute(sql.raw(`alter table activity_log add constraint refuse_answer check
      (action <> 'issue.thread_interaction_${event}') not valid`));
    let failed;
    try {
      failed = await asked.answer(w.agent, verb, body);
    } finally {
      await ctx.db.execute(sql`alter table activity_log drop constraint refuse_answer`);
    }
    const after = await asked.read();
    const fault = [failed.status, after.status, (await asked.events()).length];
    const retry = await asked.answer(w.agent, verb, body);
    const rows = await asked.events();
    expect({ fault, retry: [retry.status, (await asked.read()).status, rows.length] })
      .toEqual({ fault: [500, "pending", 0], retry: [200, status, 1] });
    expect(after).toEqual(pending);
    expect(rows.map(seen)).toEqual([rowOf(w, asked, name)]);
  }, 60_000);

  // The answer passes its first check, then waits for the task's lock. What changes meanwhile counts when it goes on.
  const meanwhile = {
    "the agent's run has finished": (tx: Pick<typeof ctx.db, "update">, w: World, _issueId: string) =>
      tx.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, w.runId)),
    "the task has gone private to the person": (tx: Pick<typeof ctx.db, "update">, _w: World, issueId: string) =>
      tx.update(issues).set({ visibility: "private" }).where(eq(issues.id, issueId)),
    "the person has written again": (_tx: unknown, w: World) => ctx.db.insert(issueComments).values({ companyId: w.companyId, issueId: w.chatId,
      authorUserId: w.userId, authorType: "user", clientRequestId: `chat-${randomUUID()}`, senderCredential: "session", body: "Stop. Do not accept anything." }),
  };
  it.each(Object.keys(meanwhile).flatMap(change => names.map(name => [change, name] as const)))(
    "refuses an answer that waited for the task's lock when %s: %s", async (change, name) => {
      const w = await setup();
      const [kind, payload, verb, body] = answers[name];
      const asked = await w.card(kind, payload);
      const before = await asked.read();
      let response!: Promise<request.Response>;
      await ctx.db.transaction(async tx => {
        await tx.select().from(issues).where(eq(issues.id, asked.issueId)).for("update");
        response = asked.answer(w.agent, verb, body).then(r => r);
        await expect.poll(async () => (await tx.execute(sql`select 1 from pg_locks
          where not granted and pg_backend_pid() = any(pg_blocking_pids(pid)) limit 1`)).length, { timeout: 10_000 }).toBe(1);
        await meanwhile[change as keyof typeof meanwhile](tx, w, asked.issueId);
      });
      const result = await response;
      const after = await asked.read();
      expect({ http: result.status, status: after.status, forPerson: after.resolvedForUserId, events: (await asked.events()).length })
        .toEqual({ http: 403, status: "pending", forPerson: null, events: 0 });
      expect(after).toEqual(before);
    }, 60_000);

  it.each([["given to somebody else", false, "interaction_human_only"], ["given to somebody else and back", true, "not_recorded_as_theirs"]] as const)(
    "refuses an answer to a card with no addressee that waited for the task's lock while the task was %s", async (_change, back, code) => {
      const w = await setup();
      const other = `user-${randomUUID()}`;
      await ctx.db.insert(companyMemberships).values({ companyId: w.companyId, principalType: "user", principalId: other,
        status: "active", membershipRole: "member" });
      const asked = await w.card("request_confirmation", confirmation, { onTheirTask: true });
      const give = (tx: Pick<typeof ctx.db, "update">, to: string) => tx.update(issues).set({ assigneeUserId: to }).where(eq(issues.id, asked.issueId));
      let response!: Promise<request.Response>;
      await ctx.db.transaction(async tx => {
        await give(tx, other);
        // The answer reads whose card it is from before this change, and waits for the lock that the change holds.
        response = asked.answer(w.agent, "accept").then(r => r);
        await expect.poll(async () => (await tx.execute(sql`select 1 from pg_locks
          where not granted and pg_backend_pid() = any(pg_blocking_pids(pid)) limit 1`)).length, { timeout: 10_000 }).toBe(1);
        if (back) await give(tx, w.userId);
      });
      const result = await response;
      expect([result.status, result.body.code, (await asked.read()).status, (await asked.events()).length]).toEqual([403, code, "pending", 0]);
      // With no such change, the same kind of card is answered.
      const kept = await w.card("request_confirmation", confirmation, { onTheirTask: true });
      await kept.answer(w.agent, "accept").expect(200);
    }, 60_000);

  it("writes one row for each part of a review, also when a repeated verdict changes nothing", async () => {
    const w = await setup();
    const asked = await w.card("request_item_verdicts", sections);
    for (const ids of [["intro"], ["intro"], ["pricing", "intro"]]) await asked.answer(w.agent, "verdicts", approved(...ids)).expect(200);
    const parts = (await asked.events()).map(row => row.details as Record<string, unknown>)
      .map(details => [details.submittedVerdictCount, details.newlyResolvedItemIds, details.complete, details.originCommentId]);
    expect(parts).toHaveLength(3);
    expect(parts).toEqual(expect.arrayContaining([[1, ["intro"], false, w.commentId], [1, [], false, w.commentId],
      [2, ["pricing"], true, w.commentId]]));
  }, 60_000);

  it("keeps a stale confirmation's own ending: expired, a conflict and no answer row", async () => {
    const w = await setup();
    const asked = await w.card("request_confirmation", { ...confirmation,
      target: { type: "issue_document", key: "plan", revisionId: randomUUID() } });
    await asked.answer(w.agent, "accept").expect(409);
    expect((await asked.read()).status).toBe("expired");
    expect(await asked.events()).toEqual([]);
  }, 60_000);

  it.each(["accept", "reject"])("leaves suggested tasks to the person: the agent's %s is refused, the person's own is not", async (verb) => {
    const w = await setup();
    const asked = await w.card("suggest_tasks", { tasks: [{ clientKey: "step", title: "Suggested step", assigneeAgentId: w.askerId }] });
    const pending = await asked.read();
    const written = async () => ({ events: (await asked.events()).length,
      tasks: (await ctx.db.select().from(issues).where(and(eq(issues.companyId, w.companyId), eq(issues.title, "Suggested step")))).length,
      wakes: (await ctx.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, w.askerId))).length });
    const refused = await asked.answer(w.agent, verb);
    expect({ http: refused.status, code: refused.body.code, ...await written() })
      .toEqual({ http: 403, code: "interaction_human_only", events: 0, tasks: 0, wakes: 0 });
    expect(await asked.read()).toEqual(pending);
    await asked.answer(w.person, verb).expect(200);
    expect(await asked.read()).toMatchObject({ status: `${verb}ed`, resolvedByUserId: w.userId, resolvedForUserId: null });
    expect(await written()).toMatchObject({ events: 1, tasks: verb === "accept" ? 1 : 0 });
  }, 60_000);

  it.each(names)("returns the agent its answered card without a value registered for the task: %s", async (name) => {
    const [kind, payload, verb, body, status] = answers[name];
    const value = "QWRTXYZMNPKLHGVJQWRTXYZMNPKL";
    for (const via of ["agent", "person"] as const) {
      const w = await setup();
      const asked = await w.card(kind, { ...payload, prompt: `Use ${value}?`, title: `Use ${value}?` });
      await createRunSecretRedactionRegistry(ctx.db).register(w.companyId, asked.sourceRunId, value);
      const response = await asked.answer(w[via], verb, body);
      expect({ http: response.status, id: response.body.id, status: response.body.status, holdsValue: response.text.includes(value) })
        .toEqual({ http: 200, id: asked.id, status, holdsValue: via === "person" });
      expect(JSON.stringify((await asked.read()).payload)).toContain(value);
    }
  }, 60_000);
});
