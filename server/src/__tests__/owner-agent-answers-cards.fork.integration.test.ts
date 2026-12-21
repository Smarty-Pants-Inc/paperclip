// Fork suite: a person's own primary agent answers that person's cards and approvals, on its own server, when the person
// has turned on their own switch for the company. Black box through the real routes (issues, approvals, attention, the
// switch) on a real database, with made-up people: P (an owner) and K (a member), SP and SK their primary agents, W a
// worker that runs for P, X an agent that raises cards. Each step's pass line is the route's answer and what it wrote.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import request from "supertest";
import { expect, it } from "vitest";
import {
  activityLog,
  agents,
  agentWakeupRequests,
  approvals,
  authUsers,
  companies,
  companyMemberships,
  heartbeatRuns,
  issueComments,
  issues,
  issueThreadInteractions,
  principalPermissionGrants,
  userCompanyPreferences,
  userInboxAgentPolicies,
} from "@paperclipai/db";
import { agentRoutes } from "../routes/agents.js";
import { approvalRoutes } from "../routes/approvals.js";
import { attentionRoutes } from "../routes/attention.js";
import { issueRoutes } from "../routes/issues.js";
import { primaryAgentListingRoutes } from "../routes/primary-agent-listing.js";
import { primaryConversationWriteGate } from "../routes/primary-agent-gates.js";
import { describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("a person's own primary agent answers that person's cards and approvals (fork)", () => {
  const ctx = useEmbeddedPostgres("owner-agent-answers-");

  const QUESTION = {
    version: 1,
    questions: [{ id: "color", prompt: "Which color?", selectionMode: "single", required: true,
      options: [{ id: "green", label: "Green" }, { id: "blue", label: "Blue" }] }],
  };
  const CONFIRMATION = { version: 1, prompt: "Ship the draft?", acceptLabel: "Ship", rejectLabel: "Hold" };

  async function person(companyId: string, name: string, role: string) {
    const userId = `user-${randomUUID()}`;
    await ctx.db.insert(authUsers).values({ id: userId, name, email: `${userId}@example.test`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    await ctx.db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId,
      status: "active", membershipRole: role, updatedAt: new Date() });
    return userId;
  }

  async function agent(companyId: string, name: string, permissions: Record<string, unknown> = {}) {
    const [row] = await ctx.db.insert(agents).values({ companyId, name, role: "general", status: "idle",
      adapterType: "process", permissions }).returning();
    await ctx.db.insert(companyMemberships).values({ companyId, principalType: "agent", principalId: row!.id,
      status: "active", membershipRole: "member", updatedAt: new Date() });
    return row!.id;
  }

  /** The org OT: P (owner) and K (member), SP and SK their primary agents, W a worker, X an agent that raises cards. */
  async function world() {
    const seeded = await seedCompanyWithBoardAccess(ctx.db, "OT");
    const companyId = seeded.companyId;
    const P = seeded.userId;
    await ctx.db.insert(authUsers).values({ id: P, name: "Pat Example", email: `${P}@example.test`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    const K = await person(companyId, "Kim Example", "member");
    const SP = await agent(companyId, "Pat's agent");
    const SK = await agent(companyId, "Kim's agent");
    const W = await agent(companyId, "Worker");
    const X = await agent(companyId, "Asker");
    await ctx.db.insert(userCompanyPreferences).values([
      { companyId, userId: P, primaryAgentId: SP, primaryAgentInitialized: true },
      { companyId, userId: K, primaryAgentId: SK, primaryAgentInitialized: true },
    ]);
    const chat = async (agentId: string, userId: string, title: string) => (await ctx.db.insert(issues).values({
      companyId, title, status: "in_progress", assigneeAgentId: agentId, conversationAgentId: agentId,
      conversationUserId: userId, conversationState: "active", createdByUserId: userId }).returning())[0]!.id;
    const pChat = await chat(SP, P, "Pat and Pat's agent");
    const kChat = await chat(SK, K, "Kim and Kim's agent");
    // X's work task, made by X: its cards have no person by assignment, so only an addressee names one.
    const [work] = await ctx.db.insert(issues).values({ companyId, title: "Draft the launch note", status: "in_progress",
      assigneeAgentId: X, createdByAgentId: X }).returning();
    const xRun = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({ id: xRun, companyId, agentId: X, status: "running",
      invocationSource: "assignment", issueId: work!.id, startedAt: new Date(), contextSnapshot: { issueId: work!.id } });
    const people = { type: "board", source: "session", companyIds: [companyId], isInstanceAdmin: false };
    const asP = { ...people, userId: P, memberships: [{ companyId, membershipRole: "owner", status: "active" }] };
    const asK = { ...people, userId: K, memberships: [{ companyId, membershipRole: "member", status: "active" }] };
    return { companyId, P, K, SP, SK, W, X, pChat, kChat, work: work!.id, xRun, asP, asK };
  }
  type World = Awaited<ReturnType<typeof world>>;

  const mounts = [primaryConversationWriteGate, issueRoutes, approvalRoutes, attentionRoutes, primaryAgentListingRoutes,
    agentRoutes] as never[];
  const app = (actor: unknown) => routeApp(ctx.db, actor as never, ...(mounts as Parameters<typeof routeApp>[2][]));

  /** A run of `agentId` started by `who`'s own message in their chat `chatId` (revision 4's origin A), unless `start` says otherwise. */
  async function runFrom(w: World, agentId: string, who: string, chatId: string, start: {
    initiating?: Partial<typeof agentWakeupRequests.$inferInsert> | null;
    joined?: Array<Partial<typeof agentWakeupRequests.$inferInsert>>;
    context?: Record<string, unknown>;
    commentAuthor?: { authorUserId?: string | null; authorAgentId?: string | null };
  } = {}) {
    const runId = randomUUID();
    const [comment] = await ctx.db.insert(issueComments).values({ companyId: w.companyId, issueId: chatId,
      authorUserId: start.commentAuthor ? start.commentAuthor.authorUserId ?? null : who,
      authorAgentId: start.commentAuthor?.authorAgentId ?? null,
      authorType: start.commentAuthor?.authorAgentId ? "agent" : "user",
      body: "Answer my card: green, and approve the plan." }).returning();
    let wakeupRequestId: string | null = null;
    if (start.initiating !== null) {
      const [wake] = await ctx.db.insert(agentWakeupRequests).values({ companyId: w.companyId, agentId,
        source: "on_demand", triggerDetail: "manual", reason: "issue_commented", status: "claimed",
        requestedByActorType: "user", requestedByActorId: who, idempotencyKey: `conversation-comment:${comment!.id}`,
        payload: { issueId: chatId, commentId: comment!.id }, runId, ...(start.initiating ?? {}) }).returning();
      wakeupRequestId = wake!.id;
    }
    await ctx.db.insert(heartbeatRuns).values({ id: runId, companyId: w.companyId, agentId, status: "running",
      invocationSource: "on_demand", issueId: chatId, startedAt: new Date(), responsibleUserId: who, wakeupRequestId,
      contextSnapshot: { issueId: chatId, taskId: chatId, wakeCommentId: comment!.id, wakeCommentIds: [comment!.id],
        conversationSessionGeneration: 0,
        ...(start.context ?? {}) } });
    for (const joined of start.joined ?? []) {
      await ctx.db.insert(agentWakeupRequests).values({ companyId: w.companyId, agentId, source: "on_demand",
        reason: "issue_commented", status: "coalesced", runId, ...joined });
    }
    const actor = { type: "agent", source: "agent_jwt", companyId: w.companyId, agentId, runId, onBehalfOfUserId: who,
      onBehalfOfMemberships: [{ companyId: w.companyId, membershipRole: who === w.P ? "owner" : "member", status: "active" }] };
    return { runId, commentId: comment!.id, actor, http: app(actor) };
  }

  /** A card X raised on its work task; `values` overrides any column (payloads are stored as given). */
  async function card(w: World, values: Record<string, unknown> = {}) {
    const [row] = await ctx.db.insert(issueThreadInteractions).values({ companyId: w.companyId, issueId: w.work,
      kind: "ask_user_questions", status: "pending", continuationPolicy: "wake_assignee", createdByAgentId: w.X,
      sourceRunId: w.xRun, requestedResolverPolicy: "human_only", effectiveResolverPolicy: "human_only",
      resolverPolicyProvenance: "explicit", effectiveResolverPolicySource: "requested", addresseeUserId: w.P,
      title: "Pick a color", payload: QUESTION, ...values } as never).returning();
    return row!;
  }

  const answer = (http: ReturnType<typeof app>, w: World, cardId: string, issueId = w.work) =>
    request(http).post(`/api/issues/${issueId}/interactions/${cardId}/respond`)
      .send({ answers: [{ questionId: "color", optionIds: ["green"] }] });
  const accept = (http: ReturnType<typeof app>, issueId: string, cardId: string) =>
    request(http).post(`/api/issues/${issueId}/interactions/${cardId}/accept`).send({});
  const switchFor = (w: World, actor: unknown, enabled: boolean) =>
    request(app(actor)).put(`/api/companies/${w.companyId}/primary-agent/me/answers`).send({ enabled });
  const codeOf = (res: { body: { code?: string; details?: { code?: string } } }) => res.body.code ?? res.body.details?.code;
  const status = async (cardId: string) => (await ctx.db.select({ status: issueThreadInteractions.status })
    .from(issueThreadInteractions).where(eq(issueThreadInteractions.id, cardId)))[0]!.status;
  const resolvedFor = async (cardId: string) => (await ctx.db.execute(sql`select resolved_by_agent_id, resolved_by_run_id,
    resolved_by_user_id, resolved_for_user_id from issue_thread_interactions where id = ${cardId}`) as unknown as Array<Record<string, string | null>>)[0];
  const activityFor = (w: World, action: string) => ctx.db.select().from(activityLog)
    .where(and(eq(activityLog.companyId, w.companyId), eq(activityLog.action, action)));

  it("A0, A1: with P's switch on, SP answers P's human_only question from P's own message, recorded as SP for P", async () => {
    const w = await world();
    // A0: the binding, the switch and the inbox policy as the routes read them.
    const turnedOn = await switchFor(w, w.asP, true);
    expect(turnedOn.status, turnedOn.text).toBe(200);
    expect(turnedOn.body).toMatchObject({ primaryAgentId: w.SP, answersEnabled: true });
    const grants = await ctx.db.execute(sql`select principal_id, scope, granted_by_user_id from principal_permission_grants
      where company_id = ${w.companyId} and permission_key = 'inbox:read'`) as unknown as Array<Record<string, unknown>>;
    expect(grants).toEqual([{ principal_id: w.SP, scope: { userId: w.P }, granted_by_user_id: w.P }]);
    expect(await ctx.db.select().from(userInboxAgentPolicies).where(eq(userInboxAgentPolicies.userId, w.P))).toEqual([]);

    const question = await card(w);
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    const res = await answer(sp.http, w, question.id);
    expect(res.status, res.text).toBe(200);
    expect(res.body).toMatchObject({ status: "answered", resolvedByAgentId: w.SP, resolvedForUserId: w.P });
    expect(await resolvedFor(question.id)).toEqual({ resolved_by_agent_id: w.SP, resolved_by_run_id: sp.runId,
      resolved_by_user_id: null, resolved_for_user_id: w.P });
    const rows = await activityFor(w, "issue.thread_interaction_answered");
    expect(rows).toHaveLength(1);
    expect(rows[0]).toMatchObject({ actorType: "agent", actorId: w.SP, agentId: w.SP, runId: sp.runId });
    expect(rows[0]!.details).toMatchObject({ interactionId: question.id, answeredForUserId: w.P,
      originCommentId: sp.commentId, resolverAuthorizationReason: "allow_owner_primary_agent", handledForUserId: w.P,
      receipt: { outcome: "answered", actorUserId: null, actorAgentId: w.SP, sourceId: question.id } });
    // X is woken by the card's continuation: the task is assigned to X and the policy is wake_assignee.
    await expect.poll(async () => (await ctx.db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests)
      .where(eq(agentWakeupRequests.agentId, w.X))).length, { timeout: 10_000 }).toBeGreaterThanOrEqual(1);
  }, 60_000);

  it("A2: with P's switch never turned on, SP is refused with delegation_not_enabled and the card stays pending", async () => {
    const w = await world();
    const question = await card(w);
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    const res = await answer(sp.http, w, question.id);
    expect(res.status).toBe(403);
    expect(res.body.code).toBe("delegation_not_enabled");
    expect(await status(question.id)).toBe("pending");
  }, 60_000);

  it("A3: a card addressed to K is refused to SP as today, and stays pending", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const forK = await card(w, { addresseeUserId: w.K });
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    const res = await answer(sp.http, w, forK.id);
    expect(res.status).toBe(403);
    expect(res.body.code).toBe("interaction_human_only");
    expect(await status(forK.id)).toBe("pending");
  }, 60_000);

  it("A4: unaddressed cards are P's only by the fresh audience: assignee K no; instigator P yes; decision owner P yes; requester P no; P's chat with X yes", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const task = async (values: Partial<typeof issues.$inferInsert>) => (await ctx.db.insert(issues).values({
      companyId: w.companyId, title: "Task", status: "in_progress", ...values }).returning())[0]!.id;
    const forKTask = await task({ assigneeUserId: w.K, createdByAgentId: w.X });
    const byPTask = await task({ createdByUserId: w.P, assigneeAgentId: w.X });
    const ownerTask = await task({ createdByAgentId: w.X, assigneeAgentId: w.X });
    const xChat = await task({ assigneeAgentId: w.X, conversationAgentId: w.X, conversationUserId: w.P,
      conversationState: "active", createdByUserId: w.P });
    await ctx.db.update(companies).set({ defaultDecisionOwnerUserId: w.P }).where(eq(companies.id, w.companyId));
    const unaddressed = (issueId: string) => card(w, { issueId, addresseeUserId: null });
    const kCard = await unaddressed(forKTask);
    const instigatorCard = await unaddressed(byPTask);
    const ownerCard = await unaddressed(ownerTask);
    const chatCard = await unaddressed(xChat);
    const run = () => runFrom(w, w.SP, w.P, w.pChat);

    const toK = await answer((await run()).http, w, kCard.id, forKTask);
    expect([toK.status, toK.body.code]).toEqual([403, "interaction_human_only"]);
    const byInstigator = await answer((await run()).http, w, instigatorCard.id, byPTask);
    expect(byInstigator.status, byInstigator.text).toBe(200);
    expect(byInstigator.body.resolvedForUserId).toBe(w.P);
    const byOwner = await answer((await run()).http, w, ownerCard.id, ownerTask);
    expect(byOwner.status, byOwner.text).toBe(200);
    // The chat gate lets an agent acting for P write in P's own chat with X (the conversation's person is P), and the
    // card's fresh audience is P by `conversation`.
    const inChat = await answer((await run()).http, w, chatCard.id, xChat);
    expect(inChat.status, inChat.text).toBe(200);

    const [requested] = await ctx.db.insert(approvals).values({ companyId: w.companyId, type: "request_board_approval",
      requestedByUserId: w.P, payload: { title: "Approve the plan" } }).returning();
    const byRequester = await request((await run()).http).post(`/api/approvals/${requested!.id}/approve`).send({});
    expect([byRequester.status, codeOf(byRequester)]).toEqual([403, "board_access_required"]);
  }, 90_000);

  it("A5: SP may not accept the confirmation it raised for P; P's own chat reply recorded by the relay is the answer", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const earlier = await runFrom(w, w.SP, w.P, w.pChat);
    const own = await card(w, { issueId: w.pChat, kind: "request_confirmation", createdByAgentId: w.SP,
      sourceRunId: earlier.runId, payload: CONFIRMATION, title: "Ship the draft?" });
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    const refused = await accept(sp.http, w.pChat, own.id);
    expect([refused.status, refused.body.code]).toEqual([403, "interaction_creator_excluded"]);
    // P says yes in the chat, after the card; SP, the chat's running responder, records the reply through the relay.
    await ctx.db.update(issues).set({ executionRunId: sp.runId }).where(eq(issues.id, w.pChat));
    const [reply] = await ctx.db.insert(issueComments).values({ companyId: w.companyId, issueId: w.pChat,
      authorUserId: w.P, authorType: "user", body: "Yes, ship it." }).returning();
    const relayed = await request(sp.http).post(`/api/issues/${w.pChat}/interactions/${own.id}/resolve-from-comment`)
      .send({ commentId: reply!.id, decision: "accept" });
    expect(relayed.status, relayed.text).toBe(200);
    expect(relayed.body.interaction).toMatchObject({ status: "accepted", result: { commentId: reply!.id } });
    const [logged] = await activityFor(w, "issue.thread_interaction_accepted");
    expect(logged!.details).toMatchObject({ resolution: "relayed_human_decision", responseCommentId: reply!.id });
  }, 60_000);

  it("A6: runs that P's own message did not start, alone, are refused with the origin codes", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const cases: Array<[string, Parameters<typeof runFrom>[4], string]> = [
      ["a wake from X's comment", { initiating: { requestedByActorType: "agent", requestedByActorId: w.X } }, "origin_not_person"],
      ["a routine", { initiating: { source: "timer", reason: "routine_scheduled", requestedByActorType: "system",
        requestedByActorId: "routine-scheduler", idempotencyKey: `routine:${randomUUID()}` } }, "origin_not_person"],
      ["a monitor", { initiating: { source: "automation", reason: "issue_monitor_due", requestedByActorType: "system",
        requestedByActorId: "monitor", idempotencyKey: `monitor:${randomUUID()}` } }, "origin_not_person"],
      ["P's message joined by X's comment", { joined: [{ requestedByActorType: "agent", requestedByActorId: w.X,
        idempotencyKey: `comment:${randomUUID()}`, payload: { issueId: w.pChat } }] }, "origin_mixed"],
      ["a person from the company's default", { context: { executionIdentityCause: "company_default" } }, "origin_not_person"],
      ["a retry with no record of its start", { initiating: null, context: { retryOfRunId: randomUUID() } }, "origin_unproven"],
    ];
    for (const [label, start, code] of cases) {
      const question = await card(w);
      const sp = await runFrom(w, w.SP, w.P, w.pChat, start);
      const res = await answer(sp.http, w, question.id);
      expect([label, res.status, res.body.code]).toEqual([label, 403, code]);
      expect(await status(question.id)).toBe("pending");
    }
  }, 120_000);

  it("A7: W on P's card, SK on P's card, SK on K's own card with K's switch off, and the set-up login are refused as today", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const pCard = await card(w);
    const wRun = await runFrom(w, w.W, w.P, w.pChat);
    const byWorker = await answer(wRun.http, w, pCard.id);
    expect([byWorker.status, byWorker.body.code]).toEqual([403, "interaction_human_only"]);
    const sk = await runFrom(w, w.SK, w.K, w.kChat);
    const byOther = await answer(sk.http, w, pCard.id);
    expect([byOther.status, byOther.body.code]).toEqual([403, "interaction_human_only"]);
    const kCard = await card(w, { addresseeUserId: w.K });
    const onOwn = await answer(sk.http, w, kCard.id);
    expect([onOwn.status, onOwn.body.code]).toEqual([403, "delegation_not_enabled"]);
    // The set-up login: a board key, not the person signed in, cannot turn the switch on for P.
    const setupLogin = await switchFor(w, { ...w.asP, source: "board_key" }, true);
    expect(setupLogin.status).toBe(403);
    expect(await status(pCard.id)).toBe("pending");
    expect(await status(kCard.id)).toBe("pending");
  }, 60_000);

  it("A8: P's inbox policy disabled refuses SP with inbox_management_disabled; back to open, SP answers", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    await ctx.db.insert(userInboxAgentPolicies).values({ companyId: w.companyId, userId: w.P, mode: "disabled" });
    const question = await card(w);
    const disabled = await answer((await runFrom(w, w.SP, w.P, w.pChat)).http, w, question.id);
    expect([disabled.status, disabled.body.code]).toEqual([403, "inbox_management_disabled"]);
    await ctx.db.update(userInboxAgentPolicies).set({ mode: "open" }).where(eq(userInboxAgentPolicies.userId, w.P));
    const open = await answer((await runFrom(w, w.SP, w.P, w.pChat)).http, w, question.id);
    expect(open.status, open.text).toBe(200);
  }, 60_000);

  it("A9: SP approves P's request_board_approval as SP for P; K's, its own, a record review and a budget override are refused", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    await ctx.db.update(companies).set({ defaultDecisionOwnerUserId: w.P }).where(eq(companies.id, w.companyId));
    const approval = async (values: Partial<typeof approvals.$inferInsert>) => (await ctx.db.insert(approvals).values({
      companyId: w.companyId, type: "request_board_approval", requestedByAgentId: w.X,
      payload: { title: "Approve the launch plan" }, ...values } as typeof approvals.$inferInsert).returning())[0]!;
    const forP = await approval({});
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    const approved = await request(sp.http).post(`/api/approvals/${forP.id}/approve`).send({ decisionNote: "As Pat said." });
    expect(approved.status, approved.text).toBe(200);
    expect(approved.body).toMatchObject({ status: "approved", decidedByUserId: null, decidedByAgentId: w.SP,
      decidedByRunId: sp.runId, decidedForUserId: w.P });
    const [decided] = await activityFor(w, "approval.approved");
    expect(decided).toMatchObject({ actorType: "agent", actorId: w.SP, agentId: w.SP, runId: sp.runId });
    expect(decided!.details).toMatchObject({ answeredForUserId: w.P, originCommentId: sp.commentId,
      handledForUserId: w.P, receipt: { outcome: "approved", actorAgentId: w.SP } });
    // The requester X is woken, named as woken by SP.
    await expect.poll(async () => (await ctx.db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.agentId, w.X), eq(agentWakeupRequests.reason, "approval_approved")))).map(row =>
      [row.requestedByActorType, row.requestedByActorId]), { timeout: 10_000 }).toEqual([["agent", w.SP]]);
    const [woke] = await activityFor(w, "approval.requester_wakeup_queued");
    expect(woke).toMatchObject({ actorType: "agent", actorId: w.SP });

    // K is the person of K's approval: the linked task is assigned to K.
    const kTask = (await ctx.db.insert(issues).values({ companyId: w.companyId, title: "K's task", status: "todo",
      assigneeUserId: w.K }).returning())[0]!.id;
    const forK = await approval({});
    await ctx.db.execute(sql`insert into issue_approvals (company_id, issue_id, approval_id) values (${w.companyId}, ${kTask}, ${forK.id})`);
    const ownApproval = await approval({ requestedByAgentId: w.SP });
    const review = await approval({ payload: { title: "Review", kind: "record_requirement_review" } });
    const budget = await approval({ type: "budget_override_required", payload: { title: "Budget" } });
    const decide = async (id: string) => request((await runFrom(w, w.SP, w.P, w.pChat)).http).post(`/api/approvals/${id}/approve`).send({});
    const toK = await decide(forK.id);
    expect([toK.status, codeOf(toK)]).toEqual([403, "board_access_required"]);
    const own = await decide(ownApproval.id);
    expect([own.status, own.body.code]).toEqual([403, "approval_requester_excluded"]);
    expect((await decide(review.id)).status).toBe(403);
    expect((await decide(budget.id)).status).toBe(403);
    // Reject and request-revision admit SP the same way and write the same record.
    const toReject = await approval({});
    const rejected = await request((await runFrom(w, w.SP, w.P, w.pChat)).http).post(`/api/approvals/${toReject.id}/reject`).send({});
    expect(rejected.status, rejected.text).toBe(200);
    expect(rejected.body).toMatchObject({ status: "rejected", decidedByAgentId: w.SP, decidedForUserId: w.P, decidedByUserId: null });
    const toRevise = await approval({});
    const revised = await request((await runFrom(w, w.SP, w.P, w.pChat)).http).post(`/api/approvals/${toRevise.id}/request-revision`).send({ decisionNote: "Shorter." });
    expect(revised.status, revised.text).toBe(200);
    expect(revised.body).toMatchObject({ status: "revision_requested", decidedByAgentId: w.SP, decidedForUserId: w.P });
  }, 90_000);

  it("A10: a hire through its approval row stays a person's in this row (row 25c), so SP is refused", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    await ctx.db.update(companies).set({ defaultDecisionOwnerUserId: w.P }).where(eq(companies.id, w.companyId));
    const [hire] = await ctx.db.insert(approvals).values({ companyId: w.companyId, type: "hire_agent",
      requestedByAgentId: w.X, payload: { name: "New helper" } }).returning();
    const res = await request((await runFrom(w, w.SP, w.P, w.pChat)).http).post(`/api/approvals/${hire!.id}/approve`).send({});
    expect([res.status, codeOf(res)]).toEqual([403, "board_access_required"]);
  }, 60_000);

  it("A11: a tool-action card for P is refused to SP as a governed action", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const tool = await card(w, { kind: "request_confirmation", effectiveResolverPolicySource: "governed_action",
      payload: { ...CONFIRMATION, toolAction: { version: 1, actionRequestId: randomUUID(), invocationId: randomUUID(),
        toolName: "send_email", toolDisplayName: "Send email", connectionId: null, applicationId: null, appDisplayName: null,
        risk: "write", previewMarkdown: "Send the launch note to the list.", argumentsSummaryJson: "{}",
        argumentsHash: "sha256:fixture", expiresAt: null } } });
    const res = await accept((await runFrom(w, w.SP, w.P, w.pChat)).http, w.work, tool.id);
    expect([res.status, res.body.code]).toEqual([403, "interaction_governed_action_denied"]);
  }, 60_000);

  it("A12: a card that reached P only by the 30-day escalation is not P's: refused to SP; P himself answers the unaddressed one", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    await ctx.db.update(companies).set({ defaultDecisionOwnerUserId: w.P }).where(eq(companies.id, w.companyId));
    const kTask = (await ctx.db.insert(issues).values({ companyId: w.companyId, title: "K's task", status: "in_progress",
      assigneeUserId: w.K, createdByAgentId: w.X, assigneeAgentId: null }).returning())[0]!.id;
    const aged = new Date(Date.now() - 31 * 86_400_000);
    // A card the Inbox treats as required (not deferrable), so that the 30-day escalation applies to it.
    const required = { createdAt: aged, updatedAt: aged, effectiveResolverPolicySource: "company_cap" };
    const firstK = await card(w, { issueId: kTask, addresseeUserId: null, ...required });
    const toK = await card(w, { issueId: kTask, addresseeUserId: w.K, ...required });
    // The Inbox shows both to P now (the stale escalation), but neither is P's by the fresh audience.
    const inbox = await request(app(w.asP)).get(`/api/companies/${w.companyId}/attention`).query({ view: "mine" });
    expect(inbox.status, inbox.text).toBe(200);
    const shown = (inbox.body.items as Array<{ subject: { id: string } }>).map(item => item.subject.id);
    expect(shown).toEqual(expect.arrayContaining([firstK.id, toK.id]));
    const refusedFirst = await answer((await runFrom(w, w.SP, w.P, w.pChat)).http, w, firstK.id, kTask);
    expect([refusedFirst.status, refusedFirst.body.code]).toEqual([403, "interaction_human_only"]);
    const refusedSecond = await answer((await runFrom(w, w.SP, w.P, w.pChat)).http, w, toK.id, kTask);
    expect([refusedSecond.status, refusedSecond.body.code]).toEqual([403, "interaction_human_only"]);
    const pHimself = await answer(app(w.asP), w, firstK.id, kTask);
    expect(pHimself.status, pHimself.text).toBe(200);
    const pOnK = await answer(app(w.asP), w, toK.id, kTask);
    expect([pOnK.status, pOnK.body.code]).toEqual([403, "interaction_addressee_mismatch"]);
  }, 60_000);

  it("A13: SP paused, SP's run low trust, and SP replaced as P's primary agent are each refused", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const question = await card(w);
    await ctx.db.update(agents).set({ status: "paused" }).where(eq(agents.id, w.SP));
    const paused = await answer((await runFrom(w, w.SP, w.P, w.pChat)).http, w, question.id);
    expect(paused.status).toBe(403);
    await ctx.db.update(agents).set({ status: "idle", permissions: { trustPreset: "low_trust_review" } }).where(eq(agents.id, w.SP));
    const lowTrust = await answer((await runFrom(w, w.SP, w.P, w.pChat)).http, w, question.id);
    expect(lowTrust.status).toBe(403);
    await ctx.db.update(agents).set({ permissions: {} }).where(eq(agents.id, w.SP));
    const other = await agent(w.companyId, "Pat's new agent");
    await ctx.db.update(userCompanyPreferences).set({ primaryAgentId: other }).where(and(
      eq(userCompanyPreferences.companyId, w.companyId), eq(userCompanyPreferences.userId, w.P)));
    const replaced = await answer((await runFrom(w, w.SP, w.P, w.pChat)).http, w, question.id);
    expect([replaced.status, replaced.body.code]).toEqual([403, "interaction_human_only"]);
    expect(await status(question.id)).toBe("pending");
  }, 60_000);

  it("A14, A17: P's Inbox keeps the card until SP answers; then P's For you and decision history name SP, for P", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const question = await card(w);
    const before = await request(app(w.asP)).get(`/api/companies/${w.companyId}/attention`).query({ view: "mine" });
    expect(before.status, before.text).toBe(200);
    expect((before.body.items as Array<{ subject: { id: string } }>).map(item => item.subject.id)).toContain(question.id);
    const res = await answer((await runFrom(w, w.SP, w.P, w.pChat)).http, w, question.id);
    expect(res.status, res.text).toBe(200);
    const after = await request(app(w.asP)).get(`/api/companies/${w.companyId}/attention`).query({ view: "mine" });
    expect((after.body.items as Array<{ subject: { id: string } }>).map(item => item.subject.id)).not.toContain(question.id);
    expect(after.body.receipts).toEqual([expect.objectContaining({ sourceId: question.id, outcome: "answered",
      actorUserId: null, actorAgentId: w.SP, actorAgentName: "Pat's agent" })]);
    const history = await request(app(w.asP)).get(`/api/companies/${w.companyId}/attention/history`);
    expect(history.status, history.text).toBe(200);
    const item = (history.body.items as Array<Record<string, unknown>>).find(row => row.sourceId === question.id);
    expect(item).toMatchObject({ resolvedByAgentId: w.SP, resolvedByUserId: null, handledForUserId: w.P,
      resolvedForUserId: w.P, resolvedByAgentName: "Pat's agent", action: { outcome: "answered" } });
    const thread = await request(app(w.asP)).get(`/api/issues/${w.work}/interactions`);
    expect(thread.body.find((row: { id: string }) => row.id === question.id))
      .toMatchObject({ resolvedByAgentId: w.SP, resolvedForUserId: w.P, resolvedByUserId: null });
  }, 60_000);

  it("A15: the consent gate counts only a person's own acceptance or the verified relay, once, and the action's own check still runs", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    // SP may only suggest changes to X's profile: a change needs an accepted card that shows it (the consent gate).
    const suggest = async () => ctx.db.insert(principalPermissionGrants).values({ companyId: w.companyId,
      principalType: "agent", principalId: w.SP, permissionKey: "agents:suggest-changes", scope: null }).returning();
    const [grant] = await suggest();
    const change = { ...CONFIRMATION, target: { type: "custom", key: `agent:${w.X}:profile`, label: "Asker's title" },
      detailsMarkdown: "```diff\n-title: Asker\n+title: Launch asker\n```" };
    const earlier = await runFrom(w, w.SP, w.P, w.pChat);
    const shown = (values: Record<string, unknown>) => card(w, { issueId: w.pChat, kind: "request_confirmation",
      createdByAgentId: w.SP, sourceRunId: earlier.runId, addresseeUserId: w.P, payload: change, title: "Retitle the asker?", ...values });
    const retitle = async () => request((await runFrom(w, w.SP, w.P, w.pChat)).http).patch(`/api/agents/${w.X}`)
      .send({ title: "Launch asker" });
    // An agent accepted SP's card (where its policy let it): not consent.
    await shown({ status: "accepted", resolvedByAgentId: w.W, resolvedAt: new Date(), result: { version: 1, outcome: "accepted" } });
    const byAgentAcceptance = await retitle();
    expect(byAgentAcceptance.status, byAgentAcceptance.text).toBe(403);
    // A fresh card that P accepts himself, signed in: the change is made once, and refused the second time.
    const fresh = await shown({});
    const byP = await accept(app(w.asP), w.pChat, fresh.id);
    expect(byP.status, byP.text).toBe(200);
    const once = await retitle();
    expect(once.status, once.text).toBe(200);
    expect(once.body.title).toBe("Launch asker");
    const again = await retitle();
    expect(again.status).toBe(403);
    // The action's own check still runs: without SP's suggest grant, P's fresh acceptance does not make the change.
    await ctx.db.delete(principalPermissionGrants).where(eq(principalPermissionGrants.id, grant!.id));
    const third = await shown({});
    expect((await accept(app(w.asP), w.pChat, third.id)).status).toBe(200);
    expect((await retitle()).status).toBe(403);
  }, 60_000);

  it("A16: a card the asker marked own_click_required is refused to SP, and P answers it himself", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    // X marks the card when it makes it, through the route.
    const x = { type: "agent", source: "agent_jwt", companyId: w.companyId, agentId: w.X, runId: w.xRun };
    const made = await request(app(x)).post(`/api/issues/${w.work}/interactions`).send({ kind: "request_confirmation",
      resolverPolicy: "human_only", addresseeUserId: w.P, ownClickRequired: true, sourceRunId: w.xRun,
      title: "Buy the domain?", payload: CONFIRMATION });
    expect(made.status, made.text).toBe(201);
    expect(made.body.ownClickRequired).toBe(true);
    const refused = await accept((await runFrom(w, w.SP, w.P, w.pChat)).http, w.work, made.body.id);
    expect([refused.status, refused.body.code]).toEqual([403, "own_click_required"]);
    const byP = await accept(app(w.asP), w.work, made.body.id);
    expect(byP.status, byP.text).toBe(200);
    expect(byP.body).toMatchObject({ status: "accepted", resolvedByUserId: w.P, resolvedForUserId: null });
  }, 60_000);

  it("the switch: only P signed in sets it; off takes back the grant it gave; agents cannot set it", async () => {
    const w = await world();
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    expect((await request(sp.http).put(`/api/companies/${w.companyId}/primary-agent/me/answers`).send({ enabled: true })).status).toBe(403);
    expect((await switchFor(w, w.asP, true)).status).toBe(200);
    const off = await switchFor(w, w.asP, false);
    expect(off.status, off.text).toBe(200);
    expect(off.body.answersEnabled).toBe(false);
    const grants = await ctx.db.execute(sql`select id from principal_permission_grants
      where company_id = ${w.companyId} and permission_key = 'inbox:read'`) as unknown as unknown[];
    expect(grants).toEqual([]);
    const [updated] = await activityFor(w, "primary_agent.answers_updated").then(rows => rows.filter(row =>
      (row.details as { enabled?: boolean }).enabled === false));
    expect(updated).toMatchObject({ actorType: "user", actorId: w.P, details: { enabled: false, inboxReadGrant: "removed" } });
  }, 60_000);
});
