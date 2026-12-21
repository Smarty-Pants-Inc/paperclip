// Fork suite: a person's own primary agent answers that person's cards and approvals, on its own server, when the person
// has turned on their own switch for the company. Black box through the real routes (issues, approvals, attention,
// agents, the switch) on a real database, with made-up people: P (an owner) and K (a member), SP and SK their primary
// agents, W a worker that runs for P, X an agent that raises cards. Each step's pass line is the route's answer and what
// it wrote. Every card is set up in a state a real path reaches: X's plain confirmations each on their own task (one agent's
// confirmations on one task replace each other), and the human-only question as the runner's question bridge writes it.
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
  runIdentityContexts,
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
    // X's own work task, made by X: a card there names no person but its addressee.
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

  /**
   * A run of `agentId` started by `who`'s own Agent Chat message in their chat `chatId`, with the records the chat outbox
   * and run preparation write (the message with its client request id, the `conversation-comment:` wake with its wake
   * context, the run, and the run's accepted identity naming that message), unless `start` says otherwise.
   */
  async function runFrom(w: World, agentId: string, who: string, chatId: string, start: {
    initiating?: Partial<typeof agentWakeupRequests.$inferInsert> | null;
    joined?: Array<Partial<typeof agentWakeupRequests.$inferInsert>>;
    context?: Record<string, unknown>;
  } = {}) {
    const runId = randomUUID();
    const [comment] = await ctx.db.insert(issueComments).values({ companyId: w.companyId, issueId: chatId,
      authorUserId: who, authorType: "user", clientRequestId: `chat-${randomUUID()}`,
      body: "Please answer my card as we said." }).returning();
    const wakeContext = { source: "issue.comment", issueId: chatId, wakeCommentId: comment!.id, wakeCommentIds: [comment!.id] };
    let wakeupRequestId: string | null = null;
    if (start.initiating !== null) {
      const [wake] = await ctx.db.insert(agentWakeupRequests).values({ companyId: w.companyId, agentId,
        source: "on_demand", triggerDetail: "manual", reason: "issue_commented", status: "claimed",
        requestedByActorType: "user", requestedByActorId: who, idempotencyKey: `conversation-comment:${comment!.id}`,
        payload: { issueId: chatId, commentId: comment!.id, _paperclipWakeContext: wakeContext }, runId,
        ...(start.initiating ?? {}) }).returning();
      wakeupRequestId = wake!.id;
    }
    await ctx.db.insert(heartbeatRuns).values({ id: runId, companyId: w.companyId, agentId, status: "running",
      invocationSource: "on_demand", issueId: chatId, startedAt: new Date(), responsibleUserId: who, wakeupRequestId,
      contextSnapshot: { issueId: chatId, taskId: chatId, wakeCommentId: comment!.id, wakeCommentIds: [comment!.id],
        conversationSessionGeneration: 0, ...(start.context ?? {}) } });
    const [identity] = await ctx.db.insert(runIdentityContexts).values({ companyId: w.companyId, runId, revision: 1,
      responsibleUserId: who, messageId: comment!.id, cause: "conversation_message", correlationId: `chat-${runId}`,
      status: "accepted", acceptedAt: new Date() }).returning();
    await ctx.db.update(heartbeatRuns).set({ activeIdentityContextId: identity!.id }).where(eq(heartbeatRuns.id, runId));
    for (const joined of start.joined ?? []) {
      await ctx.db.insert(agentWakeupRequests).values({ companyId: w.companyId, agentId, source: "on_demand",
        reason: "issue_commented", status: "coalesced", runId, ...joined });
    }
    const actor = { type: "agent", source: "agent_jwt", companyId: w.companyId, agentId, runId, onBehalfOfUserId: who,
      onBehalfOfMemberships: [{ companyId: w.companyId, membershipRole: who === w.P ? "owner" : "member", status: "active" }] };
    return { runId, commentId: comment!.id, actor, http: app(actor) };
  }

  /** A task of X's own, made by X unless `values` says otherwise. */
  async function task(w: World, values: Record<string, unknown> = {}) {
    return (await ctx.db.insert(issues).values({ companyId: w.companyId, title: "Launch step", status: "in_progress",
      assigneeAgentId: w.X, createdByAgentId: w.X, ...values } as never).returning())[0]!.id as string;
  }

  /**
   * X's plain human-only confirmation for P, made on its own new task (unless `values.issueId` names one), as X's own
   * call to the interaction route makes it: requested human_only, explicit, addressed to P, continuation wake_assignee.
   */
  async function card(w: World, values: Record<string, unknown> = {}) {
    const issueId = (values.issueId as string | undefined) ?? await task(w);
    const [row] = await ctx.db.insert(issueThreadInteractions).values({ companyId: w.companyId,
      kind: "request_confirmation", status: "pending", continuationPolicy: "wake_assignee", createdByAgentId: w.X,
      sourceRunId: w.xRun, requestedResolverPolicy: "human_only", effectiveResolverPolicy: "human_only",
      resolverPolicyProvenance: "explicit", effectiveResolverPolicySource: "requested", addresseeUserId: w.P,
      title: "Ship the draft?", payload: CONFIRMATION, ...values, issueId } as never).returning();
    return row!;
  }

  const accept = (http: ReturnType<typeof app>, issueId: string, cardId: string) =>
    request(http).post(`/api/issues/${issueId}/interactions/${cardId}/accept`).send({});
  const acceptCard = (http: ReturnType<typeof app>, row: { issueId: string; id: string }) => accept(http, row.issueId, row.id);
  const switchFor = (w: World, actor: unknown, enabled: boolean) =>
    request(app(actor)).put(`/api/companies/${w.companyId}/primary-agent/me/answers`).send({ enabled });
  const codeOf = (res: { body: { code?: string; details?: { code?: string } } }) => res.body.code ?? res.body.details?.code;
  const status = async (cardId: string) => (await ctx.db.select({ status: issueThreadInteractions.status })
    .from(issueThreadInteractions).where(eq(issueThreadInteractions.id, cardId)))[0]!.status;
  const resolvedFor = async (cardId: string) => (await ctx.db.execute(sql`select resolved_by_agent_id, resolved_by_run_id,
    resolved_by_user_id, resolved_for_user_id from issue_thread_interactions where id = ${cardId}`) as unknown as Array<Record<string, string | null>>)[0];
  const activityFor = (w: World, action: string) => ctx.db.select().from(activityLog)
    .where(and(eq(activityLog.companyId, w.companyId), eq(activityLog.action, action)));
  const wakesOf = (agentId: string) => ctx.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, agentId));
  const inboxGrants = async (w: World) => ctx.db.execute(sql`select principal_id, scope from principal_permission_grants
    where company_id = ${w.companyId} and permission_key = 'inbox:read' order by principal_id`) as unknown as Promise<Array<Record<string, unknown>>>;

  it("A0, A1: with P's switch on, SP answers P's human-only bridge question from P's own message, recorded as SP for P", async () => {
    const w = await world();
    // A0: the binding, the switch and the inbox policy as the routes read them. The switch writes no grant.
    const turnedOn = await switchFor(w, w.asP, true);
    expect(turnedOn.status, turnedOn.text).toBe(200);
    expect(turnedOn.body).toMatchObject({ primaryAgentId: w.SP, answersEnabled: true });
    expect(await inboxGrants(w)).toEqual([]);
    expect(await ctx.db.select().from(userInboxAgentPolicies).where(eq(userInboxAgentPolicies.userId, w.P))).toEqual([]);

    // The question as the runner's question bridge makes it on X's task, which P made: human_only, no addressee,
    // continuation none; its fresh audience is P by `instigator`.
    const pTask = await task(w, { createdByAgentId: null, createdByUserId: w.P });
    const [question] = await ctx.db.insert(issueThreadInteractions).values({ companyId: w.companyId, issueId: pTask,
      kind: "ask_user_questions", status: "pending", continuationPolicy: "none", createdByAgentId: w.X,
      sourceRunId: w.xRun, requestedResolverPolicy: "human_only", effectiveResolverPolicy: "human_only",
      resolverPolicyProvenance: "explicit", effectiveResolverPolicySource: "requested",
      idempotencyKey: `native-question:${w.xRun}:request-1`, title: "Pick a color", payload: QUESTION } as never).returning();
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    const res = await request(sp.http).post(`/api/issues/${pTask}/interactions/${question!.id}/respond`)
      .send({ answers: [{ questionId: "color", optionIds: ["green"] }] });
    expect(res.status, res.text).toBe(200);
    expect(res.body).toMatchObject({ status: "answered", resolvedByAgentId: w.SP, resolvedForUserId: w.P });
    expect(await resolvedFor(question!.id)).toEqual({ resolved_by_agent_id: w.SP, resolved_by_run_id: sp.runId,
      resolved_by_user_id: null, resolved_for_user_id: w.P });
    const rows = await activityFor(w, "issue.thread_interaction_answered");
    expect(rows).toHaveLength(1);
    expect(rows[0]).toMatchObject({ actorType: "agent", actorId: w.SP, agentId: w.SP, runId: sp.runId });
    expect(rows[0]!.details).toMatchObject({ interactionId: question!.id, answeredForUserId: w.P,
      originCommentId: sp.commentId, resolverAuthorizationReason: "allow_owner_primary_agent", ownerAudienceReason: "instigator",
      handledForUserId: w.P, receipt: { outcome: "answered", actorUserId: null, actorAgentId: w.SP, sourceId: question!.id } });
    // Continuation none: no continuation wake. The answer wakes the task's assignee X once, as any agent's answer on
    // a task does (issues route: source automation, reason issue_commented, mutation interaction), requested by SP.
    expect((await wakesOf(w.X)).map(row => ({ source: row.source, reason: row.reason, actorType: row.requestedByActorType,
      actorId: row.requestedByActorId, interactionId: (row.payload as Record<string, unknown>).interactionId }))).toEqual([
      { source: "automation", reason: "issue_commented", actorType: "agent", actorId: w.SP, interactionId: question!.id }]);
  }, 60_000);

  it("A1v: item verdicts record each item's author: P's item as P, SP's item as SP for P; a quality-review item stays", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const items = [{ id: "intro", label: "Intro" }, { id: "pricing", label: "Pricing" },
      { id: "claims", label: "Claims", qualityReview: { key: "claims-check" } }];
    const verdicts = await card(w, { kind: "request_item_verdicts", title: "Review the sections",
      payload: { version: 1, prompt: "Review each section", items, verdicts: ["approve", "reject"], requireReasonOn: ["reject"] } });
    const byP = await request(app(w.asP)).post(`/api/issues/${verdicts.issueId}/interactions/${verdicts.id}/verdicts`)
      .send({ verdicts: [{ id: "intro", verdict: "approve" }] });
    expect(byP.status, byP.text).toBe(200);
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    const quality = await request(sp.http).post(`/api/issues/${verdicts.issueId}/interactions/${verdicts.id}/verdicts`)
      .send({ verdicts: [{ id: "claims", verdict: "approve" }] });
    expect([quality.status, codeOf(quality)]).toEqual([403, "interaction_human_only"]);
    const bySP = await request(sp.http).post(`/api/issues/${verdicts.issueId}/interactions/${verdicts.id}/verdicts`)
      .send({ verdicts: [{ id: "pricing", verdict: "approve" }] });
    expect(bySP.status, bySP.text).toBe(200);
    const resultItems = (bySP.body.result.items as Array<Record<string, unknown>>);
    expect(resultItems.find(item => item.id === "intro")).toMatchObject({ resolvedByUserId: w.P });
    expect(resultItems.find(item => item.id === "intro")!.resolvedForUserId).toBeUndefined();
    expect(resultItems.find(item => item.id === "pricing")).toMatchObject({ resolvedByAgentId: w.SP, resolvedByRunId: sp.runId,
      resolvedForUserId: w.P });
    expect(resultItems.find(item => item.id === "pricing")!.resolvedByUserId).toBeUndefined();
  }, 60_000);

  it("A2: with P's switch never turned on, SP is refused with delegation_not_enabled and the card stays pending", async () => {
    const w = await world();
    const confirmation = await card(w);
    const res = await acceptCard((await runFrom(w, w.SP, w.P, w.pChat)).http, confirmation);
    expect([res.status, codeOf(res)]).toEqual([403, "delegation_not_enabled"]);
    expect(await status(confirmation.id)).toBe("pending");
  }, 60_000);

  it("A3: a card addressed to K is refused to SP as today, and stays pending", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const forK = await card(w, { addresseeUserId: w.K });
    const res = await acceptCard((await runFrom(w, w.SP, w.P, w.pChat)).http, forK);
    expect([res.status, codeOf(res)]).toEqual([403, "interaction_human_only"]);
    expect(await status(forK.id)).toBe("pending");
  }, 60_000);

  it("A4: unaddressed cards are P's only by the fresh audience: assignee K no; instigator P yes; decision owner P yes; requester P (an approval) no; P's chat with X yes", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    await ctx.db.update(companies).set({ defaultDecisionOwnerUserId: w.P }).where(eq(companies.id, w.companyId));
    const forKTask = await task(w, { assigneeUserId: w.K, assigneeAgentId: null });
    const byPTask = await task(w, { createdByAgentId: null, createdByUserId: w.P });
    const ownerTask = await task(w);
    const xChat = await task(w, { conversationAgentId: w.X, conversationUserId: w.P, conversationState: "active",
      createdByAgentId: null, createdByUserId: w.P });
    const unaddressed = (issueId: string) => card(w, { issueId, addresseeUserId: null });
    const run = async () => (await runFrom(w, w.SP, w.P, w.pChat)).http;

    const toK = await acceptCard(await run(), await unaddressed(forKTask));
    expect([toK.status, codeOf(toK)]).toEqual([403, "interaction_human_only"]);
    const byInstigator = await acceptCard(await run(), await unaddressed(byPTask));
    expect(byInstigator.status, byInstigator.text).toBe(200);
    expect(byInstigator.body.resolvedForUserId).toBe(w.P);
    const byOwner = await acceptCard(await run(), await unaddressed(ownerTask));
    expect(byOwner.status, byOwner.text).toBe(200);
    // The chat gate (primary-agent-gates.ts primaryConversationWriteGate -> authorization decidePrimaryConversationWrite)
    // passes an agent acting for P in P's own conversation; the card's fresh audience is P by `conversation`.
    const inChat = await acceptCard(await run(), await unaddressed(xChat));
    expect(inChat.status, inChat.text).toBe(200);
    const [requested] = await ctx.db.insert(approvals).values({ companyId: w.companyId, type: "request_board_approval",
      requestedByUserId: w.P, payload: { title: "Approve the plan" } }).returning();
    const byRequester = await request(await run()).post(`/api/approvals/${requested!.id}/approve`).send({});
    expect([byRequester.status, codeOf(byRequester)]).toEqual([403, "board_access_required"]);
  }, 90_000);

  it("A5: SP may not accept the confirmation it raised for P in their chat; P's reply there, recorded by the relay, is the answer", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const earlier = await runFrom(w, w.SP, w.P, w.pChat);
    const own = await card(w, { issueId: w.pChat, createdByAgentId: w.SP, sourceRunId: earlier.runId, title: "Ship the draft?" });
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    const refused = await acceptCard(sp.http, own);
    expect([refused.status, codeOf(refused)]).toEqual([403, "card_raised_by_owner_agent"]);
    // P says yes in the chat, after the card; SP, the chat's running responder, records the reply through the relay.
    await ctx.db.update(issues).set({ executionRunId: sp.runId }).where(eq(issues.id, w.pChat));
    const [reply] = await ctx.db.insert(issueComments).values({ companyId: w.companyId, issueId: w.pChat,
      authorUserId: w.P, authorType: "user", body: "Yes, ship it." }).returning();
    const relayed = await request(sp.http).post(`/api/issues/${w.pChat}/interactions/${own.id}/resolve-from-comment`)
      .send({ commentId: reply!.id, decision: "accept" });
    expect(relayed.status, relayed.text).toBe(200);
    expect(relayed.body.interaction).toMatchObject({ status: "accepted", result: { commentId: reply!.id },
      resolutionSource: "relayed_human_decision" });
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
      const confirmation = await card(w);
      const res = await acceptCard((await runFrom(w, w.SP, w.P, w.pChat, start)).http, confirmation);
      expect([label, res.status, codeOf(res)]).toEqual([label, 403, code]);
      expect(await status(confirmation.id)).toBe("pending");
    }
  }, 120_000);

  it("A7: W on P's card, SK on P's card, SK on K's own card with K's switch off, and the set-up login are refused as today", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const pCard = await card(w);
    const byWorker = await acceptCard((await runFrom(w, w.W, w.P, w.pChat)).http, pCard);
    expect([byWorker.status, codeOf(byWorker)]).toEqual([403, "interaction_human_only"]);
    const sk = await runFrom(w, w.SK, w.K, w.kChat);
    const byOther = await acceptCard(sk.http, pCard);
    expect([byOther.status, codeOf(byOther)]).toEqual([403, "interaction_human_only"]);
    const kCard = await card(w, { addresseeUserId: w.K });
    const onOwn = await acceptCard(sk.http, kCard);
    expect([onOwn.status, codeOf(onOwn)]).toEqual([403, "delegation_not_enabled"]);
    // The set-up login (a board key, not the person signed in) cannot turn the switch on for P.
    expect((await switchFor(w, { ...w.asP, source: "board_key" }, true)).status).toBe(403);
    expect(await status(pCard.id)).toBe("pending");
    expect(await status(kCard.id)).toBe("pending");
  }, 60_000);

  it("A8: P's inbox policy disabled refuses SP with inbox_management_disabled; back to open, SP answers", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    await ctx.db.insert(userInboxAgentPolicies).values({ companyId: w.companyId, userId: w.P, mode: "disabled" });
    const confirmation = await card(w);
    const disabled = await acceptCard((await runFrom(w, w.SP, w.P, w.pChat)).http, confirmation);
    expect([disabled.status, codeOf(disabled)]).toEqual([403, "inbox_management_disabled"]);
    await ctx.db.update(userInboxAgentPolicies).set({ mode: "open" }).where(eq(userInboxAgentPolicies.userId, w.P));
    const open = await acceptCard((await runFrom(w, w.SP, w.P, w.pChat)).http, confirmation);
    expect(open.status, open.text).toBe(200);
  }, 60_000);

  it("A9: SP approves, rejects and sends back P's plain approvals as SP for P, each with its own wake; the others are refused", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    await ctx.db.update(companies).set({ defaultDecisionOwnerUserId: w.P }).where(eq(companies.id, w.companyId));
    // Plain: made through the approvals route (its whole effect is the row and the requester's wake), by X.
    const x = { type: "agent", source: "agent_jwt", companyId: w.companyId, agentId: w.X, runId: w.xRun };
    const plain = async (title: string) => {
      const made = await request(app(x)).post(`/api/companies/${w.companyId}/approvals`)
        .send({ type: "request_board_approval", payload: { title } });
      expect(made.status, made.text).toBe(201);
      return made.body as { id: string };
    };
    const decide = async (id: string, verb: string, body: Record<string, unknown> = {}) => {
      const sp = await runFrom(w, w.SP, w.P, w.pChat);
      return { sp, res: await request(sp.http).post(`/api/approvals/${id}/${verb}`).send(body) };
    };
    const requesterWakes = async (reason: string) => (await wakesOf(w.X)).filter(row => row.reason === reason);

    const toApprove = await plain("Approve the launch plan");
    const approved = await decide(toApprove.id, "approve", { decisionNote: "As Pat said." });
    expect(approved.res.status, approved.res.text).toBe(200);
    expect(approved.res.body).toMatchObject({ status: "approved", decidedByUserId: null, decidedByAgentId: w.SP,
      decidedByRunId: approved.sp.runId, decidedForUserId: w.P });
    const [decidedRow] = await activityFor(w, "approval.approved");
    expect(decidedRow).toMatchObject({ actorType: "agent", actorId: w.SP, agentId: w.SP, runId: approved.sp.runId });
    expect(decidedRow!.details).toMatchObject({ answeredForUserId: w.P, originCommentId: approved.sp.commentId,
      handledForUserId: w.P, receipt: { outcome: "approved", actorAgentId: w.SP } });
    // Approve: the requester is woken, by the agent, for P.
    await expect.poll(async () => (await requesterWakes("approval_approved")).map(row =>
      [row.requestedByActorType, row.requestedByActorId, (row.payload as Record<string, unknown>).answeredForUserId]),
    { timeout: 10_000 }).toEqual([["agent", w.SP, w.P]]);
    const [woke] = await activityFor(w, "approval.requester_wakeup_queued");
    expect(woke).toMatchObject({ actorType: "agent", actorId: w.SP, details: { answeredForUserId: w.P } });

    // Reject: the review-path processing only (no linked task has lost its review path here), no requester wake.
    const toReject = await plain("Approve the second plan");
    const rejected = await decide(toReject.id, "reject", { decisionNote: "Not this week." });
    expect(rejected.res.status, rejected.res.text).toBe(200);
    expect(rejected.res.body).toMatchObject({ status: "rejected", decidedByAgentId: w.SP, decidedForUserId: w.P, decidedByUserId: null });
    expect(await activityFor(w, "approval.rejected")).toEqual([expect.objectContaining({ actorType: "agent", actorId: w.SP })]);
    // Request-revision: no wake.
    const toRevise = await plain("Approve the third plan");
    const revised = await decide(toRevise.id, "request-revision", { decisionNote: "Shorter." });
    expect(revised.res.status, revised.res.text).toBe(200);
    expect(revised.res.body).toMatchObject({ status: "revision_requested", decidedByAgentId: w.SP, decidedForUserId: w.P,
      decidedByUserId: null });
    expect((await wakesOf(w.X)).map(row => row.reason)).toEqual(["approval_approved"]);

    const approval = async (values: Record<string, unknown>) => (await ctx.db.insert(approvals).values({
      companyId: w.companyId, type: "request_board_approval", requestedByAgentId: w.X,
      payload: { title: "Approve the launch plan" }, ...values } as never).returning())[0]! as { id: string };
    // K is the person of K's approval: its linked task is assigned to K.
    const kTask = await task(w, { assigneeUserId: w.K, assigneeAgentId: null });
    const forK = await approval({});
    await ctx.db.execute(sql`insert into issue_approvals (company_id, issue_id, approval_id) values (${w.companyId}, ${kTask}, ${forK.id})`);
    const toK = (await decide(forK.id, "approve")).res;
    expect([toK.status, codeOf(toK)]).toEqual([403, "board_access_required"]);
    const own = (await decide((await approval({ requestedByAgentId: w.SP })).id, "approve")).res;
    expect([own.status, codeOf(own)]).toEqual([403, "approval_requester_excluded"]);
    const review = (await decide((await approval({ payload: { title: "Review", kind: "record_requirement_review" } })).id, "approve")).res;
    expect([review.status, codeOf(review)]).toEqual([403, "board_access_required"]);
    const budget = (await decide((await approval({ type: "budget_override_required", payload: { title: "Budget" } })).id, "approve")).res;
    expect([budget.status, codeOf(budget)]).toEqual([403, "board_access_required"]);
    const gateway = (await decide((await approval({ payload: { title: "Send email", source: "tool_gateway" } })).id, "approve")).res;
    expect([gateway.status, codeOf(gateway)]).toEqual([403, "board_access_required"]);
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
    const tool = await card(w, { effectiveResolverPolicySource: "governed_action",
      payload: { ...CONFIRMATION, toolAction: { version: 1, actionRequestId: randomUUID(), invocationId: randomUUID(),
        toolName: "send_email", toolDisplayName: "Send email", connectionId: null, applicationId: null, appDisplayName: null,
        risk: "write", previewMarkdown: "Send the launch note to the list.", argumentsSummaryJson: "{}",
        argumentsHash: "sha256:fixture", expiresAt: null } } });
    const res = await acceptCard((await runFrom(w, w.SP, w.P, w.pChat)).http, tool);
    expect([res.status, codeOf(res)]).toEqual([403, "interaction_governed_action_denied"]);
  }, 60_000);

  it("A12: a card that reached P only by the 30-day escalation is not P's: refused to SP; P himself answers the unaddressed one", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    await ctx.db.update(companies).set({ defaultDecisionOwnerUserId: w.P }).where(eq(companies.id, w.companyId));
    const aged = new Date(Date.now() - 31 * 86_400_000);
    // Cards the Inbox treats as required (not deferrable), so that the 30-day escalation applies, each on a task of K's.
    const required = { createdAt: aged, updatedAt: aged, effectiveResolverPolicySource: "company_cap" };
    const kTask = () => task(w, { assigneeUserId: w.K, assigneeAgentId: null });
    const firstK = await card(w, { issueId: await kTask(), addresseeUserId: null, ...required });
    const toK = await card(w, { issueId: await kTask(), addresseeUserId: w.K, ...required });
    const inbox = await request(app(w.asP)).get(`/api/companies/${w.companyId}/attention`).query({ view: "mine" });
    expect(inbox.status, inbox.text).toBe(200);
    const shown = (inbox.body.items as Array<{ subject: { id: string } }>).map(item => item.subject.id);
    expect(shown).toEqual(expect.arrayContaining([firstK.id, toK.id]));
    const refusedFirst = await acceptCard((await runFrom(w, w.SP, w.P, w.pChat)).http, firstK);
    expect([refusedFirst.status, codeOf(refusedFirst)]).toEqual([403, "interaction_human_only"]);
    const refusedSecond = await acceptCard((await runFrom(w, w.SP, w.P, w.pChat)).http, toK);
    expect([refusedSecond.status, codeOf(refusedSecond)]).toEqual([403, "interaction_human_only"]);
    const pHimself = await acceptCard(app(w.asP), firstK);
    expect(pHimself.status, pHimself.text).toBe(200);
    const pOnK = await acceptCard(app(w.asP), toK);
    expect([pOnK.status, codeOf(pOnK)]).toEqual([403, "interaction_addressee_mismatch"]);
  }, 60_000);

  it("A13: SP paused, SP's run low trust, and SP replaced as P's primary agent are each refused", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const confirmation = await card(w);
    await ctx.db.update(agents).set({ status: "paused" }).where(eq(agents.id, w.SP));
    expect((await acceptCard((await runFrom(w, w.SP, w.P, w.pChat)).http, confirmation)).status).toBe(403);
    await ctx.db.update(agents).set({ status: "idle", permissions: { trustPreset: "low_trust_review" } }).where(eq(agents.id, w.SP));
    expect((await acceptCard((await runFrom(w, w.SP, w.P, w.pChat)).http, confirmation)).status).toBe(403);
    await ctx.db.update(agents).set({ permissions: {} }).where(eq(agents.id, w.SP));
    const other = await agent(w.companyId, "Pat's new agent");
    await ctx.db.update(userCompanyPreferences).set({ primaryAgentId: other }).where(and(
      eq(userCompanyPreferences.companyId, w.companyId), eq(userCompanyPreferences.userId, w.P)));
    const replaced = await acceptCard((await runFrom(w, w.SP, w.P, w.pChat)).http, confirmation);
    expect([replaced.status, codeOf(replaced)]).toEqual([403, "interaction_human_only"]);
    expect(await status(confirmation.id)).toBe("pending");
  }, 60_000);

  it("A14, A17: P's Inbox keeps the card until SP answers; then P's For you and decision history name SP, for P", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const confirmation = await card(w);
    const before = await request(app(w.asP)).get(`/api/companies/${w.companyId}/attention`).query({ view: "mine" });
    expect(before.status, before.text).toBe(200);
    expect((before.body.items as Array<{ subject: { id: string } }>).map(item => item.subject.id)).toContain(confirmation.id);
    const res = await acceptCard((await runFrom(w, w.SP, w.P, w.pChat)).http, confirmation);
    expect(res.status, res.text).toBe(200);
    const after = await request(app(w.asP)).get(`/api/companies/${w.companyId}/attention`).query({ view: "mine" });
    expect((after.body.items as Array<{ subject: { id: string } }>).map(item => item.subject.id)).not.toContain(confirmation.id);
    expect(after.body.receipts).toEqual([expect.objectContaining({ sourceId: confirmation.id, outcome: "approved",
      actorUserId: null, actorAgentId: w.SP, actorAgentName: "Pat's agent" })]);
    const history = await request(app(w.asP)).get(`/api/companies/${w.companyId}/attention/history`);
    expect(history.status, history.text).toBe(200);
    const item = (history.body.items as Array<Record<string, unknown>>).find(row => row.sourceId === confirmation.id);
    expect(item).toMatchObject({ resolvedByAgentId: w.SP, resolvedByUserId: null, handledForUserId: w.P,
      resolvedForUserId: w.P, resolvedByAgentName: "Pat's agent", action: { outcome: "approved" } });
    const thread = await request(app(w.asP)).get(`/api/issues/${confirmation.issueId}/interactions`);
    expect(thread.body.find((row: { id: string }) => row.id === confirmation.id))
      .toMatchObject({ resolvedByAgentId: w.SP, resolvedForUserId: w.P, resolvedByUserId: null });
  }, 60_000);

  it("A15: the consent gate counts only a person's own acceptance or the verified relay, once, from a later run, and the action's own check still runs", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    // SP may only suggest changes to X's profile: a change needs an accepted card that shows it (the consent gate).
    const [grant] = await ctx.db.insert(principalPermissionGrants).values({ companyId: w.companyId,
      principalType: "agent", principalId: w.SP, permissionKey: "agents:suggest-changes", scope: null }).returning();
    const change = { ...CONFIRMATION, target: { type: "custom", key: `agent:${w.X}:profile`, label: "Asker's title" },
      detailsMarkdown: "```diff\n-title: Asker\n+title: Launch asker\n```" };
    const earlier = await runFrom(w, w.SP, w.P, w.pChat);
    // Each card SP raises on its own task (plain confirmations on one task replace each other).
    const shown = (values: Record<string, unknown>) => card(w, { createdByAgentId: w.SP, sourceRunId: earlier.runId,
      payload: change, title: "Retitle the asker?", ...values });
    const retitle = async (title = "Launch asker") => request((await runFrom(w, w.SP, w.P, w.pChat)).http)
      .patch(`/api/agents/${w.X}`).send({ title });
    const accepted = { status: "accepted", resolvedAt: new Date() };
    // An agent accepted SP's card (where its policy let it): not consent.
    await shown({ ...accepted, resolvedByAgentId: w.W, result: { version: 1, outcome: "accepted" } });
    const byAgentAcceptance = await retitle();
    expect(byAgentAcceptance.status, byAgentAcceptance.text).toBe(403);
    // A fresh card that P accepts himself, signed in: the change is made once, from a later run, and refused again.
    const fresh = await shown({});
    expect((await acceptCard(app(w.asP), fresh)).status).toBe(200);
    const once = await retitle();
    expect(once.status, once.text).toBe(200);
    expect(once.body.title).toBe("Launch asker");
    expect((await retitle()).status).toBe(403);
    // An old-style relayed card, with no mark on the row but P's qualifying reply in result.commentId: counted.
    const oldRelayTask = await task(w);
    const relayedCard = await shown({ issueId: oldRelayTask, ...accepted, resolvedByAgentId: w.SP,
      resolvedByRunId: earlier.runId });
    const [reply] = await ctx.db.insert(issueComments).values({ companyId: w.companyId, issueId: oldRelayTask,
      authorUserId: w.P, authorType: "user", body: "Yes, retitle it." }).returning();
    await ctx.db.update(issueThreadInteractions).set({ result: { version: 1, outcome: "accepted", commentId: reply!.id } })
      .where(eq(issueThreadInteractions.id, relayedCard.id));
    const relayed = await retitle("Launch asker 2");
    expect(relayed.status, relayed.text).toBe(200);
    // One whose comment fails the relay's test (written by K, not the bound person): refused.
    const failTask = await task(w);
    const failing = await shown({ issueId: failTask, ...accepted, resolvedByAgentId: w.SP, resolvedByRunId: earlier.runId });
    const [kReply] = await ctx.db.insert(issueComments).values({ companyId: w.companyId, issueId: failTask,
      authorUserId: w.K, authorType: "user", body: "Sure." }).returning();
    await ctx.db.update(issueThreadInteractions).set({ result: { version: 1, outcome: "accepted", commentId: kReply!.id } })
      .where(eq(issueThreadInteractions.id, failing.id));
    expect((await retitle("Launch asker 3")).status).toBe(403);
    // The action's own check still runs: without SP's suggest grant, P's fresh acceptance does not make the change.
    await ctx.db.delete(principalPermissionGrants).where(eq(principalPermissionGrants.id, grant!.id));
    const third = await shown({});
    expect((await acceptCard(app(w.asP), third)).status).toBe(200);
    expect((await retitle("Launch asker 4")).status).toBe(403);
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
    expect([refused.status, codeOf(refused)]).toEqual([403, "own_click_required"]);
    const byP = await accept(app(w.asP), w.work, made.body.id);
    expect(byP.status, byP.text).toBe(200);
    expect(byP.body).toMatchObject({ status: "accepted", resolvedByUserId: w.P, resolvedForUserId: null });
  }, 60_000);

  /** SP reads P's Inbox; returns the status and the reason the read row records. */
  async function readInbox(w: World, agentId: string, userId = w.P) {
    const before = new Set((await activityFor(w, "inbox.read_by_agent")).map(row => row.id));
    const actor = { type: "agent", source: "agent_key", companyId: w.companyId, agentId };
    const res = await request(app(actor)).get(`/api/agents/me/inboxes/${userId}`);
    const added = (await activityFor(w, "inbox.read_by_agent")).filter(row => !before.has(row.id));
    expect(added.length).toBeLessThanOrEqual(1);
    return { status: res.status, reason: added[0] ? (added[0].details as { reason?: string }).reason ?? null : null };
  }

  it("A18: an admin's unscoped inbox:read grant is untouched by the switch; on, the read is by the switch; off, by the grant", async () => {
    const w = await world();
    await ctx.db.insert(principalPermissionGrants).values({ companyId: w.companyId, principalType: "agent",
      principalId: w.SP, permissionKey: "inbox:read", scope: null, grantedByUserId: w.K });
    const grantsBefore = await inboxGrants(w);
    expect((await switchFor(w, w.asP, true)).status).toBe(200);
    expect(await inboxGrants(w)).toEqual(grantsBefore);
    expect(await readInbox(w, w.SP)).toEqual({ status: 200, reason: "allow_owner_switch" });
    expect((await switchFor(w, w.asP, false)).status).toBe(200);
    expect(await inboxGrants(w)).toEqual(grantsBefore);
    expect(await readInbox(w, w.SP)).toEqual({ status: 200, reason: "allow_explicit_grant" });
  }, 60_000);

  it("A19: a grant scoped to K is untouched; with P's switch on SP reads P's Inbox by the switch; off, it is refused", async () => {
    const w = await world();
    await ctx.db.insert(principalPermissionGrants).values({ companyId: w.companyId, principalType: "agent",
      principalId: w.SP, permissionKey: "inbox:read", scope: { userId: w.K } });
    expect((await readInbox(w, w.SP)).status).toBe(403);
    expect((await switchFor(w, w.asP, true)).status).toBe(200);
    expect(await inboxGrants(w)).toEqual([{ principal_id: w.SP, scope: { userId: w.K } }]);
    expect(await readInbox(w, w.SP)).toEqual({ status: 200, reason: "allow_owner_switch" });
    expect((await readInbox(w, w.SP, w.K)).status).toBe(200);
    expect((await switchFor(w, w.asP, false)).status).toBe(200);
    expect((await readInbox(w, w.SP)).status).toBe(403);
  }, 60_000);

  it("A20: SP replaced as P's primary agent while the switch is on: the new agent reads P's Inbox, SP does not; a restricted one is refused", async () => {
    const w = await world();
    expect((await switchFor(w, w.asP, true)).status).toBe(200);
    const next = await agent(w.companyId, "Pat's next agent");
    await ctx.db.update(userCompanyPreferences).set({ primaryAgentId: next }).where(and(
      eq(userCompanyPreferences.companyId, w.companyId), eq(userCompanyPreferences.userId, w.P)));
    expect(await readInbox(w, next)).toEqual({ status: 200, reason: "allow_owner_switch" });
    expect((await readInbox(w, w.SP)).status).toBe(403);
    await ctx.db.update(agents).set({ permissions: { trustPreset: "low_trust_review" } }).where(eq(agents.id, next));
    expect((await readInbox(w, next)).status).toBe(403);
  }, 60_000);

  it("A21: in one run SP answers P's cards on 21 other tasks; the answer past the cross-task cap is refused 429", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    const statuses: number[] = [];
    for (let i = 0; i < 21; i += 1) statuses.push((await acceptCard(sp.http, await card(w))).status);
    // The effective cap is the server's default (20; PAPERCLIP_CROSS_ISSUE_INFLUENCE_LIMIT unset in this suite).
    expect(statuses.slice(0, 20)).toEqual(Array(20).fill(200));
    expect(statuses[20]).toBe(429);
  }, 120_000);

  it("A22: one agent that is the primary agent of both P and K is refused K's card in a run for P", async () => {
    const w = await world();
    await ctx.db.update(userCompanyPreferences).set({ primaryAgentId: w.SP }).where(and(
      eq(userCompanyPreferences.companyId, w.companyId), eq(userCompanyPreferences.userId, w.K)));
    await switchFor(w, w.asP, true);
    await switchFor(w, w.asK, true);
    const kCard = await card(w, { addresseeUserId: w.K });
    const res = await acceptCard((await runFrom(w, w.SP, w.P, w.pChat)).http, kCard);
    expect([res.status, codeOf(res)]).toEqual([403, "interaction_human_only"]);
    expect(await status(kCard.id)).toBe("pending");
  }, 60_000);

  it("A23: an admin sets P's inbox policy to open while P's switch is off: the refusal of A2 is unchanged", async () => {
    const w = await world();
    await ctx.db.insert(userInboxAgentPolicies).values({ companyId: w.companyId, userId: w.P, mode: "open" });
    const confirmation = await card(w);
    const res = await acceptCard((await runFrom(w, w.SP, w.P, w.pChat)).http, confirmation);
    expect([res.status, codeOf(res)]).toEqual([403, "delegation_not_enabled"]);
    expect(await status(confirmation.id)).toBe("pending");
  }, 60_000);

  /**
   * A task `agentId` makes through the issues route in a run of its own for `who` (as a run woken by `who`'s work is):
   * the server sets the task's responsible member from the run. The task is the agent's own, with no person assigned
   * (in the backlog, so the route queues no run of its own).
   */
  async function taskFor(w: World, agentId: string, who: string) {
    const runId = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({ id: runId, companyId: w.companyId, agentId, status: "running",
      invocationSource: "assignment", issueId: w.work, startedAt: new Date(), responsibleUserId: who,
      contextSnapshot: { issueId: w.work } });
    const actor = { type: "agent", source: "agent_jwt", companyId: w.companyId, agentId, runId, onBehalfOfUserId: who,
      onBehalfOfMemberships: [{ companyId: w.companyId, membershipRole: who === w.P ? "owner" : "member", status: "active" }] };
    const made = await request(app(actor)).post(`/api/companies/${w.companyId}/issues`)
      .send({ title: "Check the launch note", status: "backlog", assigneeAgentId: agentId });
    expect(made.status, made.text).toBe(201);
    expect(made.body).toMatchObject({ responsibleUserId: who, createdByAgentId: agentId, assigneeUserId: null });
    return { issueId: made.body.id as string, runId, http: app(actor) };
  }

  /** The card's audience in the signed-in person's For you list, as the Inbox computes it. */
  const inboxAudience = async (w: World, actor: unknown, cardId: string) => {
    const feed = await request(app(actor)).get(`/api/companies/${w.companyId}/attention`).query({ view: "mine" });
    expect(feed.status, feed.text).toBe(200);
    return (feed.body.items as Array<{ subject: { id: string }; audience: unknown }>).find(item => item.subject.id === cardId)?.audience;
  };

  it("A24a: an unaddressed card on a task P is responsible for is P's by `responsible`: SP answers it, for P", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const forP = await taskFor(w, w.X, w.P);
    const confirmation = await card(w, { issueId: forP.issueId, addresseeUserId: null, sourceRunId: forP.runId });
    expect(await inboxAudience(w, w.asP, confirmation.id)).toEqual({ kind: "user", userId: w.P, reason: "responsible" });
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    const res = await acceptCard(sp.http, confirmation);
    expect(res.status, res.text).toBe(200);
    expect(res.body).toMatchObject({ status: "accepted", resolvedByAgentId: w.SP, resolvedForUserId: w.P });
    expect(await resolvedFor(confirmation.id)).toEqual({ resolved_by_agent_id: w.SP, resolved_by_run_id: sp.runId,
      resolved_by_user_id: null, resolved_for_user_id: w.P });
    const [logged] = await activityFor(w, "issue.thread_interaction_accepted");
    expect(logged!.details).toMatchObject({ answeredForUserId: w.P, originCommentId: sp.commentId,
      resolverAuthorizationReason: "allow_owner_primary_agent", ownerAudienceReason: "responsible", handledForUserId: w.P });
  }, 60_000);

  it("A24b: the same card with P's switch turned off is refused with delegation_not_enabled and stays pending", async () => {
    const w = await world();
    expect((await switchFor(w, w.asP, true)).status).toBe(200);
    expect((await switchFor(w, w.asP, false)).status).toBe(200);
    const forP = await taskFor(w, w.X, w.P);
    const confirmation = await card(w, { issueId: forP.issueId, addresseeUserId: null, sourceRunId: forP.runId });
    expect(await inboxAudience(w, w.asP, confirmation.id)).toEqual({ kind: "user", userId: w.P, reason: "responsible" });
    const res = await acceptCard((await runFrom(w, w.SP, w.P, w.pChat)).http, confirmation);
    expect([res.status, codeOf(res)]).toEqual([403, "delegation_not_enabled"]);
    expect(await status(confirmation.id)).toBe("pending");
  }, 60_000);

  it("A24c: a card on a task K is responsible for is K's: refused to SP with today's code, and stays pending", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const forK = await taskFor(w, w.X, w.K);
    const confirmation = await card(w, { issueId: forK.issueId, addresseeUserId: null, sourceRunId: forK.runId });
    expect(await inboxAudience(w, w.asK, confirmation.id)).toEqual({ kind: "user", userId: w.K, reason: "responsible" });
    const res = await acceptCard((await runFrom(w, w.SP, w.P, w.pChat)).http, confirmation);
    expect([res.status, codeOf(res)]).toEqual([403, "interaction_human_only"]);
    expect(await status(confirmation.id)).toBe("pending");
  }, 60_000);

  it("A24d: SP raises a card on a task P is responsible for; SP may not answer it (card_raised_by_owner_agent)", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    // SP, in a run for P, makes its own task (responsible P) and raises a plain human-only confirmation there.
    const own = await taskFor(w, w.SP, w.P);
    const made = await request(own.http).post(`/api/issues/${own.issueId}/interactions`).send({ kind: "request_confirmation",
      resolverPolicy: "human_only", sourceRunId: own.runId, title: "Ship the draft?", payload: CONFIRMATION });
    expect(made.status, made.text).toBe(201);
    expect(made.body).toMatchObject({ createdByAgentId: w.SP, addresseeUserId: null });
    expect(await inboxAudience(w, w.asP, made.body.id)).toEqual({ kind: "user", userId: w.P, reason: "responsible" });
    const res = await accept((await runFrom(w, w.SP, w.P, w.pChat)).http, own.issueId, made.body.id);
    expect([res.status, codeOf(res)]).toEqual([403, "card_raised_by_owner_agent"]);
    expect(await status(made.body.id)).toBe("pending");
  }, 60_000);

  it("the switch: only P signed in sets it, it writes and touches no grant, and agents cannot set it", async () => {
    const w = await world();
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    expect((await request(sp.http).put(`/api/companies/${w.companyId}/primary-agent/me/answers`).send({ enabled: true })).status).toBe(403);
    expect((await switchFor(w, w.asP, true)).status).toBe(200);
    const off = await switchFor(w, w.asP, false);
    expect(off.status, off.text).toBe(200);
    expect(off.body.answersEnabled).toBe(false);
    expect(await inboxGrants(w)).toEqual([]);
    const updates = await activityFor(w, "primary_agent.answers_updated");
    expect(updates).toHaveLength(2);
    expect(updates.map(row => [row.actorType, row.actorId, row.details])).toEqual(expect.arrayContaining([
      ["user", w.P, { enabled: true }], ["user", w.P, { enabled: false }]]));
  }, 60_000);
});
