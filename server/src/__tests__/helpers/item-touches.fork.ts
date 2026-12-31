// What the suites on the mark share: an org with made-up people (P, an owner, with the switch on; K, a member), P's primary
// agent SP, an agent X that asks and another agent Y, over the server's real routes on a real database. Every item is asked by
// X's own call, and every turn of SP is started by a message of P's, with the records that the chat's outbox writes.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import request from "supertest";
import { expect } from "vitest";
import { agents, agentWakeupRequests, authUsers, companyMemberships, heartbeatRuns, issueComments, issues, runIdentityContexts,
  userCompanyPreferences } from "@paperclipai/db";
import { activityRoutes } from "../../routes/activity.js";
import { approvalRoutes } from "../../routes/approvals.js";
import { headlessQueuesEventsRoutes } from "../../routes/headless-queues-events.js";
import { instanceSettingsRoutes } from "../../routes/instance-settings.js";
import { issueRoutes } from "../../routes/issues.js";
import { primaryAgentListingRoutes } from "../../routes/primary-agent-listing.js";
import { primaryConversationWriteGate } from "../../routes/primary-agent-gates.js";
import { routeApp, seedCompanyWithBoardAccess, type EmbeddedPostgresContext } from "./route-test-harness.js";

export const VALUES = ["money", "words_leaving_the_org", "access", "deleting"] as const;
export const NONE = ["none_of_these"];
export const WHY = "It only sets a color on our own page.";
export const OPEN = "This card is still open. Please decide on the card itself.";

/** Each kind that an agent may answer for its person: what X asks, and SP's answer to it. */
export const KINDS = {
  ask_user_questions: { payload: { version: 1, questions: [{ id: "color", prompt: "Which color?", selectionMode: "single", required: true,
    options: [{ id: "green", label: "Green" }, { id: "blue", label: "Blue" }] }] },
  verb: "respond", answer: { answers: [{ questionId: "color", optionIds: ["green"] }] } },
  request_confirmation: { payload: { version: 1, prompt: "Ship the draft?", acceptLabel: "Ship", rejectLabel: "Hold" }, verb: "accept", answer: {} },
  request_checkbox_confirmation: { payload: { version: 1, prompt: "Which posts?", options: [{ id: "one", label: "One" }, { id: "two", label: "Two" }] },
    verb: "accept", answer: { selectedOptionIds: ["one"] } },
  request_item_verdicts: { payload: { version: 1, prompt: "Review each section", verdicts: ["approve", "reject"],
    items: [{ id: "intro", label: "Intro" }, { id: "pricing", label: "Pricing" }] },
  verb: "verdicts", answer: { verdicts: [{ id: "intro", verdict: "approve" }, { id: "pricing", verdict: "approve" }] } },
  request_decision_view: { payload: { version: 1, prompt: "Pick the posts", html: "<p>Posts</p>" }, verb: "decision",
    answer: { value: { approved: ["blog"] }, summary: "Approve blog" } },
  request_board_approval: { payload: { title: "Order the banner" }, verb: "approve", answer: {} },
  approve_ceo_strategy: { payload: { title: "Our plan", plan: "Grow slowly." }, verb: "approve", answer: {} },
} as const;
export type Kind = keyof typeof KINDS;
export const KIND_NAMES = Object.keys(KINDS) as Kind[];
export const isApproval = (kind: Kind) => kind === "request_board_approval" || kind === "approve_ceo_strategy";

export type Item = { id: string; kind: Kind; task: string; path: string };

export function touchesFixture(ctx: EmbeddedPostgresContext) {
  const app = (actor: unknown) => routeApp(ctx.db, actor as never, primaryConversationWriteGate as never, issueRoutes as never, approvalRoutes as never,
    activityRoutes as never, primaryAgentListingRoutes as never, ((db: typeof ctx.db) => instanceSettingsRoutes(db)) as never,
    ((db: typeof ctx.db) => headlessQueuesEventsRoutes(db)) as never);

  const person = async (companyId: string, name: string, role: string) => {
    const userId = `user-${randomUUID()}`;
    await ctx.db.insert(authUsers).values({ id: userId, name, email: `${userId}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await ctx.db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: role, updatedAt: new Date() });
    return userId;
  };
  const agent = async (companyId: string, name: string) => {
    // No on-demand wakes: no background process outlives the test database.
    const [row] = await ctx.db.insert(agents).values({ companyId, name, role: "general", status: "idle", adapterType: "process",
      runtimeConfig: { heartbeat: { wakeOnDemand: false } } }).returning();
    await ctx.db.insert(companyMemberships).values({ companyId, principalType: "agent", principalId: row!.id, status: "active", membershipRole: "member", updatedAt: new Date() });
    return row!.id;
  };

  async function world(options: { switchOn?: boolean } = {}) {
    const { companyId, userId: P } = await seedCompanyWithBoardAccess(ctx.db, "Touches");
    await ctx.db.insert(authUsers).values({ id: P, name: "Pat Example", email: `${P}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    const K = await person(companyId, "Kim Example", "member");
    const [SP, SK, X, Y] = [await agent(companyId, "Pat's agent"), await agent(companyId, "Kim's agent"), await agent(companyId, "Asker"), await agent(companyId, "Other")];
    await ctx.db.insert(userCompanyPreferences).values([
      { companyId, userId: P, primaryAgentId: SP, primaryAgentInitialized: true },
      { companyId, userId: K, primaryAgentId: SK, primaryAgentInitialized: true }]);
    const chatWith = async (agentId: string, userId: string) => (await ctx.db.insert(issues).values({ companyId, title: "Chat", status: "in_progress",
      assigneeAgentId: agentId, conversationAgentId: agentId, conversationUserId: userId, conversationState: "active", createdByUserId: userId,
      // A chat that only its two may open. An ordinary one is open to the company.
      visibility: "private" }).returning())[0]!.id;
    const people = { type: "board", source: "session", companyIds: [companyId], isInstanceAdmin: false };
    const asP = { ...people, userId: P, memberships: [{ companyId, membershipRole: "owner", status: "active" }] };
    const asK = { ...people, userId: K, memberships: [{ companyId, membershipRole: "member", status: "active" }] };
    const w = { companyId, P, K, SP, SK, X, Y, chat: await chatWith(SP, P), otherChat: await chatWith(Y, P), kChat: await chatWith(SK, K), asP, asK };
    if (options.switchOn !== false) await turnSwitch(w, true);
    const views = await request(app({ ...asP, isInstanceAdmin: true })).patch("/api/instance/settings/experimental").send({ enableInteractiveDecisionViews: true });
    expect(views.status, views.text).toBe(200);
    return w;
  }
  type World = Awaited<ReturnType<typeof world>>;
  async function turnSwitch(w: { companyId: string; asP: unknown }, enabled: boolean) {
    const res = await request(app(w.asP)).put(`/api/companies/${w.companyId}/primary-agent/me/answers`).send({ enabled });
    expect(res.status, res.text).toBe(200);
  }

  /** A task of X's that P made, so an item on it that names nobody is P's. */
  const task = async (w: World, values: Record<string, unknown> = {}) => (await ctx.db.insert(issues).values({ companyId: w.companyId, title: "Launch step",
    status: "in_progress", assigneeAgentId: w.X, createdByUserId: w.P, ...values } as never).returning())[0]!.id as string;

  /** `agentId` at work on a task, on P's behalf: its calls with the token of its own live run. */
  async function atWork(w: World, agentId: string, issueId: string) {
    const runId = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({ id: runId, companyId: w.companyId, agentId, status: "running", invocationSource: "assignment",
      issueId, startedAt: new Date(), responsibleUserId: w.P, contextSnapshot: { issueId } });
    return { runId, http: app({ type: "agent", source: "agent_jwt", companyId: w.companyId, agentId, runId, onBehalfOfUserId: w.P,
      onBehalfOfMemberships: [{ companyId: w.companyId, membershipRole: "owner", status: "active" }] }) };
  }

  /** X's own request for an item, as the route answers it. `extra` goes into the request: the mark, for one. */
  async function asks(w: World, kind: Kind, extra: Record<string, unknown> = {}, on?: { task: string; http: ReturnType<typeof app> }) {
    const issueId = on?.task ?? await task(w);
    const x = on ?? { task: issueId, ...await atWork(w, w.X, issueId) };
    const { payload } = KINDS[kind];
    const res = isApproval(kind)
      ? await request(x.http).post(`/api/companies/${w.companyId}/approvals`).send({ type: kind, payload, issueIds: [issueId], ...extra })
      : await request(x.http).post(`/api/issues/${issueId}/interactions`).send({ kind, payload, title: "For Pat", addresseeUserId: w.P, ...extra });
    return { res, x, issueId };
  }
  async function ask(w: World, kind: Kind, extra: Record<string, unknown> = {}): Promise<Item> {
    const { res, issueId } = await asks(w, kind, extra);
    expect(res.status, `${kind}: ${res.text}`).toBe(201);
    return itemOf(kind, issueId, res.body.id);
  }
  const itemOf = (kind: Kind, issueId: string, id: string): Item => ({ id, kind, task: issueId,
    path: isApproval(kind) ? `/api/approvals/${id}` : `/api/issues/${issueId}/interactions/${id}` });

  /** A message of `who`'s in a chat, by their own sign-in unless `values` says otherwise. */
  const message = async (w: World, values: Partial<typeof issueComments.$inferInsert> = {}) => (await ctx.db.insert(issueComments).values({ companyId: w.companyId,
    issueId: w.chat, authorUserId: w.P, authorType: "user", clientRequestId: `chat-${randomUUID()}`, senderCredential: "session",
    body: "Please answer what waits for me.", ...values }).returning())[0]!;

  /** SP's turn, started by P's message in their chat. */
  async function turn(w: World, options: { sentAt?: Date; joined?: string[] } = {}) {
    const said = await message(w, options.sentAt ? { createdAt: options.sentAt } : {});
    const runId = randomUUID();
    const wake = (commentId: string) => ({ companyId: w.companyId, agentId: w.SP, source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: w.P, idempotencyKey: `conversation-comment:${commentId}`, runId,
      payload: { issueId: w.chat, commentId, _paperclipWakeContext: { source: "issue.comment", issueId: w.chat, wakeCommentId: commentId, wakeCommentIds: [commentId] } } });
    const [started] = await ctx.db.insert(agentWakeupRequests).values({ ...wake(said.id), status: "claimed" }).returning();
    await ctx.db.insert(heartbeatRuns).values({ id: runId, companyId: w.companyId, agentId: w.SP, status: "running", invocationSource: "on_demand",
      issueId: w.chat, startedAt: new Date(), responsibleUserId: w.P, wakeupRequestId: started!.id,
      contextSnapshot: { issueId: w.chat, taskId: w.chat, wakeCommentId: said.id, wakeCommentIds: [said.id], conversationSessionGeneration: 0 } });
    const [identity] = await ctx.db.insert(runIdentityContexts).values({ companyId: w.companyId, runId, revision: 1, responsibleUserId: w.P, messageId: said.id,
      cause: "conversation_message", correlationId: `chat-${runId}`, status: "accepted", acceptedAt: new Date() }).returning();
    await ctx.db.update(heartbeatRuns).set({ activeIdentityContextId: identity!.id }).where(eq(heartbeatRuns.id, runId));
    for (const id of options.joined ?? []) await ctx.db.insert(agentWakeupRequests).values({ ...wake(id), status: "coalesced" });
    await ctx.db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, w.chat));
    const http = app({ type: "agent", source: "agent_jwt", companyId: w.companyId, agentId: w.SP, runId, onBehalfOfUserId: w.P,
      onBehalfOfMemberships: [{ companyId: w.companyId, membershipRole: "owner", status: "active" }] });
    const over = () => ctx.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    return { runId, http, said: said.id, over };
  }

  const codeOf = (res: { body: { code?: string; details?: { code?: string } } }) => res.body.code ?? res.body.details?.code ?? null;
  /** An answer with `http`: the status and, for a refusal, its code. `said` goes beside the answer. */
  const answer = (http: ReturnType<typeof app>, item: Item, said: Record<string, unknown> = {}, verb?: string) =>
    request(http).post(`${item.path}/${verb ?? KINDS[item.kind].verb}`).send({ ...(verb ? {} : KINDS[item.kind].answer), ...said });
  const tried = async (http: ReturnType<typeof app>, item: Item, said: Record<string, unknown> = {}, verb?: string) => {
    const res = await answer(http, item, said, verb);
    return [res.status, res.status < 300 ? null : codeOf(res)];
  };

  const row = async (item: Item) => (await ctx.db.execute(sql`select * from ${sql.identifier(isApproval(item.kind) ? "approvals" : "issue_thread_interactions")}
    where id = ${item.id}::uuid`) as unknown as Array<Record<string, unknown>>)[0]!;
  const open = async (item: Item) => (await row(item)).status === "pending";
  /** The statements the server saved with the answers on an item, oldest first. */
  async function records(item: Item) {
    const [exists] = await ctx.db.execute(sql`select to_regclass('public.owner_answer_statements') is not null as here`) as unknown as Array<{ here: boolean }>;
    if (!exists!.here) return "this server keeps none";
    return (await ctx.db.execute(sql`select agent_id, run_id, for_user_id, asker_touches, touches, reason, cited_comment_id from owner_answer_statements
      where coalesce(interaction_id, approval_id) = ${item.id}::uuid order by created_at`)) as unknown as Array<Record<string, unknown>>;
  }
  /** Nothing at all of an answer: the item is open, without a statement, and no activity says that somebody answered it. */
  async function untouched(w: World, item: Item) {
    const said = await records(item);
    const logged = await ctx.db.execute(sql`select action from activity_log where company_id = ${w.companyId}::uuid and details ->> 'answeredForUserId' is not null
      and (entity_id = ${item.id} or details ->> 'interactionId' = ${item.id})`);
    return await open(item) && (said === "this server keeps none" || said.length === 0) && logged.length === 0;
  }

  return { app, world, turnSwitch, task, atWork, asks, ask, itemOf, message, turn, answer, tried, codeOf, row, open, records, untouched };
}
export type TouchesWorld = Awaited<ReturnType<ReturnType<typeof touchesFixture>["world"]>>;
