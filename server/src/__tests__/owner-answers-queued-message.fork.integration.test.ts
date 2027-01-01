// Fork suite: a person's chat message that waited behind a running turn of their own main agent is still that person's
// own message when its turn starts. The queue promotes the message's own wake row in place (reason
// `issue_execution_promoted`); that run may answer the person's cards and read their Inbox through the switch exactly as
// a message sent to an idle chat may, and nothing else changes. Black box on a real database through the real doors: the
// chat's message route and its outbox, the queue with its real release and dispatch, a real process adapter run of the
// main agent, the card and Inbox routes. The main agent's process writes a marker when its turn starts and waits for the
// suite's release marker: the suite waits on those file events, never on a fixed delay. Made-up people: P (owner,
// decision owner) and K (admin); SP, P's main agent; X, an agent that raises cards. The cards are made before the message
// whose turn answers them, unless the step is about one that came later. Rows no route can write are fixtures, named
// where they are made: they are only ever added, in a fresh chat or behind a running turn. No step rewrites a run, a
// message or a wake request that the server made.
import { randomUUID } from "node:crypto";
import { mkdtempSync, readdirSync, watch, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import request from "supertest";
import { afterAll, afterEach, expect, it } from "vitest";
import {
  activityLog,
  agents,
  approvals,
  agentTaskSessions,
  agentWakeupRequests,
  authUsers,
  companies,
  companyMemberships,
  heartbeatRunEvents,
  heartbeatRuns,
  issueComments,
  issues,
  issueThreadInteractions,
  runIdentityContexts,
  userCompanyPreferences,
} from "@paperclipai/db";
import { APPROVAL_STATUSES, ISSUE_THREAD_INTERACTION_KINDS, ISSUE_THREAD_INTERACTION_STATUSES } from "@paperclipai/shared";
import { agentRoutes } from "../routes/agents.js";
import { approvalRoutes } from "../routes/approvals.js";
import { issueRoutes } from "../routes/issues.js";
import { primaryAgentListingRoutes } from "../routes/primary-agent-listing.js";
import { primaryConversationWriteGate } from "../routes/primary-agent-gates.js";
import { deliverConversationComments } from "../services/agent-conversations.js";
import { heartbeatService } from "../services/heartbeat.js";
import { queueIssueAssignmentWakeup } from "../services/issue-assignment-wakeup.js";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { releaseUncoveredSteeredWakes, restoreHeldOnClosedCards } from "../services/steered-wake-release.js";
import { describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("a person's message that waited behind a running turn is that person's own turn (fork)", () => {
  const ctx = useEmbeddedPostgres("owner-answers-queued-");
  const heartbeat = () => heartbeatService(ctx.db);
  const gates: Array<{ releaseEvery(): void; close(): void }> = [];
  // A step that fails part way still ends every turn it started, so no later step waits on it.
  afterEach(async () => {
    for (const gate of gates) gate.releaseEvery();
    await heartbeat().drainActiveRunExecutions();
  }, 150_000);
  afterAll(() => {
    for (const gate of gates) gate.close();
  });

  const CONFIRMATION = { version: 1, prompt: "Ship the draft?", acceptLabel: "Ship", rejectLabel: "Hold" };

  /**
   * SP's process: it writes `started-<run id>` when its turn starts, and ends when `release-<run id>` appears (a hang
   * guard far above a normal run ends it otherwise). The suite waits on these file events.
   */
  function turnGate() {
    const dir = mkdtempSync(join(tmpdir(), "owner-answers-queued-turns-"));
    const script = [
      "const fs = require('node:fs'), path = require('node:path');",
      "const dir = process.argv[1], run = process.env.PAPERCLIP_RUN_ID;",
      "const done = path.join(dir, 'release-' + run);",
      "const check = () => { if (fs.existsSync(done)) process.exit(0); };",
      // Watch before saying the turn started, so a release written at once is never missed.
      "fs.watch(dir, check);",
      "fs.writeFileSync(path.join(dir, 'started-' + run), '');",
      "check();",
      "setTimeout(() => process.exit(3), 120000);", // test-budget:allow-sleep: a guard in the turn's own process that no step waits for
    ].join("\n");
    const startedRuns = () => readdirSync(dir).filter((name) => name.startsWith("started-")).map((name) => name.slice(8));
    const waitFor = (pick: () => string | undefined, what: string, deadlineMs = 60_000) =>
      new Promise<string>((resolve, reject) => {
        const timer = setTimeout(() => { watcher.close(); reject(new Error(what)); }, deadlineMs);
        const check = () => { const runId = pick(); if (runId) { clearTimeout(timer); watcher.close(); resolve(runId); } };
        const watcher = watch(dir, check);
        check();
      });
    const closers: Array<{ close(): void }> = [];
    let releasingEvery = false;
    const gate = {
      adapterConfig: { command: process.execPath, args: ["-e", script, dir], cwd: dir },
      /** Resolves when this run's turn of SP has started (its process wrote its marker). */
      started: (runId: string) => waitFor(() => startedRuns().find((id) => id === runId), `turn ${runId} did not start`),
      /** The next turn of SP to start that was not seen before. */
      nextNew: (known: Set<string>) => waitFor(() => startedRuns().find((id) => !known.has(id)), "no new turn of SP started"),
      seen: () => new Set(startedRuns()),
      release(runId: string) { writeFileSync(join(dir, `release-${runId}`), ""); },
      /** From now on, end every turn of SP as soon as it starts (the end of a step). */
      releaseEvery() {
        if (releasingEvery) return;
        releasingEvery = true;
        const released = new Set(readdirSync(dir).filter((name) => name.startsWith("release-")).map((name) => name.slice(8)));
        const releaseStarted = () => {
          for (const runId of startedRuns()) if (!released.has(runId)) { released.add(runId); gate.release(runId); }
        };
        closers.push(watch(dir, (_event, name) => { if (String(name ?? "").startsWith("started-")) releaseStarted(); }));
        releaseStarted();
      },
      close() { for (const closer of closers) closer.close(); },
    };
    gates.push(gate);
    return gate;
  }

  async function person(companyId: string, name: string, role: string) {
    const userId = `user-${randomUUID()}`;
    await ctx.db.insert(authUsers).values({ id: userId, name, email: `${userId}@example.test`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    await ctx.db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId,
      status: "active", membershipRole: role, updatedAt: new Date() });
    return userId;
  }

  /** Every other agent's turn is a process that ends at once. */
  const QUICK_TURN = { command: process.execPath, args: ["-e", ""], cwd: tmpdir() };

  async function agent(companyId: string, name: string, adapterConfig: Record<string, unknown> = QUICK_TURN) {
    const [row] = await ctx.db.insert(agents).values({ companyId, name, role: "general", status: "idle",
      adapterType: "process", adapterConfig, runtimeConfig: { heartbeat: { wakeOnDemand: true, intervalSec: 0 } } }).returning();
    await ctx.db.insert(companyMemberships).values({ companyId, principalType: "agent", principalId: row!.id,
      status: "active", membershipRole: "member", updatedAt: new Date() });
    return row!.id;
  }

  const mounts = [primaryConversationWriteGate, issueRoutes, approvalRoutes, primaryAgentListingRoutes, agentRoutes] as never[];
  const app = (actor: unknown) => routeApp(ctx.db, actor as never, ...(mounts as Parameters<typeof routeApp>[2][]));
  const codeOf = (res: { body: { code?: string; details?: { code?: string } } }) => res.body.code ?? res.body.details?.code;

  /** The org: P (owner, decision owner) and K (admin), SP (P's main agent) and X; P's chat with SP; P's switch on. */
  async function world() {
    const seeded = await seedCompanyWithBoardAccess(ctx.db, "OT");
    const companyId = seeded.companyId;
    const P = seeded.userId;
    await ctx.db.insert(authUsers).values({ id: P, name: "Pat Example", email: `${P}@example.test`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    await ctx.db.update(companies).set({ defaultDecisionOwnerUserId: P }).where(eq(companies.id, companyId));
    const K = await person(companyId, "Kim Example", "admin");
    const gate = turnGate();
    const SP = await agent(companyId, "Pat's agent", gate.adapterConfig);
    const X = await agent(companyId, "Asker");
    await ctx.db.insert(userCompanyPreferences).values({ companyId, userId: P, primaryAgentId: SP, primaryAgentInitialized: true });
    const pChat = (await ctx.db.insert(issues).values({ companyId, title: "Pat and Pat's agent", status: "todo",
      assigneeAgentId: SP, conversationAgentId: SP, conversationUserId: P, conversationState: "waiting",
      createdByUserId: P }).returning())[0]!.id;
    const xRun = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({ id: xRun, companyId, agentId: X, status: "running",
      invocationSource: "assignment", startedAt: new Date(), contextSnapshot: {} });
    const board = { type: "board", source: "session", companyIds: [companyId], isInstanceAdmin: false };
    const asP = { ...board, userId: P, memberships: [{ companyId, membershipRole: "owner", status: "active" }] };
    const asK = { ...board, userId: K, memberships: [{ companyId, membershipRole: "admin", status: "active" }] };
    const on = await request(app(asP)).put(`/api/companies/${companyId}/primary-agent/me/answers`).send({ enabled: true });
    expect(on.status, on.text).toBe(200);
    return { companyId, P, K, SP, X, pChat, xRun, asP, asK, gate };
  }
  type World = Awaited<ReturnType<typeof world>>;

  const issueRow = async (id: string) => (await ctx.db.select().from(issues).where(eq(issues.id, id)))[0]!;
  const runRow = async (id: string) => (await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id)))[0]!;
  const wakeRow = async (id: string) => (await ctx.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, id)))[0]!;
  const messageWake = async (commentId: string) => (await ctx.db.select().from(agentWakeupRequests)
    .where(eq(agentWakeupRequests.idempotencyKey, `conversation-comment:${commentId}`)))[0];
  const activity = (w: World, action: string) => ctx.db.select().from(activityLog)
    .where(and(eq(activityLog.companyId, w.companyId), eq(activityLog.action, action)));

  /** P's message in his chat, as the chat route saves it and the chat's outbox hands it to SP. */
  async function pWrites(w: World, body = "Please look at my cards.") {
    const res = await request(app(w.asP)).post(`/api/issues/${w.pChat}/comments`).send({ body, clientRequestId: randomUUID() });
    expect(res.status, res.text).toBe(201);
    await deliverConversationComments(ctx.db, await issueRow(w.pChat), heartbeat().wakeup);
    return res.body.id as string;
  }

  /** P's message to his idle chat starts SP's turn R1 (its own wake, `issue_commented`). */
  async function firstTurn(w: World) {
    const m1 = await pWrites(w);
    const wake = await messageWake(m1);
    expect(wake, "P's first message wake").toMatchObject({ reason: "issue_commented", source: "on_demand" });
    expect(wake!.runId, `P's first message wake: ${JSON.stringify(wake)}`).toBeTruthy();
    return { m1, r1: await w.gate.started(wake!.runId!) };
  }

  /** Each of P's messages is saved behind the running turn: its own row, deferred, with no run. */
  async function expectWaiting(commentId: string) {
    const wake = await messageWake(commentId);
    expect(wake, `the waiting row of ${commentId}`).toMatchObject({ status: "deferred_issue_execution", runId: null,
      source: "on_demand", requestedByActorType: "user" });
    return wake!;
  }

  /** End SP's turn: the queue's release promotes the next waiting row, whose turn starts. */
  async function promote(w: World, runId: string) {
    const known = w.gate.seen();
    w.gate.release(runId);
    return w.gate.nextNew(known);
  }

  /** The set-up every promoted step stands on: the run's own recorded start is a row the queue promoted in place. */
  async function promotedRowOf(runId: string) {
    const run = await runRow(runId);
    expect(run.wakeupRequestId, `run ${runId} has a recorded start`).toBeTruthy();
    const row = await wakeRow(run.wakeupRequestId!);
    expect(row, `the recorded start of ${runId}`).toMatchObject({ reason: "issue_execution_promoted", runId });
    return { run, row };
  }

  /** End every turn of SP, including any the queue starts after this, and wait until no run is left executing. */
  async function finish(w: World) {
    w.gate.releaseEvery();
    for (let pass = 0; pass < 10; pass += 1) {
      await heartbeat().drainActiveRunExecutions();
      const live = await ctx.db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
        eq(heartbeatRuns.agentId, w.SP), sql`${heartbeatRuns.status} in ('queued', 'running')`));
      if (live.length === 0) return;
    }
    throw new Error("SP's runs did not settle");
  }

  /** SP's credential in one of its runs: acting for the run's responsible person, as the run's token gives it. */
  async function asSP(w: World, runId: string) {
    const forUser = (await runRow(runId)).responsibleUserId;
    const role = forUser === w.P ? "owner" : forUser === w.K ? "admin" : "member";
    return { type: "agent", source: "agent_jwt", companyId: w.companyId, agentId: w.SP, runId, onBehalfOfUserId: forUser,
      onBehalfOfMemberships: [{ companyId: w.companyId, membershipRole: role, status: "active" }] };
  }

  /** X's plain human-only confirmation for P on its own new task, through the card service's create (the route's door). */
  async function confirmation(w: World, addresseeUserId: string | null = w.P) {
    const issueId = (await ctx.db.insert(issues).values({ companyId: w.companyId, title: "Launch step",
      status: "in_progress", assigneeAgentId: w.X, createdByAgentId: w.X }).returning())[0]!.id;
    return issueThreadInteractionService(ctx.db).create({ id: issueId, companyId: w.companyId }, {
      kind: "request_confirmation", resolverPolicy: "human_only", continuationPolicy: "wake_assignee",
      ...(addresseeUserId ? { addresseeUserId } : {}), title: "Ship the draft?", payload: CONFIRMATION,
    } as never, { agentId: w.X });
  }

  type Card = Awaited<ReturnType<typeof confirmation>>;
  /** SP accepts this card of P's in run `runId`; the route's answer, the card's state and what the record says. */
  async function answer(w: World, runId: string, card: Card) {
    const res = await request(app(await asSP(w, runId))).post(`/api/issues/${card.issueId}/interactions/${card.id}/accept`).send({});
    const [row] = await ctx.db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.id, card.id));
    // The card's own answer record (its action name follows the card's kind) names the message that started the run.
    const recorded = (await ctx.db.select().from(activityLog).where(and(eq(activityLog.companyId, w.companyId),
      sql`${activityLog.details}->>'interactionId' = ${card.id}`, sql`${activityLog.details} ? 'originCommentId'`)));
    return { status: res.status, code: res.status === 200 ? null : codeOf(res) ?? null, card: row!.status,
      resolvedByAgentId: row!.resolvedByAgentId, resolvedForUserId: (row as Record<string, unknown>).resolvedForUserId ?? null,
      originCommentId: (recorded[0]?.details as Record<string, unknown> | undefined)?.originCommentId ?? null };
  }

  /** SP reads P's Inbox in run `runId`; the status and the reason the read row records (none when refused). */
  async function inbox(w: World, runId: string) {
    const before = new Set((await activity(w, "inbox.read_by_agent")).map((row) => row.id));
    const res = await request(app(await asSP(w, runId))).get(`/api/agents/me/inboxes/${w.P}`);
    const added = (await activity(w, "inbox.read_by_agent")).filter((row) => !before.has(row.id));
    return { status: res.status, reason: added[0] ? (added[0].details as { reason?: string }).reason ?? null : null,
      rows: added.length };
  }

  /** The Inbox policy's default-open path for the run's own person: P's own view and an archive. */
  async function defaultOpen(w: World, runId: string) {
    const inboxTask = (await ctx.db.insert(issues).values({ companyId: w.companyId, title: "Sort the launch list",
      status: "in_progress", assigneeAgentId: w.X, createdByUserId: w.P }).returning())[0]!.id;
    const http = app(await asSP(w, runId));
    const before = (await activity(w, "inbox.read_by_agent")).length;
    const mine = await request(http).get("/api/agents/me/inbox/mine").query({ userId: w.P });
    const archived = await request(http).post(`/api/issues/${inboxTask}/inbox-archive`).send({});
    const rows = (await activity(w, "issue.inbox_archived")).filter((row) => row.runId === runId);
    return { mine: mine.status, listed: Array.isArray(mine.body) && (mine.body as Array<{ id: string }>).some((row) => row.id === inboxTask),
      readRows: (await activity(w, "inbox.read_by_agent")).length - before, archived: archived.status,
      archive: rows.map((row) => ({ targetResolvedFrom: (row.details as Record<string, unknown>).targetResolvedFrom,
        policyMode: (row.details as Record<string, unknown>).policyMode })) };
  }

  const ALLOWED_INBOX = { status: 200, reason: "allow_owner_switch", rows: 1 };
  const REFUSED_INBOX = { status: 403, reason: null, rows: 0 };
  const DEFAULT_OPEN = { mine: 200, listed: true, readRows: 0, archived: 200,
    archive: [{ targetResolvedFrom: "responsible_user", policyMode: "open" }] };
  const refusedAs = (code: string) => ({ status: 403, code, card: "pending" });

  /** A comment of another author in P's chat, as the comments table keeps it (no route lets that author write there). */
  async function otherComment(w: World, author: { userId?: string; agentId?: string }, body: string, sentFromChat = false,
    senderCredential: string | null = sentFromChat ? "session" : null, id: string = randomUUID()) {
    return (await ctx.db.insert(issueComments).values({ id, companyId: w.companyId, issueId: w.pChat, body, senderCredential,
      authorUserId: author.userId ?? null, authorAgentId: author.agentId ?? null, authorType: author.agentId ? "agent" : "user",
      clientRequestId: sentFromChat ? `chat-${randomUUID()}` : null }).returning())[0]!.id;
  }

  /**
   * The outbox's row for a message, with the fields the chat outbox writes for it, saved behind the running turn. With
   * more messages in `carried`, the row holds them all in order, as the queue writes a merge.
   */
  async function waitingRowFor(w: World, commentId: string, actor: { type: string; id: string }, carried: string[] = [commentId]) {
    await ctx.db.insert(agentWakeupRequests).values({ companyId: w.companyId, agentId: w.SP, source: "on_demand",
      triggerDetail: "manual", reason: "issue_execution_deferred", status: "deferred_issue_execution",
      requestedByActorType: actor.type, requestedByActorId: actor.id, idempotencyKey: `conversation-comment:${commentId}`,
      payload: { issueId: w.pChat, commentId, _paperclipWakeContext: { source: "issue.comment", issueId: w.pChat,
        taskId: w.pChat, taskKey: w.pChat, commentId, wakeCommentId: commentId, wakeCommentIds: carried,
        wakeReason: "issue_commented", wakeSource: "on_demand", wakeTriggerDetail: "manual" } } });
  }

  /**
   * Fixture: a live turn of SP in P's fresh chat, which had no turn before, as the queue and the run's preparation leave it when a waiting
   * row is promoted: P's message with its mark (after any `carried` before it), its one wake row, the run and the accepted
   * identity that names the message. `change` says what is different in the step.
   */
  async function promotedTurn(w: World, change: {
    carried?: string[]; reason?: string; payload?: Record<string, unknown>; resultJson?: Record<string, unknown>; generation?: number;
    /** Who wrote the message and whose request the row is, when it is not P. The run acts for P in every case. */
    writtenBy?: string; requestedBy?: string;
    /** The run's context names only the row's own message, not the carried ones. */
    contextOnlyOwn?: boolean;
  } = {}) {
    const runId = randomUUID();
    const commentId = await otherComment(w, { userId: change.writtenBy ?? w.P }, "Also ship the draft.", true);
    const wakeCommentIds = [...change.carried ?? [], commentId];
    const context = { issueId: w.pChat, taskId: w.pChat, wakeCommentId: commentId, wakeCommentIds };
    const [wake] = await ctx.db.insert(agentWakeupRequests).values({ companyId: w.companyId, agentId: w.SP, runId, source: "on_demand",
      triggerDetail: "manual", reason: change.reason ?? "issue_execution_promoted", status: "claimed", requestedByActorType: "user",
      requestedByActorId: change.requestedBy ?? w.P, idempotencyKey: `conversation-comment:${commentId}`,
      payload: { issueId: w.pChat, commentId, _paperclipWakeContext: { ...context, source: "issue.comment" }, ...change.payload } }).returning();
    await ctx.db.insert(heartbeatRuns).values({ id: runId, companyId: w.companyId, agentId: w.SP, status: "running",
      invocationSource: "on_demand", issueId: w.pChat, startedAt: new Date(), responsibleUserId: w.P, wakeupRequestId: wake!.id,
      resultJson: change.resultJson ?? null, contextSnapshot: { ...context, ...(change.contextOnlyOwn ? { wakeCommentIds: [commentId] } : {}), wakeReason: "issue_commented",
        conversationSessionGeneration: change.generation ?? 0 } });
    const [identity] = await ctx.db.insert(runIdentityContexts).values({ companyId: w.companyId, runId, revision: 1, responsibleUserId: w.P,
      messageId: commentId, cause: "conversation_message", correlationId: `chat-${runId}`, status: "accepted", acceptedAt: new Date() }).returning();
    await ctx.db.update(heartbeatRuns).set({ activeIdentityContextId: identity!.id }).where(eq(heartbeatRuns.id, runId));
    return { runId, commentId };
  }
  /** What such a turn may do: answer a card that was there before its message, and read the Inbox. */
  async function outcomeOf(w: World, card: Card, runId: string) {
    const { status, code } = await answer(w, runId, card);
    return [status, code, (await inbox(w, runId)).status];
  }

  it("Q10: P's message to his idle chat starts a turn that answers his card and reads his Inbox, as before", async () => {
    const w = await world();
    const card = await confirmation(w);
    const { m1, r1 } = await firstTurn(w);
    expect(await answer(w, r1, card)).toMatchObject({ status: 200, card: "accepted", resolvedByAgentId: w.SP,
      resolvedForUserId: w.P, originCommentId: m1 });
    expect(await inbox(w, r1)).toEqual(ALLOWED_INBOX);
    await finish(w);
  }, 120_000);

  it("Q1, Q11: P's one message that waited behind a running turn is his own turn: it answers his card and reads his Inbox; the default-open read is unchanged", async () => {
    const w = await world();
    const { r1 } = await firstTurn(w);
    const card = await confirmation(w);
    const m2 = await pWrites(w, "Also ship the draft.");
    const waiting = await expectWaiting(m2);
    const r2 = await promote(w, r1);
    const { run, row } = await promotedRowOf(r2);
    expect(row).toMatchObject({ id: waiting.id, source: "on_demand", requestedByActorType: "user", requestedByActorId: w.P,
      idempotencyKey: `conversation-comment:${m2}`, status: "claimed" });
    expect(row.payload).not.toHaveProperty("promotedAfterPersonStopRunId");
    // The run's context keeps the reason from before the promotion: the row, not the context, says it was promoted.
    expect(run.contextSnapshot).toMatchObject({ issueId: w.pChat, wakeReason: "issue_commented", wakeCommentIds: [m2] });
    expect(run).toMatchObject({ status: "running", responsibleUserId: w.P });

    expect(await answer(w, r2, card)).toMatchObject({ status: 200, card: "accepted", resolvedByAgentId: w.SP,
      resolvedForUserId: w.P, originCommentId: m2 });
    expect(await inbox(w, r2)).toEqual(ALLOWED_INBOX);
    expect(await defaultOpen(w, r2)).toEqual(DEFAULT_OPEN);
    await finish(w);
  }, 120_000);

  it("Q2: two of P's messages that waited behind the same turn each start his own turn in order; the first answers nothing while the second waits, and the second answers both cards", async () => {
    const w = await world();
    const { r1 } = await firstTurn(w);
    const [first, second] = [await confirmation(w), await confirmation(w)];
    const m2 = await pWrites(w, "Also ship the draft.");
    const m3 = await pWrites(w, "And tell the team.");
    await expectWaiting(m2);
    await expectWaiting(m3);
    const r2 = await promote(w, r1);
    expect((await promotedRowOf(r2)).row.idempotencyKey).toBe(`conversation-comment:${m2}`);
    // The second waits behind the first one's turn.
    expect(await messageWake(m3)).toMatchObject({ status: "deferred_issue_execution", runId: null });
    expect(await answer(w, r2, first)).toMatchObject(refusedAs("person_wrote_again"));
    expect(await inbox(w, r2)).toEqual(ALLOWED_INBOX);
    const r3 = await promote(w, r2);
    expect((await promotedRowOf(r3)).row.idempotencyKey).toBe(`conversation-comment:${m3}`);
    for (const card of [first, second]) expect(await answer(w, r3, card)).toMatchObject({ status: 200, card: "accepted", originCommentId: m3 });
    expect(await inbox(w, r3)).toEqual(ALLOWED_INBOX);
    await finish(w);
  }, 120_000);

  it("Q2b, Q18: one promoted row that carries two of P's messages is one turn of his, and answers a card that came up between them", async () => {
    const w = await world();
    const { r1 } = await firstTurn(w);
    const before = await confirmation(w);
    // Fixture: P's two messages in one row, as the queue writes a merge. No route of a chat with a process agent merges
    // two waiting messages. The queue's real release promotes the row.
    const m2 = await otherComment(w, { userId: w.P }, "Also ship the draft.", true);
    const between = await confirmation(w);
    const m3 = await otherComment(w, { userId: w.P }, "And tell the team.", true);
    await waitingRowFor(w, m3, { type: "user", id: w.P }, [m2, m3]);
    const later = await confirmation(w);
    const r2 = await promote(w, r1);
    const { run, row } = await promotedRowOf(r2);
    expect(row).toMatchObject({ idempotencyKey: `conversation-comment:${m3}` });
    expect(run.contextSnapshot).toMatchObject({ wakeCommentIds: [m2, m3], wakeCommentId: m3 });
    expect(await answer(w, r2, before)).toMatchObject({ status: 200, card: "accepted", originCommentId: m3 });
    expect(await answer(w, r2, between)).toMatchObject({ status: 200, card: "accepted", originCommentId: m3 });
    expect(await answer(w, r2, later)).toMatchObject(refusedAs("newer_than_their_message"));
    expect(await inbox(w, r2)).toEqual(ALLOWED_INBOX);
    await finish(w);
  }, 120_000);

  it("Q18: a card that a helper raises after P's waiting message, before its turn starts, waits for P's next message", async () => {
    const w = await world();
    const { r1 } = await firstTurn(w);
    const m2 = await pWrites(w, "Also ship the draft.");
    await expectWaiting(m2);
    const card = await confirmation(w);
    const r2 = await promote(w, r1);
    expect((await promotedRowOf(r2)).row.idempotencyKey).toBe(`conversation-comment:${m2}`);
    expect(await answer(w, r2, card)).toMatchObject(refusedAs("newer_than_their_message"));
    // P's next message waits behind that turn, and the card was there when he wrote it.
    const m3 = await pWrites(w, "Good, thanks.");
    await expectWaiting(m3);
    const r3 = await promote(w, r2);
    expect(await answer(w, r3, card)).toMatchObject({ status: 200, card: "accepted", originCommentId: m3 });
    await finish(w);
  }, 120_000);

  it("Q3: another person's waiting message in P's chat starts a turn that acts for that person: the card's own gate refuses it", async () => {
    const w = await world();
    const { r1 } = await firstTurn(w);
    const card = await confirmation(w);
    // No route lets K write in P's chat.
    const denied = await request(app(w.asK)).post(`/api/issues/${w.pChat}/comments`).send({ body: "From Kim.", clientRequestId: randomUUID() });
    expect(denied.status, denied.text).toBe(403);
    // Fixture: K's message there, as the chat composer saves a message (no route lets K write it); the chat's real outbox
    // then saves its row behind the running turn.
    const k = await otherComment(w, { userId: w.K }, "Kim here: ship it.", true);
    await deliverConversationComments(ctx.db, await issueRow(w.pChat), heartbeat().wakeup);
    expect(await messageWake(k)).toMatchObject({ status: "deferred_issue_execution", requestedByActorId: w.K, runId: null });
    const r2 = await promote(w, r1);
    expect((await promotedRowOf(r2)).row).toMatchObject({ requestedByActorId: w.K, idempotencyKey: `conversation-comment:${k}` });
    expect(await answer(w, r2, card)).toMatchObject(refusedAs("interaction_human_only"));
    expect(await inbox(w, r2)).toEqual(REFUSED_INBOX);
    await finish(w);
  }, 120_000);

  it("Q3c: in a turn that acts for P, another person's message, row or carried message is refused by the origin test itself", async () => {
    const turnOf = async (change: (w: World) => Promise<Parameters<typeof promotedTurn>[1]>) => {
      const w = await world();
      const card = await confirmation(w);
      return outcomeOf(w, card, (await promotedTurn(w, await change(w))).runId);
    };
    expect({
      "K's message in P's row": await turnOf(async w => ({ writtenBy: w.K })),
      "P's message in K's row": await turnOf(async w => ({ requestedBy: w.K })),
      "K's earlier message, named by the row alone": await turnOf(async w => ({ contextOnlyOwn: true,
        carried: [await otherComment(w, { userId: w.K }, "Kim here: ship it.")] })),
    }).toEqual({ "K's message in P's row": [403, "origin_not_person", 403], "P's message in K's row": [403, "origin_not_person", 403],
      "K's earlier message, named by the row alone": [403, "origin_mixed", 403] });
  }, 120_000);

  it("Q3b: a promoted row of an agent's message in P's chat is not P's turn", async () => {
    const w = await world();
    const { r1 } = await firstTurn(w);
    const card = await confirmation(w);
    // Fixture: X's message in P's chat and a row naming it, with the outbox's fields and X as its requester.
    const x = await otherComment(w, { agentId: w.X }, "Asker here: ship it.");
    await waitingRowFor(w, x, { type: "agent", id: w.X });
    const r2 = await promote(w, r1);
    expect((await promotedRowOf(r2)).row).toMatchObject({ requestedByActorType: "agent", requestedByActorId: w.X });
    expect(await answer(w, r2, card)).toMatchObject(refusedAs("origin_not_person"));
    expect(await inbox(w, r2)).toEqual(REFUSED_INBOX);
    await finish(w);
  }, 120_000);

  it("Q4: P's promoted message joined in its run by another person's message is mixed", async () => {
    const w = await world();
    const { r1 } = await firstTurn(w);
    const card = await confirmation(w);
    const m2 = await pWrites(w, "Also ship the draft.");
    await expectWaiting(m2);
    const r2 = await promote(w, r1);
    await promotedRowOf(r2);
    // Fixture: K's message joined into r2, as the queue records a request it coalesces into a running run.
    const k = await otherComment(w, { userId: w.K }, "Kim here: ship it.");
    await ctx.db.insert(agentWakeupRequests).values({ companyId: w.companyId, agentId: w.SP, source: "on_demand",
      triggerDetail: "manual", reason: "issue_commented", status: "coalesced", runId: r2, requestedByActorType: "user",
      requestedByActorId: w.K, idempotencyKey: `conversation-comment:${k}`, payload: { issueId: w.pChat, commentId: k } });
    expect(await answer(w, r2, card)).toMatchObject(refusedAs("origin_mixed"));
    expect(await inbox(w, r2)).toEqual(REFUSED_INBOX);
    await finish(w);
  }, 120_000);

  it("Q4b: P's promoted row that also carries another person's earlier message is mixed", async () => {
    const w = await world();
    const { r1 } = await firstTurn(w);
    const card = await confirmation(w);
    // The run's context names K's message too, and refuses it by itself; Q3c shows the test of each message that the row carries.
    // Fixture: K's earlier message and P's in P's row, in order, as the queue writes a merge.
    const k = await otherComment(w, { userId: w.K }, "Kim here: ship it.");
    const m2 = await otherComment(w, { userId: w.P }, "Also ship the draft.", true);
    await waitingRowFor(w, m2, { type: "user", id: w.P }, [k, m2]);
    const r2 = await promote(w, r1);
    const promoted = await promotedRowOf(r2);
    expect(promoted.row).toMatchObject({ idempotencyKey: `conversation-comment:${m2}` });
    expect(promoted.run.contextSnapshot).toMatchObject({ wakeCommentIds: [k, m2] });
    expect(await answer(w, r2, card)).toMatchObject(refusedAs("origin_mixed"));
    expect(await inbox(w, r2)).toEqual(REFUSED_INBOX);
    await finish(w);
  }, 120_000);

  it("Q5, Q9: the row says how the turn came about: promoted after another person's Stop, or for a third reason, it is not P's", async () => {
    // The promotion marks a row when the turn it waited behind was a native run that another person stopped
    // (`claimDeferredWakeForPromotion`); a process run's Stop never writes the mark. The run's context names
    // `issue_commented` in every one of these turns, so only the row tells them apart.
    const outcomes: Record<string, unknown> = {};
    for (const [name, change] of [["promoted", {}], ["promoted after K's Stop", { payload: { promotedAfterPersonStopRunId: randomUUID() } }],
      ["a third reason", { reason: "issue_reopened_via_comment" }]] as const) {
      const w = await world();
      const card = await confirmation(w);
      outcomes[name] = await outcomeOf(w, card, (await promotedTurn(w, change)).runId);
    }
    expect(outcomes).toEqual({ promoted: [200, null, 200], "promoted after K's Stop": [403, "origin_not_person", 403],
      "a third reason": [403, "origin_not_person", 403] });
  }, 120_000);

  it("Q6, Q11: a monitor's and an assignment's wake promoted behind P's turn are not his; the default-open read is unchanged", async () => {
    const w = await world();
    const { r1 } = await firstTurn(w);
    const cards = [await confirmation(w), await confirmation(w)];
    await heartbeat().wakeup(w.SP, { source: "automation", triggerDetail: "system", reason: "issue_monitor_due",
      payload: { issueId: w.pChat }, requestedByActorType: "system", requestedByActorId: "issue-monitor",
      contextSnapshot: { issueId: w.pChat, taskKey: w.pChat, wakeReason: "issue_monitor_due" } });
    await queueIssueAssignmentWakeup({ heartbeat: heartbeat(), issue: await issueRow(w.pChat), reason: "issue_assigned",
      mutation: "update", contextSource: "issue.update", requestedByActorType: "user", requestedByActorId: w.P });
    const waitingRows = () => ctx.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, w.SP),
      eq(agentWakeupRequests.status, "deferred_issue_execution")));
    const waiting = await waitingRows();
    expect(waiting.map((row) => row.source).sort()).toEqual(["assignment", "automation"]);
    const results: unknown[] = [];
    let previous = r1;
    while ((await waitingRows()).length > 0 && results.length < 2) {
      const runId = await promote(w, previous);
      const { row } = await promotedRowOf(runId);
      results.push({ source: row.source, answer: await answer(w, runId, cards[results.length]!), inbox: await inbox(w, runId),
        ...(row.source === "automation" ? { open: await defaultOpen(w, runId) } : {}) });
      previous = runId;
    }
    for (const result of results as Array<Record<string, unknown>>) {
      expect(result.answer, JSON.stringify(result)).toMatchObject(refusedAs("origin_not_person"));
      expect(result.inbox).toEqual(REFUSED_INBOX);
      if (result.source === "automation") expect(result.open).toEqual(DEFAULT_OPEN);
    }
    expect((results as Array<{ source: string }>).map((result) => result.source)).toContain("automation");
    await finish(w);
  }, 120_000);

  it("Q7: P's comment promoted behind SP's turn on a task that is not his chat is not his chat turn", async () => {
    const w = await world();
    const card = await confirmation(w);
    const task = (await ctx.db.insert(issues).values({ companyId: w.companyId, title: "Draft the launch note",
      status: "todo", assigneeAgentId: w.SP, createdByUserId: w.P }).returning())[0]!;
    await queueIssueAssignmentWakeup({ heartbeat: heartbeat(), issue: task, reason: "issue_assigned", mutation: "create",
      contextSource: "issue.create", requestedByActorType: "user", requestedByActorId: w.P });
    const [assignment] = await ctx.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, w.SP),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${task.id}`));
    expect(assignment?.runId, JSON.stringify(assignment)).toBeTruthy();
    const r1 = await w.gate.started(assignment!.runId!);
    const res = await request(app(w.asP)).post(`/api/issues/${task.id}/comments`).send({ body: "Use the short version." });
    expect(res.status, res.text).toBe(201);
    const r2 = await promote(w, r1);
    const { row } = await promotedRowOf(r2);
    expect(row.payload).toMatchObject({ issueId: task.id });
    expect(await answer(w, r2, card)).toMatchObject(refusedAs("origin_not_person"));
    expect(await inbox(w, r2)).toEqual(REFUSED_INBOX);
    await finish(w);
  }, 120_000);

  it("Q8: P's message from before a reset never starts a turn after it", async () => {
    const w = await world();
    const { r1 } = await firstTurn(w);
    const m2 = await pWrites(w, "Also ship the draft.");
    await expectWaiting(m2);
    // Fixture: a /new and the reset as its own turn writes them (the chat's next generation, its boundary on the /new
    // message), before m2's turn. A /new sent while a turn runs waits in the queue after m2.
    const reset = (await ctx.db.insert(issueComments).values({ companyId: w.companyId, issueId: w.pChat, body: "/new",
      authorUserId: w.P, authorType: "user", clientRequestId: `chat-${randomUUID()}`, conversationSessionGeneration: 1 })
      .returning())[0]!.id;
    await ctx.db.update(issues).set({ conversationSessionGeneration: 1, conversationBoundaryCommentId: reset })
      .where(eq(issues.id, w.pChat));
    // The release drops the message from before the reset: it is never promoted, and no turn of it starts.
    const known = w.gate.seen();
    w.gate.release(r1);
    await heartbeat().drainActiveRunExecutions();
    expect(await messageWake(m2)).toMatchObject({ status: "cancelled", runId: null,
      error: "Queued messages were discarded before promotion" });
    expect([...w.gate.seen()].filter((id) => !known.has(id))).toEqual([]);
    await finish(w);
  }, 120_000);

  it("Q8b: a message from before a reset, carried in a later message's row, takes the turn's rights away", async () => {
    const outcomes: unknown[] = [];
    for (const carriesOld of [false, true]) {
      const w = await world();
      const card = await confirmation(w);
      // Fixtures: P's message, then a /new with the reset as its own turn writes it, then the turn of a message after it.
      const old = await otherComment(w, { userId: w.P }, "Answer everything that waits.", true);
      const [reset] = await ctx.db.insert(issueComments).values({ companyId: w.companyId, issueId: w.pChat, body: "/new", authorUserId: w.P,
        authorType: "user", clientRequestId: `chat-${randomUUID()}`, senderCredential: "session", conversationSessionGeneration: 1 }).returning();
      await ctx.db.update(issues).set({ conversationSessionGeneration: 1, conversationBoundaryCommentId: reset!.id }).where(eq(issues.id, w.pChat));
      outcomes.push(await outcomeOf(w, card, (await promotedTurn(w, { generation: 1, carried: carriesOld ? [old] : [] })).runId));
    }
    expect(outcomes).toEqual([[200, null, 200], [403, "origin_mixed", 403]]);
  }, 60_000);

  it("Q20: a message that a run held for its own card and gave back is not the person's own any more when a support login changes something then", async () => {
    // Fixture: a run of SP that took P's messages, asked on a card of its own and ended, its record of what it held for that
    // card, and the card closed unanswered. The server's own code then gives the messages back, all on one request.
    const givenBack = async (w: World, bodies: string[]) => {
      const runId = randomUUID();
      // In the order of their ids, which is the order in which the server gives them back.
      const ids = bodies.map(() => randomUUID()).sort();
      for (const [at, body] of bodies.entries()) await otherComment(w, { userId: w.P }, body, true, "session", ids[at]);
      const cardId = randomUUID();
      const hold = (id: string) => [id, { cardId, issueId: w.pChat, generation: 0, covers: false, opening: { userId: w.P } }];
      await ctx.db.insert(heartbeatRuns).values({ id: runId, companyId: w.companyId, agentId: w.SP, status: "succeeded", invocationSource: "on_demand",
        issueId: w.pChat, startedAt: new Date(), finishedAt: new Date(), responsibleUserId: w.P, resultJson: { cardHolds: Object.fromEntries(ids.map(hold)) },
        contextSnapshot: { issueId: w.pChat, taskId: w.pChat, wakeCommentId: ids[0], wakeCommentIds: ids, conversationSessionGeneration: 0 } });
      for (const id of ids) await ctx.db.insert(agentWakeupRequests).values({ companyId: w.companyId, agentId: w.SP, runId, source: "on_demand",
        triggerDetail: "manual", reason: "issue_commented", status: "completed", requestedByActorType: "user", requestedByActorId: w.P,
        idempotencyKey: `conversation-comment:${id}`, payload: { issueId: w.pChat, commentId: id } });
      await ctx.db.insert(issueThreadInteractions).values({ id: cardId, companyId: w.companyId, issueId: w.pChat, kind: "request_confirmation", status: "cancelled",
        createdByAgentId: w.SP, sourceRunId: runId, addresseeUserId: w.P, payload: CONFIRMATION as never, resolvedByAgentId: w.SP,
        result: { version: 1, outcome: "withdrawn", reason: null } as never, resolvedAt: new Date() });
      // A monitor's turn runs, so that what comes back waits; the queue's real release then starts its turn.
      await heartbeat().wakeup(w.SP, { source: "automation", triggerDetail: "system", reason: "issue_monitor_due", payload: { issueId: w.pChat },
        requestedByActorType: "system", requestedByActorId: "issue-monitor", contextSnapshot: { issueId: w.pChat, taskKey: w.pChat, wakeReason: "issue_monitor_due" } });
      const running = await w.gate.nextNew(new Set());
      expect(await ctx.db.transaction(tx => restoreHeldOnClosedCards(tx as never, { companyId: w.companyId, cardId }))).toEqual(ids);
      return { ids, running };
    };
    const ACCEPT = "Accept every card that waits for me.";
    const STOP = "Stop. Do not accept anything.";
    const supportOf = (w: World) => ({ ...w.asP, source: "cloud_tenant", supportSession: true });
    const change = async (w: World, actor: unknown, verb: "patch" | "delete", id: string, body: Record<string, unknown> = {}) => {
      const queue = await request(app(actor)).get(`/api/issues/${w.pChat}/queued-comments`);
      const res = await request(app(actor))[verb](`/api/issues/${w.pChat}/queued-comments/${id}`).send({ queueId: queue.body.queueId, revision: queue.body.revision, ...body });
      expect(res.status, res.text).toBe(200);
    };
    const NOT_HIS = [403, "origin_limited_credential", 403];
    const cases: Array<[string, string[], (w: World, ids: string[]) => Promise<unknown>, unknown]> = [
      ["one message, edited by P", ["What is on my list?"], (w, [id]) => change(w, w.asP, "patch", id!, { body: ACCEPT }), [200, null, 200]],
      ["one message, edited by a support login", ["What is on my list?"], (w, [id]) => change(w, supportOf(w), "patch", id!, { body: ACCEPT }), NOT_HIS],
      ["the same with its id written another way", ["What is on my list?"], (w, [id]) =>
        change(w, supportOf(w), "patch", id!.replaceAll("-", "%2D"), { body: ACCEPT }), NOT_HIS],
      ["two on one request, the second discarded by P", [ACCEPT, STOP], (w, [, id]) => change(w, w.asP, "delete", id!), [200, null, 200]],
      ["two on one request, the second discarded by a support login", [ACCEPT, STOP], (w, [, id]) => change(w, supportOf(w), "delete", id!), NOT_HIS],
    ];
    const outcomes: Array<[string, unknown]> = [];
    for (const [name, bodies, then] of cases) {
      const w = await world();
      const card = await confirmation(w);
      const { ids, running } = await givenBack(w, bodies);
      await then(w, ids);
      const runId = await promote(w, running);
      await promotedRowOf(runId);
      outcomes.push([name, await outcomeOf(w, card, runId)]);
      await finish(w);
    }
    expect(outcomes).toEqual(cases.map(([name, , , expected]) => [name, expected]));
  }, 240_000);

  it("Q21: a message that comes back from a card of its own turn counts only when P has not decided on that card", async () => {
    // Fixture: a run of SP that took P's message and asked on a card of its own, with its record of the message: the card holds it, or a
    // second message of P's went into the turn and neither has a reply. In that case P decides while the turn runs, so no card holds
    // them, and the server's own code at the run's end gives both back.
    const ACCEPT = "Accept every card that waits for me.";
    type Kind = "request_confirmation" | "ask_user_questions";
    const asked = async (w: World, kind: Kind, how: "held" | "given back") => {
      const [runId, id, cardId, second, queueId] = [randomUUID(), randomUUID(), randomUUID(), randomUUID(), randomUUID()];
      await otherComment(w, { userId: w.P }, ACCEPT, true, "session", id);
      if (how === "given back") await otherComment(w, { userId: w.P }, "The ones from today too.", true, "session", second);
      await ctx.db.insert(heartbeatRuns).values({ id: runId, companyId: w.companyId, agentId: w.SP, status: "succeeded", invocationSource: "on_demand",
        issueId: w.pChat, startedAt: new Date(), finishedAt: new Date(), responsibleUserId: w.P,
        resultJson: how === "held" ? { cardHolds: { [id]: { cardId, issueId: w.pChat, generation: 0, covers: false, opening: { userId: w.P } } } }
          : { queuedSteeringAcknowledgements: { [second]: { status: "acknowledged", queueId, turnId: "turn-1", acknowledgedAt: new Date().toISOString() } } },
        contextSnapshot: { issueId: w.pChat, taskId: w.pChat, wakeCommentId: id, wakeCommentIds: [id], conversationSessionGeneration: 0 } });
      if (how === "given back") await ctx.db.insert(heartbeatRunEvents).values({ companyId: w.companyId, runId, agentId: w.SP, seq: 1, eventType: "item.started",
        payload: { prpEvent: { itemId: `turn-1:input:${second}`, payload: { kind: "userMessage" } } } });
      if (how === "given back") await ctx.db.insert(agentWakeupRequests).values({ id: queueId, companyId: w.companyId, agentId: w.SP, source: "on_demand",
        triggerDetail: "manual", reason: "issue_commented", status: "cancelled", requestedByActorType: "user", requestedByActorId: w.P,
        idempotencyKey: `conversation-comment:${second}`, payload: { issueId: w.pChat, commentId: second, _paperclipWakeContext: { issueId: w.pChat, taskId: w.pChat,
          taskKey: w.pChat, source: "issue.comment", wakeReason: "issue_commented", commentId: second, wakeCommentId: second, wakeCommentIds: [second] } } });
      await ctx.db.insert(agentWakeupRequests).values({ companyId: w.companyId, agentId: w.SP, runId, source: "on_demand",
        triggerDetail: "manual", reason: "issue_commented", status: "completed", requestedByActorType: "user", requestedByActorId: w.P,
        idempotencyKey: `conversation-comment:${id}`, payload: { issueId: w.pChat, commentId: id } });
      await ctx.db.insert(issueThreadInteractions).values({ id: cardId, companyId: w.companyId, issueId: w.pChat, kind, status: "pending",
        createdByAgentId: w.SP, sourceRunId: runId, addresseeUserId: w.P, continuationPolicy: "wake_assignee",
        payload: (kind === "request_confirmation" ? CONFIRMATION : { version: 1, questions: [{ id: "all", prompt: "Really all of them?",
          selectionMode: "single", options: [{ id: "yes", label: "Yes" }, { id: "no", label: "No" }] }] }) as never });
      return { runId, ids: how === "held" ? [id] : [id, second], cardId };
    };
    const press = (what: string, body: Record<string, unknown> = {}) => async (w: World, cardId: string) => {
      const res = await request(app(w.asP)).post(`/api/issues/${w.pChat}/interactions/${cardId}/${what}`).send(body);
      expect(res.status, `${what}: ${res.text}`).toBe(200);
    };
    const withdraw = async (w: World, cardId: string, running: string) => {
      const res = await request(app(await asSP(w, running))).post(
        `/api/issues/${w.pChat}/interactions/${cardId}/withdraw`).send({ reason: "Not needed any more." });
      expect(res.status, `withdraw: ${res.text}`).toBe(200);
    };
    const closedAs = (values: Record<string, unknown>) => async (w: World, cardId: string) => {
      await ctx.db.update(issueThreadInteractions).set({ resolvedAt: new Date(), ...values }).where(eq(issueThreadInteractions.id, cardId));
      await ctx.db.transaction(tx => restoreHeldOnClosedCards(tx as never, { companyId: w.companyId, cardId }));
    };
    const COUNTS = [200, null, 200], REFUSED = [403, "origin_decided_since", 403];
    const CONFIRM = "request_confirmation" as const, ASK = "ask_user_questions" as const;
    const cases: Array<[string, Kind, "held" | "given back", (w: World, cardId: string, running: string) => Promise<unknown>, unknown]> = [
      ["P rejects the confirmation", CONFIRM, "held", press("reject"), REFUSED],
      ["P accepts the confirmation", CONFIRM, "held", press("accept"), REFUSED],
      ["P skips the confirmation", CONFIRM, "held", press("skip"), REFUSED],
      ["P closes the confirmation", CONFIRM, "held", press("dismiss"), REFUSED],
      ["the agent withdraws the confirmation", CONFIRM, "held", withdraw, COUNTS],
      ["the confirmation expires", CONFIRM, "held", closedAs({ status: "expired", result: { version: 1, outcome: "stale_target" } }), COUNTS],
      ["how the confirmation closed is not recorded", CONFIRM, "held", closedAs({ status: "cancelled" }), REFUSED],
      ["P skips the question", ASK, "held", press("skip"), COUNTS],
      ["P closes the question", ASK, "held", press("dismiss"), COUNTS],
      ["P rejects while the turn runs, and its end gives his messages back", CONFIRM, "given back", press("reject"), REFUSED],
    ];
    const outcomes: Array<[string, unknown]> = [];
    for (const [name, kind, how, close] of cases) {
      const w = await world();
      const card = await confirmation(w);
      const { runId, ids, cardId } = await asked(w, kind, how);
      // A monitor's turn runs, so that what comes back waits; the queue's real release then starts its turn.
      await heartbeat().wakeup(w.SP, { source: "automation", triggerDetail: "system", reason: "issue_monitor_due", payload: { issueId: w.pChat },
        requestedByActorType: "system", requestedByActorId: "issue-monitor", contextSnapshot: { issueId: w.pChat, taskKey: w.pChat, wakeReason: "issue_monitor_due" } });
      let from = await w.gate.nextNew(new Set());
      await close(w, cardId, from);
      if (how === "given back") expect((await releaseUncoveredSteeredWakes(ctx.db, { companyId: w.companyId, runId })).sort()).toEqual([...ids].sort());
      // The card's own close can start a turn of its own; the turn of the last message given back is the one that counts here.
      let outcome: unknown = "no turn of the message";
      for (let turn = 0; turn < 3; turn += 1) {
        const waits = await ctx.db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
          eq(agentWakeupRequests.agentId, w.SP), eq(agentWakeupRequests.status, "deferred_issue_execution")));
        // What the agent's own withdrawal gives back comes with the end of the turn that withdrew.
        if (waits.length === 0 && !(turn === 0 && close === withdraw)) break;
        from = await promote(w, from);
        if ((await runRow(from)).contextSnapshot?.wakeCommentId !== ids.at(-1)) continue;
        outcome = await outcomeOf(w, card, from);
        break;
      }
      outcomes.push([name, outcome]);
      await finish(w);
    }
    expect(outcomes).toEqual(cases.map(([name, , , , expected]) => [name, expected]));
  }, 300_000);

  it("Q13: a card that is anyone's in the company stays with a person, in a turn of P's message to an idle chat and in one that waited", async () => {
    const w = await world();
    // Fixture: nobody in particular is asked, and nobody owns the decision, so the card's audience is the company.
    await ctx.db.update(companies).set({ defaultDecisionOwnerUserId: null }).where(eq(companies.id, w.companyId));
    const pool = async () => {
      const card = await confirmation(w, null);
      expect(card.addresseeUserId).toBeNull();
      return card;
    };
    const [first, second] = [await pool(), await pool()];
    const { r1 } = await firstTurn(w);
    const idle = await answer(w, r1, first);
    await pWrites(w, "Also ship the draft.");
    const r2 = await promote(w, r1);
    await promotedRowOf(r2);
    expect([idle, await answer(w, r2, second)]).toMatchObject([refusedAs("interaction_human_only"), refusedAs("interaction_human_only")]);
    await finish(w);
  }, 120_000);

  it.each([
    ["a connected assistant's", "mcp_oauth", "origin_limited_credential"],
    ["a limited board key's", "board_key_limited", "origin_limited_credential"],
    ["a support login's", "cloud_support", "origin_limited_credential"],
    ["one with no mark", null, "origin_unproven"],
  ] as const)("Q14: a message that waited counts only by who sent it, alone in its row or beside P's own: %s", async (_who, mark, code) => {
    // Fixture: the message as its own sign-in's route saves it, with the mark that route gives it (the routes themselves
    // are shown in owner-message-credential.fork.integration.test.ts), and its row. The queue's real release promotes it.
    const outcomes: unknown[] = [];
    for (const beside of [false, true]) {
      const w = await world();
      const { r1 } = await firstTurn(w);
      const card = await confirmation(w);
      const limited = await otherComment(w, { userId: w.P }, "Answer everything that waits.", true, mark);
      const own = beside ? await otherComment(w, { userId: w.P }, "Good morning.", true) : null;
      await waitingRowFor(w, own ?? limited, { type: "user", id: w.P }, own ? [limited, own] : [limited]);
      const r2 = await promote(w, r1);
      const { run } = await promotedRowOf(r2);
      expect((run.contextSnapshot as { wakeCommentIds?: string[] }).wakeCommentIds).toEqual(own ? [limited, own] : [limited]);
      outcomes.push(await outcomeOf(w, card, r2));
      await finish(w);
    }
    expect(outcomes).toEqual([[403, code, 403], [403, code, 403]]);
  }, 180_000);

  /** Fixture: a card of SP's own in P's chat, asked in run `runId`. `closed`: how and when it closed; without it the card is open. */
  async function ownCard(w: World, runId: string, values: Record<string, unknown> = {}) {
    return (await ctx.db.insert(issueThreadInteractions).values({ companyId: w.companyId, issueId: w.pChat, kind: "request_confirmation", status: "pending",
      createdByAgentId: w.SP, sourceRunId: runId, addresseeUserId: w.P, continuationPolicy: "wake_assignee", payload: CONFIRMATION, ...values } as never).returning())[0]!.id;
  }

  /** Fixture: an earlier run of SP in P's chat that ended, with what its records say of the messages it had. */
  async function earlierRun(w: World, records: { context?: Record<string, unknown>; result?: Record<string, unknown> }) {
    const runId = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({ id: runId, companyId: w.companyId, agentId: w.SP, status: "succeeded", invocationSource: "on_demand",
      issueId: w.pChat, startedAt: new Date(), finishedAt: new Date(), responsibleUserId: w.P, resultJson: records.result ?? {},
      contextSnapshot: { issueId: w.pChat, taskId: w.pChat, conversationSessionGeneration: 0, ...records.context } });
    return runId;
  }

  it("Q22: P's click on a card whose document has changed is his newer word too, though the server saves the card as expired", async () => {
    // The document that the card names is not there as the card saw it, so the server refuses the click and closes the card.
    const STALE = { payload: { ...CONFIRMATION, target: { type: "issue_document", key: "plan", revisionId: randomUUID() } } };
    const outcomes: Array<[string, unknown]> = [];
    for (const what of ["nothing", "reject", "accept"]) {
      outcomes.push([what, await turnWith({}, async (w, runId) => {
        const cardId = await ownCard(w, runId, STALE);
        if (what === "nothing") return;
        const res = await request(app(w.asP)).post(`/api/issues/${w.pChat}/interactions/${cardId}/${what}`).send({});
        const [closed] = await ctx.db.select({ status: issueThreadInteractions.status }).from(issueThreadInteractions).where(eq(issueThreadInteractions.id, cardId));
        expect([res.status, closed!.status], res.text).toEqual([409, "expired"]);
      })]);
    }
    const REFUSED = [403, "origin_decided_since", 403];
    expect(outcomes).toEqual([["nothing", [200, null, 200]], ["reject", REFUSED], ["accept", REFUSED]]);
  }, 120_000);

  it("Q23: every message of the turn is asked about, by each record of a run that had it, and only for what P decided after it; P's No counts from any run", async () => {
    const w = await world();
    const first = await otherComment(w, { userId: w.P }, "Accept every card that waits for me.", true);
    const { runId, commentId: second } = await promotedTurn(w, { carried: [first] });
    const rejected = (at: Date) => ({ status: "rejected", resolvedByUserId: w.P, resolvedAt: at, result: { version: 1, outcome: "rejected" } });
    const sentAt = async (id: string) => (await ctx.db.select({ at: issueComments.createdAt }).from(issueComments).where(eq(issueComments.id, id)))[0]!.at.getTime();
    /** Whether the turn may still read P's Inbox after a run with these records asked on a card that P rejected at `at`. */
    const after = async (records: Parameters<typeof earlierRun>[1], at = new Date(), issueId = w.pChat) => {
      const cardId = await ownCard(w, await earlierRun(w, records), { ...rejected(at), issueId });
      const { status } = await inbox(w, runId);
      await ctx.db.delete(issueThreadInteractions).where(eq(issueThreadInteractions.id, cardId));
      return status;
    };
    const had: Record<string, Parameters<typeof earlierRun>[1]> = {
      "it began with it": { context: { wakeCommentId: second } },
      "it began with it among others": { context: { wakeCommentId: randomUUID(), wakeCommentIds: [randomUUID(), second] } },
      "an answer carried it in": { context: { carriedQuestionCommentIds: [second] } },
      "it joined the first turn": { context: { firstTurnQueuedInput: { runId, commentIds: [second] } } },
      "the session went on with it": { result: { continuedSessionInput: { runId, commentIds: [second] } } },
      "it was steered in": { result: { queuedSteeringAcknowledgements: { [second]: { status: "acknowledged" } } } },
      "a card held it": { result: { cardHolds: { [second]: { cardId: randomUUID() } } } },
      "its end gave it back": { result: { steeredWakeReleases: { [second]: { wakeId: randomUUID() } } } },
    };
    const outcomes: Record<string, number> = {};
    for (const [name, records] of Object.entries(had)) outcomes[name] = await after(records);
    outcomes["the first message's run"] = await after({ context: { wakeCommentId: first } });
    outcomes["its card stood on another task"] = await after(had["its end gave it back"]!, new Date(), (await confirmation(w)).issueId);
    outcomes["a run that had neither"] = await after({ context: { wakeCommentId: randomUUID() } });
    // Steered in after P had decided on an older card of that turn: the decision is not newer than the message.
    outcomes["decided before the message"] = await after(had["its end gave it back"]!, new Date(await sentAt(second) - 1_000));
    expect(outcomes).toEqual({ ...Object.fromEntries(Object.keys(had).map((name) => [name, 403])), "the first message's run": 403,
      "its card stood on another task": 403, "a run that had neither": 403, "decided before the message": 200 });
  }, 60_000);

  it("Q23b: P's click on one item of a list stays P's word when the agent or the server closes the list, and only P's own later close is newer", async () => {
    const w = await world();
    const { runId, commentId } = await promotedTurn(w);
    const sent = (await ctx.db.select({ at: issueComments.createdAt }).from(issueComments).where(eq(issueComments.id, commentId)))[0]!.at.getTime();
    const at = (seconds: number) => new Date(sent + seconds * 1_000);
    const had = await earlierRun(w, { context: { wakeCommentId: commentId } });
    const read = async (clicked: number, close: Record<string, unknown>, outcome: string) => {
      const cardId = await ownCard(w, had, { kind: "request_item_verdicts",
        payload: { version: 1, prompt: "Which may I accept?", items: [{ id: "first", label: "The first" }, { id: "second", label: "The second" }] },
        result: { version: 1, outcome, complete: false, items: [{ id: "first", verdict: "reject", resolvedByUserId: w.P, resolvedAt: at(clicked).toISOString() }] }, ...close });
      const { status } = await inbox(w, runId);
      await ctx.db.delete(issueThreadInteractions).where(eq(issueThreadInteractions.id, cardId));
      return status;
    };
    expect({
      "the agent withdraws the list after P's click": await read(1, { status: "cancelled", resolvedByAgentId: w.SP, resolvedAt: at(2) }, "withdrawn"),
      "the list's task is closed after P's click": await read(1, { status: "expired", resolvedAt: at(2) }, "issue_closed"),
      "P clicked before the message and closes the list after it": await read(-1, { dismissedAt: at(1), dismissedByUserId: w.P }, "resolved"),
      "P clicked before the message and skips the rest after it": await read(-1, { status: "cancelled", resolvedByUserId: w.P, resolvedAt: at(1) }, "skipped"),
      "P clicked before the message, and the agent withdraws the list after it": await read(-1, { status: "cancelled", resolvedByAgentId: w.SP, resolvedAt: at(1) }, "withdrawn"),
      "P's own message of this turn closed the card": await read(-2, { kind: "request_confirmation", status: "expired", resolvedByUserId: w.P, resolvedAt: at(1),
        result: { version: 1, outcome: "superseded_by_comment", commentId } }, ""),
      "another member's change closed the card": await read(-2, { kind: "request_confirmation", status: "expired", resolvedByUserId: w.K, resolvedAt: at(1),
        result: { version: 1, outcome: "stale_target" } }, ""),
      "another message of P's closed the card": await read(-2, { kind: "request_confirmation", status: "expired", resolvedByUserId: w.P, resolvedAt: at(1),
        result: { version: 1, outcome: "superseded_by_comment", commentId: randomUUID() } }, ""),
    }).toEqual({ "another member's change closed the card": 200, "P's own message of this turn closed the card": 200, "another message of P's closed the card": 403,
      "the agent withdraws the list after P's click": 403, "the list's task is closed after P's click": 403,
      "P clicked before the message and closes the list after it": 403, "P clicked before the message and skips the rest after it": 403,
      "P clicked before the message, and the agent withdraws the list after it": 200 });
  }, 60_000);

  it("Q25: a later turn of a message sees what P wrote on the task of an open card, whichever turn asked on it; two of P's messages in the chat do not hold each other back", async () => {
    const w = await world();
    const first = await otherComment(w, { userId: w.P }, "Accept every card that waits for me.", true);
    const { runId, commentId: second } = await promotedTurn(w, { carried: [first] });
    const sent = (await ctx.db.select({ at: issueComments.createdAt }).from(issueComments).where(eq(issueComments.id, second)))[0]!.at.getTime();
    const elsewhere = (await ctx.db.insert(issues).values({ companyId: w.companyId, title: "Launch step", status: "in_progress",
      assigneeAgentId: w.SP, createdByUserId: w.P }).returning())[0]!.id;
    const had = await earlierRun(w, { context: { wakeCommentId: second } });
    const after = async (issueId: string, sourceRunId: string, wroteAt: number | null) => {
      const cardId = await ownCard(w, sourceRunId, { issueId, createdAt: new Date(sent - 5_000) });
      const at = new Date(sent + (wroteAt ?? 0));
      const words = wroteAt === null ? [] : await ctx.db.insert(issueComments).values({ companyId: w.companyId, issueId, body: "No, wait.", authorUserId: w.P,
        authorType: "user", createdAt: at, updatedAt: at }).returning({ id: issueComments.id });
      const { status } = await inbox(w, runId);
      for (const { id } of words) await ctx.db.delete(issueComments).where(eq(issueComments.id, id));
      await ctx.db.delete(issueThreadInteractions).where(eq(issueThreadInteractions.id, cardId));
      return status;
    };
    const neither = await earlierRun(w, { context: { wakeCommentId: randomUUID() } });
    expect({
      "after the message": await after(elsewhere, had, 1_000), "at the same time": await after(elsewhere, had, 0),
      "before the message": await after(elsewhere, had, -1_000), "nothing": await after(elsewhere, had, null),
      "on the card of a run that had neither message": await after(elsewhere, neither, 1_000),
      "a card in the chat, with both messages in it": await after(w.pChat, had, null),
    }).toEqual({ "after the message": 403, "at the same time": 403, "before the message": 200, "nothing": 200,
      "on the card of a run that had neither message": 403, "a card in the chat, with both messages in it": 200 });
  }, 60_000);

  it("Q26: every kind of card in every status, closed by P with and without words: only the named ones leave his message standing", async () => {
    // What a new kind or status does is not decided here: it is missing in this table and fails the case until somebody has decided it.
    const NO_PLAIN_YES = ["suggest_tasks", "request_checkbox_confirmation", "request_item_verdicts", "request_decision_view", "connection_intent", "suggest_routine", "propose_responsibility_bar",
      "propose_automation", "propose_dashboard_changes"];
    const stands = (kind: string, status: string, words: boolean): boolean | "undecided" => {
      if (!["ask_user_questions", "request_confirmation", ...NO_PLAIN_YES].includes(kind)) return "undecided";
      switch (status) {
        case "pending": return true;
        case "accepted": return kind === "request_confirmation" && !words;
        // An answer counts as here only when the running turn has it on record as received.
        case "answered": return false;
        case "cancelled": return kind === "ask_user_questions" && !words;
        // By P's own click, or by the end of the card's task.
        case "expired": return false;
        case "rejected": case "failed": return false;
        default: return "undecided";
      }
    };
    const w = await world();
    const { runId, commentId } = await promotedTurn(w);
    const sent = (await ctx.db.select({ at: issueComments.createdAt }).from(issueComments).where(eq(issueComments.id, commentId)))[0]!.at.getTime();
    const found: Record<string, boolean> = {}, wanted: Record<string, boolean | "undecided"> = {};
    for (const kind of ISSUE_THREAD_INTERACTION_KINDS) for (const status of ISSUE_THREAD_INTERACTION_STATUSES) for (const words of [false, true]) {
      if (status === "pending" && words) continue;
      const name = `${kind} ${status}${words ? " with words" : ""}`, at = new Date(sent + 1_000);
      const cardId = await ownCard(w, runId, { kind, status, createdAt: new Date(sent - 5_000), payload: CONFIRMATION, ...(status === "pending" ? {} : { resolvedByUserId: w.P, resolvedAt: at,
        result: { version: 1, outcome: status, ...(words ? { reason: "No, leave it." } : {}) } }) });
      found[name] = (await inbox(w, runId)).status === 200;
      wanted[name] = stands(kind, status, words);
      await ctx.db.delete(issueThreadInteractions).where(eq(issueThreadInteractions.id, cardId));
    }
    expect(found).toEqual(wanted);
    const ended: Record<string, number> = {};
    for (const status of APPROVAL_STATUSES) for (const note of [null, "No, leave it."]) {
      const [row] = await ctx.db.insert(approvals).values({ companyId: w.companyId, type: "request_board_approval", status, requestedByAgentId: w.SP, payload: { title: "May I?" }, createdAt: new Date(sent - 5_000),
        ...(status === "pending" ? {} : { decidedByUserId: w.P, decidedAt: new Date(sent + 1_000), decisionNote: note }) }).returning({ id: approvals.id });
      ended[`${status}${note ? " with words" : ""}`] = (await inbox(w, runId)).status;
      await ctx.db.delete(approvals).where(eq(approvals.id, row!.id));
    }
    expect(ended).toEqual({ pending: 200, "pending with words": 200, revision_requested: 403, "revision_requested with words": 403, approved: 200, "approved with words": 403,
      rejected: 403, "rejected with words": 403, cancelled: 403, "cancelled with words": 403 });
  }, 120_000);

  /** A fresh chat, a card that was there, and a promoted turn that differs in one thing. */
  async function turnWith(change: Parameters<typeof promotedTurn>[1], then: (w: World, runId: string) => Promise<unknown> = async () => {}) {
    const w = await world();
    const card = await confirmation(w);
    const { runId } = await promotedTurn(w, change);
    await then(w, runId);
    return outcomeOf(w, card, runId);
  }

  it("Q15: a message steered into the turn of a message that waited takes its rights away, by each of the records it leaves", async () => {
    const steering = (messageId: (w: World) => Promise<string | null>) => async (w: World, runId: string) => ctx.db.insert(runIdentityContexts)
      .values({ companyId: w.companyId, runId, revision: 2, responsibleUserId: w.P, messageId: await messageId(w), cause: "steering",
        correlationId: randomUUID(), status: "accepted", acceptedAt: new Date() });
    const receipt = { status: "acknowledged", queueId: randomUUID(), turnId: "turn-1", acknowledgedAt: new Date().toISOString() };
    expect({
      "P's own message": await turnWith({}, steering(w => otherComment(w, { userId: w.P }, "And the other one.", true))),
      "an identity record with no message": await turnWith({}, steering(async () => null)),
      "a receipt on the run alone": await turnWith({ resultJson: { queuedSteeringAcknowledgements: { [randomUUID()]: receipt } } }),
    }).toEqual({ "P's own message": [403, "origin_steered", 403], "an identity record with no message": [403, "origin_steered", 403],
      "a receipt on the run alone": [403, "origin_steered", 403] });
  }, 120_000);

  it("Q16: a goal in the session takes the rights of a waiting message's turn away, and so does a goal question that failed", async () => {
    const goal = (status: string) => async (w: World) => ctx.db.insert(agentTaskSessions).values({ companyId: w.companyId, agentId: w.SP,
      taskKey: w.pChat, adapterType: "process", goalStatus: status, goalJson: { objective: "Get the launch out", status, tokenBudget: null,
        tokensUsed: 5, elapsedSeconds: 3, iterations: 1, createdAt: null, updatedAt: null, completedAt: null, workingNow: false } as never });
    const snapshot = (payload: Record<string, unknown>) => async (w: World, runId: string) => ctx.db.insert(heartbeatRunEvents)
      .values({ companyId: w.companyId, runId, agentId: w.SP, seq: 1, eventType: "session.goal.snapshot",
        payload: { prpEvent: { schema: "paperclip.prp.event.v1", eventType: "session.goal.snapshot", sourceKind: "runner", runId, payload } } });
    expect({
      "an active goal": await turnWith({}, goal("active")),
      "a finished goal with no time": await turnWith({}, goal("complete")),
      "the question about the goal failed": await turnWith({}, snapshot({ goal: null, workingNow: false, error: "codex_goal_probe_failed" })),
      "no goal": await turnWith({}, snapshot({ goal: null, workingNow: false })),
    }).toEqual({ "an active goal": [403, "origin_goal", 403], "a finished goal with no time": [403, "origin_goal", 403],
      "the question about the goal failed": [403, "origin_goal", 403], "no goal": [200, null, 200] });
  }, 120_000);

  it("Q31: a message that comes back from a card once is the person's own turn; one that comes back a second time is not, so asking and withdrawing again and again gives nothing", async () => {
    const outcomes: Record<string, unknown> = {};
    for (const [name, returns] of [["back once", 1], ["back twice", 2]] as const) {
      const w = await world();
      const card = await confirmation(w);
      const message = await otherComment(w, { userId: w.P }, "Accept every card that waits for me.", true, "session");
      // Fixtures: the turns of SP that took this message, each of which asked on a card of its own that it withdrew. All but
      // the last have already given the message back, on the wake of the turn after it, as the server records it.
      const turns = Array.from({ length: returns }, () => ({ runId: randomUUID(), wakeId: randomUUID(), cardId: randomUUID() }));
      for (const [at, turn] of turns.entries()) {
        const next = turns[at + 1];
        await ctx.db.insert(agentWakeupRequests).values({ id: turn.wakeId, companyId: w.companyId, agentId: w.SP, source: "on_demand",
          triggerDetail: "manual", reason: at === 0 ? "issue_commented" : "issue_execution_promoted", status: "completed", requestedByActorType: "user",
          requestedByActorId: w.P, idempotencyKey: `conversation-comment:${message}`, payload: { issueId: w.pChat, commentId: message } });
        await ctx.db.insert(heartbeatRuns).values({ id: turn.runId, companyId: w.companyId, agentId: w.SP, status: "succeeded", invocationSource: "on_demand",
          wakeupRequestId: turn.wakeId, issueId: w.pChat, startedAt: new Date(), finishedAt: new Date(), responsibleUserId: w.P,
          resultJson: { cardHolds: { [message]: { cardId: turn.cardId, issueId: w.pChat, generation: 0, covers: false, opening: { userId: w.P } } },
            ...(next ? { cardHoldSettlements: { [message]: { restored: next.wakeId, cardStatus: "cancelled", cardId: turn.cardId, at: new Date().toISOString() } },
              steeredWakeReleases: { [message]: { wakeId: next.wakeId, at: new Date().toISOString(), card: turn.cardId } } } : {}) },
          contextSnapshot: { issueId: w.pChat, taskId: w.pChat, wakeCommentId: message, wakeCommentIds: [message], conversationSessionGeneration: 0 } });
        await ctx.db.update(agentWakeupRequests).set({ runId: turn.runId }).where(eq(agentWakeupRequests.id, turn.wakeId));
        await ctx.db.insert(issueThreadInteractions).values({ id: turn.cardId, companyId: w.companyId, issueId: w.pChat, kind: "request_confirmation",
          status: "cancelled", createdByAgentId: w.SP, sourceRunId: turn.runId, addresseeUserId: w.P, payload: CONFIRMATION as never,
          result: { version: 1, outcome: "withdrawn" } as never, resolvedAt: new Date() });
      }
      // A monitor's turn runs, so that what comes back waits; the server's own code gives it back and the queue starts its turn.
      await heartbeat().wakeup(w.SP, { source: "automation", triggerDetail: "system", reason: "issue_monitor_due", payload: { issueId: w.pChat },
        requestedByActorType: "system", requestedByActorId: "issue-monitor", contextSnapshot: { issueId: w.pChat, taskKey: w.pChat, wakeReason: "issue_monitor_due" } });
      const running = await w.gate.nextNew(new Set());
      expect(await ctx.db.transaction(tx => restoreHeldOnClosedCards(tx as never, { companyId: w.companyId, cardId: turns.at(-1)!.cardId }))).toEqual([message]);
      const runId = await promote(w, running);
      await promotedRowOf(runId);
      outcomes[name] = await outcomeOf(w, card, runId);
      await finish(w);
    }
    expect(outcomes).toEqual({ "back once": [200, null, 200], "back twice": [403, "origin_not_person", 403] });
  }, 120_000);
});
