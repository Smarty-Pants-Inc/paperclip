import { createHash, randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, it } from "vitest";
import { agents, agentWakeupRequests, chatEndpoints, chatMessageLinks, companies, heartbeatRuns, issues } from "@paperclipai/db";
import { errorHandler } from "../../middleware/error-handler.js";
import { issueRoutes } from "../../routes/issues.js";
import { chatInboundWakeNoticeWork } from "../../services/chat-inbound-wake-notice-work.js";
import { DEFERRED_CHAT_WAKE_RETRY_DELAYS_MS } from "../../services/durable-chat-wakeup.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { githubResponseCommentService } from "../../services/chat-github-response-comments.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";
import { createChatChannelHarness } from "./harness.js";
import { boardActor, describeEmbeddedPostgres, makeMessage, makeThread } from "./providers.js";

// A message from a connected chat waits behind its task's run. The run ends, but a person has moved the task to Backlog,
// so the message can't start work. It is tried again after 1 min, 10 min, 1 h, 6 h and 24 h, and is then given up, about
// 31 hours later. Whoever wrote it is told once in the chat. A message that is already older than a day when it is first
// tried stays silent: nobody wants an answer about old saved messages.
const NOT_STARTED = "This follow-up was not started. Open the task in Paperclip for details.";
const HOUR = 60 * 60_000;

describeEmbeddedPostgres("a chat message that used up all its tries", () => {
  const h = createChatChannelHarness();
  const github = createGitHubHarness(h);
  const reviews = createGitHubReviewHarness(h, github);

  async function waitingMessage() {
    const fixture = await h.seedCompany();
    const { companyId, assignedAgentId: agentId } = fixture;
    await h.db.update(companies).set({ defaultResponsibleUserId: "owner-user" }).where(eq(companies.id, companyId));
    const slack = await h.configuredSlackEndpoint(fixture, { linkedBoardUser: true });
    await h.db.update(chatEndpoints).set({ status: "active" }).where(eq(chatEndpoints.id, slack.endpoint.id));
    const { thread } = makeThread({ channelId: "CTRIES", id: "slack:CTRIES:700.1", name: "notes" });
    const say = (id: string, text: string, mentioned = false) => h.deliverMessage({ callbacks: slack.callbacks, endpointId: slack.endpoint.id,
      thread, trigger: mentioned ? "mention" : "subscribed_message", message: makeMessage({ id, text, userId: "UBOARD", mentioned }) });
    return { slack, ...await waitingBehindRun({ companyId, agentId, chat: slack, say }) };
  }

  /** On GitHub the message is a mention on an issue or a pull request. The chat has not answered it yet. */
  async function waitingMention(on: "an issue" | "a pull request", review?: "a push first") {
    const f = await reviews.reviewBotFixture();
    await h.db.update(companies).set({ defaultResponsibleUserId: "owner-user" }).where(eq(companies.id, f.companyId));
    const { thread } = makeThread({ channelId: "paperclipai/paperclip", id: `github:paperclipai/paperclip:${on === "an issue" ? "issue:" : ""}427` });
    /** A push to the pull request asks for an automatic review. The same person made it. */
    const push = async () => {
      const pull = { number: 427, title: "Review", body: "", state: "open", draft: false, base: { sha: "a".repeat(40), ref: "master" },
        head: { sha: "b".repeat(40) }, user: { id: 42, login: "octocat", type: "User" }, labels: [] };
      f.setSupplementalProviderFetch(async input => String(input).endsWith("/pulls/427") ? Response.json(pull) : undefined);
      const before = (await h.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId))).length;
      expect((await f.service.handleWebhook(f.endpoint.publicId, "github", github.signedGitHubWebhookRequest({ event: "pull_request",
        delivery: randomUUID(), webhookSecret: f.webhookSecret, payload: { action: "synchronize", installation: { id: 2468 }, pull_request: pull,
          sender: { id: 42, login: "octocat" }, repository: { id: 97531, full_name: "paperclipai/paperclip", name: "paperclip",
            owner: { id: 1357, login: "paperclipai" } } } }))).status).toBe(202);
      await expect.poll(async () => (await h.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId))).length,
        { timeout: 10_000 }).toBe(before + 1);
    };
    const say = (id: string, text: string) => review && id === "700.2" ? push() : h.deliverMessage({ callbacks: f.callbacks, endpointId: f.endpoint.id, provider: "github", thread, trigger: "mention",
      message: makeMessage({ id: `427${id.slice(-1)}`, text: `@${f.endpoint.botUsername} ${text}`, userId: "42", userName: "octocat", mentioned: true }) });
    const m = await waitingBehindRun({ companyId: f.companyId, agentId: f.assignedAgentId, chat: f, say });
    const settle = () => githubResponseCommentService(h.db, f.providerFetch).processPending();
    const written = () => [...f.responseComments.values()].map(comment => String(comment.body).split("\n\n<!--")[0]);
    /** The review of this pull request as the App published it before a response had a final mark. */
    const oldReview = () => {
      const marker = `<!-- paperclip-review:${createHash("sha256").update(JSON.stringify(`${f.endpoint.id}:97531:427`)).digest("hex")} -->`;
      f.responseComments.set(555, { id: 555, body: `Two findings.\n\n${marker}`, html_url: "https://github.com/comment/555", thread: "issues:427", user: { login: f.endpoint.botUsername! } });
    };
    return { ...m, settle, written, push, oldReview };
  }

  async function waitingBehindRun({ companyId, agentId, chat: slack, say }: { companyId: string; agentId: string;
    chat: Pick<Awaited<ReturnType<typeof h.configuredSlackEndpoint>>, "service" | "endpoint" | "wakeup" | "runtime">;
    say: (id: string, text: string, mentioned?: boolean) => Promise<void> }) {
    // The task's first message has its run, and that run is still going when the next message comes.
    await say("700.1", "@maya write the report", true);
    const issueId = (await h.readChatConversationsByEndpointId(slack.endpoint.id))[0]!.issueId!;
    const [first] = await h.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId));
    const [run] = await h.db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", invocationSource: "assignment", runtimeMode: "legacy",
      runtimeModeResolvedAt: new Date(), startedAt: new Date(), wakeupRequestId: first!.id, contextSnapshot: { issueId, taskId: issueId } }).returning();
    await h.db.update(agentWakeupRequests).set({ status: "claimed", runId: run!.id }).where(eq(agentWakeupRequests.id, first!.id));
    await h.db.update(issues).set({ status: "in_progress", executionRunId: run!.id, checkoutRunId: run!.id }).where(eq(issues.id, issueId));
    const heartbeat = heartbeatService(h.db);
    slack.wakeup.mockImplementation(heartbeat.wakeup);
    await say("700.2", "and add the March figures");
    const requests = async () => (await h.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId)))
      .filter(wake => wake.id !== first!.id);
    const messageId = (await requests())[0]!.id;
    const saved = async () => (await requests()).find(wake => wake.id === messageId)!;
    expect(await saved()).toMatchObject({ status: "deferred_issue_execution", runId: null });

    /** One pass of the notice worker and the publisher. */
    const publish = async (service = slack.service) => {
      const worker = chatInboundWakeNoticeWork(service);
      for (const entry of await worker.load({ companyId })) await worker.check(entry);
      await service.processPendingPublications();
    };
    /** What one server has posted to the thread, and what it has changed there. */
    const shown = (server = slack.runtime) => {
      const runtime = server.get(slack.endpoint.id);
      return [...runtime?.posts ?? [], ...runtime?.edits ?? []].map(message => message.text);
    };
    const edited = () => slack.runtime.get(slack.endpoint.id)!.edits.map(message => message.text);
    const later = (ms: number) => h.db.update(agentWakeupRequests).set({
      createdAt: sql`${agentWakeupRequests.createdAt} - make_interval(secs => ${ms / 1000})`,
      payload: sql`case when ${agentWakeupRequests.payload} ? 'chatResume' then jsonb_set(${agentWakeupRequests.payload}, '{chatResume,nextAttemptAt}',
        to_jsonb(((${agentWakeupRequests.payload} #>> '{chatResume,nextAttemptAt}')::timestamptz - make_interval(secs => ${ms / 1000}))::text))
        else ${agentWakeupRequests.payload} end`,
    }).where(eq(agentWakeupRequests.companyId, companyId));
    /** The run ends, and a person has moved the task to Backlog. */
    const toBacklog = async () => {
      await h.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run!.id));
      await h.db.update(issues).set({ status: "backlog", executionRunId: null, checkoutRunId: null }).where(eq(issues.id, issueId));
    };
    const tryAgain = () => heartbeat.resumeDeferredExecutionReceipts({ companyId });
    /** Every try at its own time, until the message is given up. */
    const wholeSchedule = async () => {
      for (const wait of DEFERRED_CHAT_WAKE_RETRY_DELAYS_MS) {
        await tryAgain();
        expect(await saved()).toMatchObject({ status: "deferred_issue_execution", error: "task_backlog" });
        await later(wait + 1);
      }
      await tryAgain();
      expect(await saved()).toMatchObject({ status: "skipped", error: "retry_exhausted:task_backlog", runId: null });
    };
    const joined = async () => (await requests()).filter(wake => wake.payload?.coalescedIntoWakeupRequestId === messageId);
    /** The task leaves Backlog. The agent is busy elsewhere, so what starts for the task stays in the line. */
    const toTodo = async () => {
      await h.db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } }).where(eq(agents.id, agentId));
      await h.db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", startedAt: new Date() });
      await h.db.update(issues).set({ status: "todo" }).where(eq(issues.id, issueId));
      await tryAgain();
      return (await h.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.status, "queued"))))
        .map(started => started.contextSnapshot?.wakeCommentIds);
    };
    /** A person removes a message on the task's page: from its history, or from the queue. */
    const remove = async (text: string, from: "comments" | "queued-comments") => {
      const board = express(); board.use(express.json());
      board.use((req, _res, next) => { req.actor = boardActor(companyId); next(); });
      board.use("/api", issueRoutes(h.db, h.createStorageService().storage)); board.use(errorHandler);
      const comment = (await h.readIssueCommentsByIssueId(issueId)).find(row => row.body.includes(text))!;
      const { revision } = (await request(board).get(`/api/issues/${issueId}/queued-comments`)).body;
      const removed = await request(board).delete(`/api/issues/${issueId}/${from}/${comment.id}`)
        .send(from === "comments" ? {} : { queueId: messageId, revision });
      expect(removed.status, removed.text).toBe(200);
    };
    return { say, joined, remove, companyId, toTodo, publish, shown, edited, later, toBacklog, wholeSchedule };
  }

  it.each(["had shown it as queued", "never showed it as queued"])("tells its writer once that it was not started: the chat %s", async before => {
    const m = await waitingMessage();
    if (before === "had shown it as queued") {
      await m.publish();
      expect(m.shown()).toEqual(["Your follow-up is queued."]);
    }
    await m.toBacklog();
    await m.wholeSchedule();
    await m.publish();
    expect(m.shown().filter(text => text === NOT_STARTED)).toHaveLength(1);
    await m.publish();
    expect(m.shown().filter(text => text === NOT_STARTED)).toHaveLength(1);
  }, 120_000);

  it("says nothing about a message that was already older than a day at its first try", async () => {
    const m = await waitingMessage();
    await m.toBacklog();
    await m.later(25 * HOUR);
    await m.wholeSchedule();
    await m.publish();
    expect(m.shown()).toEqual([]);
  }, 120_000);

  it("tells its writer once when a second message of theirs had joined it", async () => {
    const m = await waitingMessage();
    await m.say("700.3", "and the April ones");
    expect(await m.joined()).toHaveLength(1);
    await m.toBacklog();
    await m.wholeSchedule();
    await m.publish();
    await m.publish();
    expect(m.shown().filter(text => text === NOT_STARTED)).toHaveLength(1);
    expect(await m.toTodo()).toEqual([]);
  }, 120_000);

  it.each(["an issue", "a pull request"] as const)("tells the person who mentioned the agent on %s once, although GitHub shows no answer yet", async on => {
    const m = await waitingMention(on);
    await m.settle();
    expect(m.written()).toEqual([]);
    await m.toBacklog();
    await m.wholeSchedule();
    await m.settle();
    expect(m.written()).toEqual([NOT_STARTED]);
    await m.settle();
    expect(m.written()).toEqual([NOT_STARTED]);
  }, 120_000);

  it("turns the queue notice of a removed message into the notice for the one that had joined it", async () => {
    const m = await waitingMessage();
    await m.publish();
    expect(m.shown()).toEqual(["Your follow-up is queued."]);
    await m.say("700.3", "and the April ones");
    await m.remove("March figures", "queued-comments");
    await m.toBacklog();
    await m.wholeSchedule();
    await m.publish();
    await m.publish();
    expect(m.shown()).toEqual(["Your follow-up is queued.", NOT_STARTED]);
    expect(m.edited()).toEqual([NOT_STARTED]);
  }, 120_000);

  it("finds the message that had joined a removed one after a restart", async () => {
    const m = await waitingMessage();
    await m.say("700.3", "and the April ones");
    await m.toBacklog();
    await m.wholeSchedule();
    await m.remove("March figures", "comments");
    await m.publish();
    await m.publish();
    expect(m.shown()).toEqual([NOT_STARTED]);
  }, 120_000);

  it("sends a new message when the queue notice no longer stands in the chat", async () => {
    const m = await waitingMessage();
    await m.publish();
    await h.db.delete(chatMessageLinks).where(and(eq(chatMessageLinks.companyId, m.companyId), eq(chatMessageLinks.direction, "outbound")));
    await m.toBacklog();
    await m.wholeSchedule();
    await m.publish();
    expect(m.shown()).toEqual(["Your follow-up is queued.", NOT_STARTED]);
    expect(m.edited()).toEqual([]);
  }, 120_000);

  it.each([["an issue", "none"], ["a pull request", "none"], ["an issue", "first"], ["a pull request", "first"], ["an issue", "second"],
    ["a pull request", "second"], ["an issue", "both"], ["a pull request", "both"]] as const)(
    "tells the writer of two mentions on %s once, or not at all if both were removed: removed %s", async (on, removed) => {
    const m = await waitingMention(on);
    await m.say("700.3", "and the April ones");
    expect(await m.joined()).toHaveLength(1);
    await m.toBacklog();
    await m.wholeSchedule();
    if (removed === "first" || removed === "both") await m.remove("March figures", "comments");
    if (removed === "second" || removed === "both") await m.remove("April ones", "comments");
    for (let pass = 0; pass < 3; pass += 1) await m.settle();
    expect(m.written()).toEqual(removed === "both" ? [] : [NOT_STARTED]);
  }, 120_000);

  it.each(["an issue", "a pull request"] as const)("tells the writer of a mention on %s that had joined one which was discarded from the queue", async on => {
    const m = await waitingMention(on);
    await m.say("700.3", "and the April ones");
    await m.remove("March figures", "queued-comments");
    await m.toBacklog();
    await m.wholeSchedule();
    for (let pass = 0; pass < 3; pass += 1) await m.settle();
    expect(m.written()).toEqual([NOT_STARTED]);
  }, 120_000);

  it.each(["the push came first", "the mention came first"])("tells the person whose mention waited together with an automatic review: %s", async order => {
    const m = await waitingMention("a pull request", order === "the push came first" ? "a push first" : undefined);
    if (order === "the push came first") await m.say("700.3", "please look at the figures");
    else await m.push();
    expect(await m.joined()).toHaveLength(1);
    await m.toBacklog();
    await m.wholeSchedule();
    for (let pass = 0; pass < 3; pass += 1) await m.settle();
    expect(m.written()).toEqual([NOT_STARTED]);
  }, 120_000);

  it("leaves a published review from before the final mark as it is", async () => {
    const m = await waitingMention("a pull request");
    m.oldReview();
    await m.toBacklog();
    await m.wholeSchedule();
    for (let pass = 0; pass < 3; pass += 1) await m.settle();
    expect(m.written()).toEqual(["Two findings."]);
  }, 120_000);

  it("tells its writer once when two servers look at the same time", async () => {
    const m = await waitingMessage();
    await m.toBacklog();
    await m.wholeSchedule();
    const second = h.createService();
    await Promise.all([m.publish(), m.publish(second.service)]);
    await Promise.all([m.publish(), m.publish(second.service)]);
    expect([...m.shown(), ...m.shown(second.runtime)].filter(text => text === NOT_STARTED)).toHaveLength(1);
  }, 120_000);
});
