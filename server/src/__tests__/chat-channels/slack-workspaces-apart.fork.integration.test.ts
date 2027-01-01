import { createHmac, randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeAll, expect, it, vi } from "vitest";
import { agentWakeupRequests, chatEndpoints, chatExternalPrincipals, chatIdentityLinks, heartbeatRuns, issues } from "@paperclipai/db";
import { chatWebhookBodyParser } from "../../middleware/chat-webhook-body.js";
import { errorHandler } from "../../middleware/index.js";
import { chatWebhookRoutes } from "../../routes/chat-channels.js";
import { enqueueChatRunMilestones } from "../../services/chat-run-publications.js";
import { createChatRuntime } from "../../services/chat-runtime.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { createChatChannelHarness } from "./harness.js";
import { type TestDb, describeEmbeddedPostgres, fakeSlackFetch } from "./providers.js";

type SlackClient = { _client: { axios: { defaults: { adapter: unknown } } } };
let posted = 0;
/** Slack's web API, as its own client library reaches it. */
async function slackWebApi(config: { url: string; baseURL: string; data?: unknown }) {
  const path = new URL(config.url, config.baseURL).pathname;
  const data = path.endsWith("/users.info") ? { ok: true, user: { id: "UPERSON", name: "person", is_bot: false, profile: { display_name: "Person" } } }
    : path.endsWith("/conversations.info") ? { ok: true, channel: { id: "CTEST", name: "fixture" } }
    : path.endsWith("/chat.postMessage") ? { ok: true, channel: "CTEST", ts: `1788799999.${String(++posted).padStart(6, "0")}` }
    : path.endsWith("/chat.update") ? { ok: true, channel: "CTEST", ts: new URLSearchParams(String(config.data)).get("ts") } : { ok: true };
  return { data, status: 200, statusText: "OK", headers: {}, config, request: { path } };
}

// Two companies, each with its own Slack workspace, on one server. Slack's signed events go in over HTTP and through the
// real endpoint runtime; only Slack's own web API is a stand-in.
describeEmbeddedPostgres("two Slack workspaces on one server", () => {
  const h = createChatChannelHarness();
  const statuses: { method: string; body: Record<string, unknown> }[] = [];
  const closers: (() => Promise<unknown>)[] = [];
  let db!: TestDb;
  beforeAll(() => { db = h.db; });
  afterEach(async () => {
    for (const close of closers.splice(0)) await close();
    statuses.length = 0;
  });

  const slackFor = (team: string): typeof globalThis.fetch => {
    const answer = fakeSlackFetch();
    return (async (input: string | URL | Request, init?: RequestInit) => {
      const url = String(input);
      if (url.endsWith(".setStatus")) statuses.push({ method: url.split("/").at(-1)!, body: JSON.parse(String(init?.body)) });
      const response = await answer(input, init);
      return new Response((await response.text()).replaceAll("T-PAPERCLIP", team), response);
    }) as typeof globalThis.fetch;
  };

  async function workspace(team: string, channel: string) {
    const fixture = await h.seedCompany();
    const { endpoint, service: setup } = await h.configuredSlackEndpoint(fixture, { fetch: slackFor(team) });
    await setup.shutdown();
    await db.update(chatEndpoints).set({ status: "active" }).where(eq(chatEndpoints.id, endpoint.id));
    const [principal] = await db.insert(chatExternalPrincipals)
      .values({ companyId: fixture.companyId, provider: "slack", providerAccountId: team, externalId: "UPERSON" }).returning();
    await db.insert(chatIdentityLinks).values({ companyId: fixture.companyId, endpointId: endpoint.id, principalId: principal!.id,
      paperclipUserId: "owner-user", status: "linked", confirmedAt: new Date() });
    const [{ bot }] = await db.select({ bot: chatEndpoints.botExternalId }).from(chatEndpoints).where(eq(chatEndpoints.id, endpoint.id)) as [{ bot: string }];
    return { ...fixture, endpoint, team, channel, bot };
  }
  type Workspace = Awaited<ReturnType<typeof workspace>>;

  function server() {
    const runtime = createChatRuntime();
    const replace = runtime.replaceEndpoint.bind(runtime);
    vi.spyOn(runtime, "replaceEndpoint").mockImplementation(async (input) => {
      if (input.providerConfig.provider !== "slack") throw new Error("Not a Slack endpoint");
      const live = await replace({ ...input, logger: "silent", providerConfig: { ...input.providerConfig,
        credentials: { ...input.providerConfig.credentials, apiUrl: "http://127.0.0.1:1/api/" } } });
      (live.getProviderAdapter() as unknown as SlackClient)._client.axios.defaults.adapter = slackWebApi;
      return live;
    });
    const heartbeat = heartbeatService(db);
    const { service, wakeup } = h.createService(runtime as never, slackFor("T-PAPERCLIP"), {
      cancelRun: (runId, reason, options) => heartbeat.cancelRun(runId, reason, options as never) });
    closers.push(() => service.shutdown());
    const app = express();
    app.use("/api/chat-webhooks", chatWebhookBodyParser);
    app.use(chatWebhookRoutes(service));
    app.use(errorHandler);
    const post = (to: Workspace, event: Record<string, unknown>, team = to.team) => {
      const body = JSON.stringify({ type: "event_callback", team_id: team, api_app_id: "ATEST", event_id: `Ev${randomUUID().replaceAll("-", "")}`,
        event_time: Math.floor(Date.now() / 1000), event });
      const timestamp = String(Math.floor(Date.now() / 1000));
      return request(app).post(`/api/chat-webhooks/${to.endpoint.publicId}/slack`)
        .set({ "content-type": "application/json", "x-slack-request-timestamp": timestamp,
          "x-slack-signature": `v0=${createHmac("sha256", "test-signing-secret").update(`v0:${timestamp}:${body}`).digest("hex")}` })
        .send(body);
    };
    const say = (to: Workspace, text: string, ts: string) => post(to, { type: "app_mention", user: "UPERSON", channel: to.channel, team: to.team,
      text: `<@${to.bot}> ${text}`, ts, event_ts: ts });
    const stop = (to: Workspace, thread: string, team = to.team) => post(to, { type: "agent_session_stopped", channel: to.channel, user: "UPERSON",
      thread_ts: thread, event_ts: `${Math.floor(Date.now() / 1000)}.000100`, streaming_message_ts: [] }, team);
    /** What the message asked the agent to start with. */
    const startOf = (at: Workspace) => wakeup.mock.calls.find(([agentId]) => agentId === at.assignedAgentId)?.[1].contextSnapshot;
    return { service, say, stop, startOf };
  }

  /** The task behind one thread, with the agent at work on it. */
  async function working(at: Workspace, thread: string, startOf: ReturnType<typeof server>["startOf"]) {
    const conversation = await vi.waitFor(async () => {
      const row = (await h.readChatConversationsByEndpointId(at.endpoint.id)).find(each => each.externalThreadId === `slack:${at.channel}:${thread}`);
      expect(row?.issueId).toBeTruthy();
      expect(startOf(at)).toBeTruthy();
      return row!;
    }, { timeout: 15_000 });
    const runId = randomUUID(), since = new Date(Date.now() - 60_000);
    await db.insert(heartbeatRuns).values({ id: runId, companyId: at.companyId, agentId: at.assignedAgentId, issueId: conversation.issueId, status: "running",
      createdAt: since, startedAt: since, contextSnapshot: startOf(at) });
    await db.update(agentWakeupRequests).set({ status: "completed", runId, finishedAt: new Date() }).where(eq(agentWakeupRequests.companyId, at.companyId));
    await db.update(issues).set({ status: "in_progress", executionRunId: runId }).where(eq(issues.id, conversation.issueId!));
    return { runId, issueId: conversation.issueId!, status: async () => (await h.readHeartbeatRunsById(runId))[0]!.status };
  }

  it("takes a person's long message whole, and refuses only one beyond a megabyte", async () => {
    const at = await workspace("T-PAPERCLIP", "CLONG");
    const { say } = server();
    const text = `Please read all of this. ${"Every word counts. ".repeat(1_500)}The end.`;
    expect((await say(at, text, "1788790000.000100")).status).toBe(200);
    await vi.waitFor(async () => {
      const saved = await h.readIssueCommentsByCompanyId(at.companyId);
      expect(saved.map(comment => comment.body.includes(text))).toEqual([true]);
    }, { timeout: 15_000 });
    const tooLong = await say(at, "x".repeat(1024 * 1024), "1788790001.000100");
    expect(tooLong.status).toBe(413);
    expect(tooLong.body.details ?? tooLong.body).toMatchObject({ code: "chat_webhook_body_too_large" });
  }, 60_000);

  it("stops only the work of the thread and workspace in which the person pressed Stop", async () => {
    const ours = await workspace("T-PAPERCLIP", "CSAME"), theirs = await workspace("T-OTHER", "CSAME");
    const { service, say, stop, startOf } = server();
    const thread = "1788790000.000100", otherThread = "1788790000.000200";
    await say(ours, "write the report", thread).expect(200);
    await say(theirs, "write the report", thread).expect(200);
    const our = await working(ours, thread, startOf), their = await working(theirs, thread, startOf);

    const publish = async () => {
      await enqueueChatRunMilestones(db);
      await service.processPendingPublications();
      await service.processPendingSlackSessionSyncs();
    };

    // Another workspace's event, though signed for this address, and a Stop in another thread.
    await stop(ours, thread, "T-OTHER").expect(200);
    await stop(ours, otherThread).expect(200);
    await service.processPendingSlackSessionStops();
    await publish();
    expect([await our.status(), await their.status()]).toEqual(["running", "running"]);
    // Slack learns that the agent is at work in each thread, and nothing about the task.
    const atWork = [
      { method: "agents.sessions.setStatus", body: { channel_id: "CSAME", thread_ts: thread, status: "processing" } },
      { method: "assistant.threads.setStatus", body: { channel_id: "CSAME", thread_ts: thread, status: "Maya is working…" } },
    ];
    expect(statuses.splice(0)).toEqual([...atWork, ...atWork]);

    await stop(ours, thread).expect(200);
    await vi.waitFor(async () => { await service.processPendingSlackSessionStops(); expect(await our.status()).toBe("cancelled"); }, { timeout: 15_000 });
    expect(await their.status()).toBe("running");

    await publish();
    const thread_ts = thread, channel_id = "CSAME";
    expect(statuses.splice(0)).toEqual([
      { method: "agents.sessions.setStatus", body: { channel_id, thread_ts, status: "active" } },
      { method: "assistant.threads.setStatus", body: { channel_id, thread_ts, status: "" } },
    ]);
  }, 60_000);
});
