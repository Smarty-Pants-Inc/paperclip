// Fork: a push can overtake a review before the reviewer gets a slot.
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, ne } from "drizzle-orm";
import { agents, agentWakeupRequests, companies, createDb, environmentLeases, heartbeatRuns, issueApprovals, issueRecoveryActions } from "@paperclipai/db";
import { expect, it, onTestFinished, vi } from "vitest";
import { chatWebhookBodyParser } from "../../middleware/chat-webhook-body.js";
import { chatWebhookRoutes } from "../../routes/chat-channels.js";
import { chatChannelService } from "../../services/chat-channels.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { describeEmbeddedPostgres } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

describeEmbeddedPostgres("queued automatic review", () => {
  const h = createChatChannelHarness();
  const github = createGitHubHarness(h);
  const reviews = createGitHubReviewHarness(h, github);

  it.each(["overtaken", "personal", "same head", "withdrawn", "no matching head", "several pushes", "out of order", "two servers",
    "A to B to A", "A to A to B with A live", "A to B to B"])(
    "starts one review after waiting for capacity: %s", async scenario => {
    const db = h.db;
    // Reuse the GitHub fixture's open pull and finish its earlier manual turn.
    const f = await reviews.publicationRetryFixture();
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.run.id));
    const [seed] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, f.assignedAgentId));
    await db.update(agentWakeupRequests).set({ status: "completed", runId: f.run.id, finishedAt: new Date() }).where(eq(agentWakeupRequests.id, seed.id));
    const previousBotId = process.env.GITHUB_BOT_USER_ID;
    process.env.GITHUB_BOT_USER_ID = "800001";
    onTestFinished(() => {
      if (previousBotId === undefined) delete process.env.GITHUB_BOT_USER_ID;
      else process.env.GITHUB_BOT_USER_ID = previousBotId;
    });
    const { companyId, assignedAgentId: agentId } = f;
    await Promise.all([...h.fixtureServices].map(service => service.shutdown()));
    await db.update(companies).set({ defaultResponsibleUserId: "owner-user" }).where(eq(companies.id, companyId));
    await db.update(agents).set({ runtimeConfig: { heartbeat: { chatDelivery: "queue", wakeOnDemand: true, maxConcurrentRuns: 1 } } })
      .where(eq(agents.id, agentId));
    const [busy] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", startedAt: new Date() }).returning();
    const starts: string[] = [];
    const reviewed: unknown[] = [];
    const cardsAtStart: string[] = [];
    // Observe the committed claim. Stop here, before allocating an environment.
    const observe = async (id: string) => {
      const [run] = await h.readHeartbeatRunsById(id);
      if (run.status === "running" && run.startedAt) starts.push(run.wakeupRequestId!);
      const cards = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.companyId, companyId));
      cardsAtStart.push(...cards.map(card => card.cause));
      try {
        if (run.wakeupRequestId === next.id || (keepOriginal && run.wakeupRequestId === first.id) ||
            (repeatMiddle && run.wakeupRequestId === middle?.id)) {
          reviewed.push(await f.service.execute({ companyId, agentId, issueId: f.conversation.issueId!, runId: id },
            "begin_review", { reviewedCommit: f.head }));
        }
      } finally {
        await heartbeat.cancelRun(id, "End test after claim", {
          resultJson: { cancelledByActorType: "user", cancelledByUserId: "owner-user" },
        });
      }
    };
    const heartbeat = heartbeatService(db, { beforeRunAttempt: observe });
    const chat = chatChannelService(db, { heartbeat, fetch: f.providerFetch, publicBaseUrl: "https://paperclip.example.test" });
    onTestFinished(async () => { await heartbeat.drainActiveRunExecutions(); await chat.shutdown(); });
    const app = express();
    app.use("/api/chat-webhooks", chatWebhookBodyParser);
    app.use(chatWebhookRoutes(chat));
    const wakes = () => db.select().from(agentWakeupRequests)
      .where(and(eq(agentWakeupRequests.agentId, agentId), ne(agentWakeupRequests.id, seed.id)))
      .orderBy(agentWakeupRequests.requestedAt);
    const push = async (sha: string, count: number) => {
      const personal = scenario === "personal" && count === 1;
      const event = github.signedGitHubWebhookRequest({ event: "pull_request", delivery: randomUUID(), webhookSecret: f.webhookSecret,
        payload: { action: personal ? "opened" : "synchronize", installation: { id: 2468 }, sender: { id: 42, login: "octocat" },
          repository: { id: 97531, full_name: "paperclipai/paperclip", name: "paperclip", owner: { id: 1357, login: "paperclipai" } },
          pull_request: { number: 418, title: "Review", body: personal ? `@${f.endpoint.botUsername} please review` : "", state: "open", draft: false,
            base: { sha: "a".repeat(40), ref: "master" }, head: { sha }, user: { id: 42, login: "octocat", type: "User" }, labels: [] } } });
      await request(app).post(`/api/chat-webhooks/${f.endpoint.publicId}/github`)
        .set(Object.fromEntries(event.headers)).send(await event.text()).expect(202);
      await expect.poll(wakes, { timeout: 10_000 }).toHaveLength(count);
      const wake = (await wakes())[count - 1]!;
      await expect.poll(async () => (await h.readChatActionsById(wake.id))[0]?.status, { timeout: 10_000 }).toBe("processed");
      return wake;
    };
    const keepOriginal = scenario === "A to B to A" || scenario === "A to A to B with A live";
    const repeatMiddle = scenario === "A to A to B with A live" || scenario === "A to B to B";
    const first = await push(scenario === "same head" || keepOriginal ? f.head : "e".repeat(40), 1);
    const several = scenario === "several pushes" || keepOriginal || repeatMiddle;
    const middle = several ? await push(repeatMiddle ? f.head : "d".repeat(40), 2) : null;
    const next = await push(scenario === "no matching head" || scenario === "A to A to B with A live" ? "c".repeat(40) : f.head, several ? 3 : 2);
    if (scenario === "out of order") await push("c".repeat(40), 3);
    if (scenario === "withdrawn") await db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: new Date() })
      .where(eq(agentWakeupRequests.id, next.id));
    expect(first).toMatchObject({ status: "queued", runId: expect.any(String) });
    expect(next).toMatchObject({ status: "deferred_issue_execution", runId: null });
    const [before] = await h.readHeartbeatRunsById(first.runId!);
    expect(before).toMatchObject({ status: "queued", startedAt: null });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy.id));
    const servers = [heartbeat];
    if (scenario === "two servers") {
      // The dispatch map is process-local. Load a second server module graph
      // and use another PostgreSQL pool so only the database serializes claims.
      vi.resetModules();
      const peer = await import("../../services/heartbeat.js");
      const channels = await import("../../services/chat-channels.js");
      const database = createDb(h.connectionString);
      const worker = peer.heartbeatService(database, { beforeRunAttempt: observe });
      const inbound = channels.chatChannelService(database, { heartbeat: worker, fetch: f.providerFetch });
      onTestFinished(async () => {
        await worker.drainActiveRunExecutions();
        await inbound.shutdown();
        await database.$client.end();
      });
      servers.push(worker);
    }
    await Promise.all(servers.map(server => server.resumeQueuedRunsForAgent(companyId, agentId)));
    await Promise.all(servers.map(server => server.drainActiveRunExecutions()));
    if (keepOriginal || repeatMiddle) {
      // Deferred receipts can be picked up after the first review ends.
      for (const requestId of [first.id, middle!.id, next.id]) {
        await heartbeat.resumeDeferredExecutionReceipts({ companyId, requestId });
        await heartbeat.resumeQueuedRunsForAgent(companyId, agentId);
        await heartbeat.drainActiveRunExecutions();
      }
      if (keepOriginal) {
        expect.soft(starts).toEqual([first.id]);
        expect.soft(reviewed).toMatchObject([{ reviewedCommit: f.head, state: "running" }]);
        expect((await wakes()).slice(1)).toMatchObject([middle!, next].map(({ id }) => ({ id, status: "skipped", runId: null })));
        return;
      }
    }
    const claimed = starts.map(id => id === first.id ? "first" : id === next.id ? "next" : "other");
    if (["withdrawn", "personal", "same head", "no matching head"].includes(scenario)) {
      expect(claimed[0]).toBe("first");
      if (scenario === "personal") {
        const [manual] = await h.readChatActionsById(first.id);
        const [delivery] = await h.readChatDeliveriesById(manual.deliveryId!);
        expect(delivery.normalizedEvent.githubManual).toBeTruthy();
      }
      if (scenario === "same head") {
        expect(claimed).toEqual(["first"]);
        expect((await wakes())[1]).toMatchObject({ status: "skipped", runId: null });
      }
      return;
    }
    expect(claimed).toEqual(["next"]);
    const runs = (await h.readHeartbeatRunsByCompanyId(companyId)).filter(run => run.wakeupRequestId === next.id);
    expect(runs).toHaveLength(1);
    expect(runs[0].startedAt).not.toBeNull();
    expect(await h.readHeartbeatRunsById(first.runId!)).toMatchObject([{
      status: "cancelled", startedAt: null, errorCode: "github_review_superseded",
    }]);
    expect((await wakes())[0]).toMatchObject({ status: "skipped", error: "github_review_superseded" });
    expect(cardsAtStart).toEqual([]);
    expect(reviewed).toMatchObject([{ reviewedCommit: f.head }]);
    expect(await db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, first.runId!))).toEqual([]);
    expect(await db.select().from(issueApprovals).where(eq(issueApprovals.issueId, f.conversation.issueId!))).toEqual([]);
    const [action] = await h.readChatActionsById(first.id);
    const records = await h.readChatGitHubReviewsByEndpointId(f.endpoint.id);
    expect(records.find(row => row.deliveryId === action.deliveryId)).toMatchObject({ state: "superseded" });
  }, 90_000);
});
