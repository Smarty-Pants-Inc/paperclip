// Fork: a push can overtake a review before the reviewer gets a slot.
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { agents, agentWakeupRequests, companies, heartbeatRuns, issueRecoveryActions } from "@paperclipai/db";
import { expect, it, onTestFinished } from "vitest";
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

  it("starts only the newer request when a push overtakes a queued review", async () => {
    const db = h.db;
    const f = await reviews.reviewBotFixture();
    const { companyId, assignedAgentId: agentId } = f;
    await f.service.shutdown();
    await db.update(companies).set({ defaultResponsibleUserId: "owner-user" }).where(eq(companies.id, companyId));
    await db.update(agents).set({ runtimeConfig: { heartbeat: { chatDelivery: "queue", wakeOnDemand: true, maxConcurrentRuns: 1 } } })
      .where(eq(agents.id, agentId));
    const [busy] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", startedAt: new Date() }).returning();
    const starts: string[] = [];
    // Observe the committed claim. Stop here, before allocating an environment.
    const heartbeat = heartbeatService(db, { beforeRunAttempt: async id => {
      const [run] = await h.readHeartbeatRunsById(id);
      if (run.status === "running" && run.startedAt) starts.push(run.wakeupRequestId!);
      await heartbeat.cancelRun(id, "End test after claim", {
        resultJson: { cancelledByActorType: "user", cancelledByUserId: "owner-user" },
      });
    } });
    const chat = chatChannelService(db, { heartbeat, fetch: f.providerFetch, publicBaseUrl: "https://paperclip.example.test" });
    onTestFinished(async () => { await heartbeat.drainActiveRunExecutions(); await chat.shutdown(); });
    const app = express();
    app.use("/api/chat-webhooks", chatWebhookBodyParser);
    app.use(chatWebhookRoutes(chat));
    const wakes = () => db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, agentId))
      .orderBy(agentWakeupRequests.requestedAt);
    const push = async (sha: string, count: number) => {
      const event = github.signedGitHubWebhookRequest({ event: "pull_request", delivery: randomUUID(), webhookSecret: f.webhookSecret,
        payload: { action: "synchronize", installation: { id: 2468 }, sender: { id: 42, login: "octocat" },
          repository: { id: 97531, full_name: "paperclipai/paperclip", name: "paperclip", owner: { id: 1357, login: "paperclipai" } },
          pull_request: { number: 418, title: "Review", body: "", state: "open", draft: false,
            base: { sha: "a".repeat(40), ref: "master" }, head: { sha }, user: { id: 42, login: "octocat", type: "User" }, labels: [] } } });
      await request(app).post(`/api/chat-webhooks/${f.endpoint.publicId}/github`)
        .set(Object.fromEntries(event.headers)).send(await event.text()).expect(202);
      await expect.poll(wakes, { timeout: 10_000 }).toHaveLength(count);
      const wake = (await wakes())[count - 1]!;
      await expect.poll(async () => (await h.readChatActionsById(wake.id))[0]?.status, { timeout: 10_000 }).toBe("processed");
      return wake;
    };
    const first = await push("e".repeat(40), 1);
    const next = await push("f".repeat(40), 2);
    expect(first).toMatchObject({ status: "queued", runId: expect.any(String) });
    expect(next).toMatchObject({ status: "deferred_issue_execution", runId: null });
    const [before] = await h.readHeartbeatRunsById(first.runId!);
    expect(before).toMatchObject({ status: "queued", startedAt: null });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy.id));
    await heartbeat.resumeQueuedRunsForAgent(companyId, agentId);
    await heartbeat.drainActiveRunExecutions();
    expect(starts.map(id => id === first.id ? "first" : id === next.id ? "next" : id)).toEqual(["next"]);
    expect(await h.readHeartbeatRunsById(first.runId!)).toMatchObject([{
      status: "cancelled", startedAt: null, errorCode: "github_review_superseded",
    }]);
    expect((await wakes())[0]).toMatchObject({ status: "skipped", error: "github_review_superseded" });
    expect(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.companyId, companyId))).toEqual([]);
  });
});
