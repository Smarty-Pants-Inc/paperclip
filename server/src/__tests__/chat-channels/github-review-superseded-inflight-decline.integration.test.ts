import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { describe, expect, it, onTestFinished, vi } from "vitest";
import {
  agents,
  agentWakeupRequests,
  chatActions,
  chatDeliveries,
  companies,
  heartbeatRuns,
  issues,
} from "@paperclipai/db";
import { githubChatReviewService } from "../../services/chat-github-reviews.js";
import { githubAutomaticReviewEvent } from "../../services/chat-github-events.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { registerServerAdapter, unregisterServerAdapter } from "../../adapters/index.js";
import { describeEmbeddedPostgres } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

describeEmbeddedPostgres("chat channels: github review superseded stop undo", () => {
  const h = createChatChannelHarness();
  const gh = createGitHubHarness(h);
  const rev = createGitHubReviewHarness(h, gh);
  const { toolReplyFixture } = rev;

  it.each(["skipped", "failed"] as const)(
    "restarts the stopped review when the in-flight replacement wake later settles declared %s",
    async declinedStatus => {
      const f = await toolReplyFixture("github:paperclipai/paperclip:418");
      const [delivery] = await db().select().from(chatDeliveries).where(eq(chatDeliveries.endpointId, f.endpoint.id));
      const currentHead = "f".repeat(40);
      const context = githubAutomaticReviewEvent({ action: "opened", repository: { id: 97531, full_name: "paperclipai/paperclip" },
        sender: { id: 42, login: "octocat" }, pull_request: { number: 418, title: "Review", body: "", draft: false,
          base: { sha: "a".repeat(40), ref: "master" }, head: { sha: "e".repeat(40) }, user: { id: 42, login: "octocat" }, labels: [] } },
      randomUUID())!;
      await db().update(chatDeliveries).set({ normalizedEvent: { ...delivery.normalizedEvent, githubAutomatic: { context } } })
        .where(eq(chatDeliveries.id, delivery.id));
      const heartbeat = heartbeatService(db());
      const adapterType = `github-review-superseded-undo-test-${randomUUID()}`;
      const execute = vi.fn(async () => ({
        exitCode: 0, signal: null, timedOut: false, errorMessage: null, summary: "Checked the replacement head",
      }));
      registerServerAdapter({ type: adapterType, supportsLocalAgentJwt: false, execute,
        testEnvironment: async () => ({ adapterType, status: "pass", checks: [], testedAt: new Date().toISOString() }) });
      vi.stubEnv("PAPERCLIP_API_URL", "https://paperclip.example.test");
      onTestFinished(async () => {
        await heartbeat.drainActiveRunExecutions();
        unregisterServerAdapter(adapterType);
        vi.unstubAllEnvs();
      });
      await db().update(companies).set({ defaultResponsibleUserId: "owner-user" }).where(eq(companies.id, f.companyId));
      await db().update(agents).set({ adapterType, runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } })
        .where(eq(agents.id, f.assignedAgentId));
      await db().update(heartbeatRuns).set({ runtimeMode: "legacy", startedAt: new Date(), resultJson: null })
        .where(eq(heartbeatRuns.id, f.run.id));
      await db().update(issues).set({ status: "in_progress", executionRunId: f.run.id,
        executionAgentNameKey: "maya", executionLockedAt: new Date() }).where(eq(issues.id, f.session.issueId));
      let releaseWake!: () => void;
      const holdWake = new Promise<void>(resolve => { releaseWake = resolve; });
      let markWakeQueued!: () => void;
      const wakeQueued = new Promise<void>(resolve => { markWakeQueued = resolve; });
      f.wakeup.mockImplementation(async (agentId, options) => {
        const result = await heartbeat.wakeup(agentId, { ...options, allowRunCoalescing: false });
        if (options?.durableChatRequest) {
          markWakeQueued();
          await holdWake;
        }
        return result;
      });
      const pull = { number: 418, title: "Review", body: "", state: "open", draft: false,
        base: { sha: "a".repeat(40), ref: "master" }, head: { sha: currentHead }, user: { id: 42, login: "octocat" }, labels: [] };
      f.setSupplementalProviderFetch(async input => String(input).endsWith("/pulls/418")
        ? Response.json(pull)
        : undefined);
      const request = gh.signedGitHubWebhookRequest({ event: "pull_request", delivery: randomUUID(), webhookSecret: f.webhookSecret,
        payload: { action: "synchronize", installation: { id: 2468 },
          repository: { id: 97531, full_name: "paperclipai/paperclip", name: "paperclip", owner: { id: 1357, login: "paperclipai" } },
          sender: { id: 42, login: "octocat" }, pull_request: pull } });
      let handling: Promise<unknown> | null = null;
      let wakeId = "";
      try {
        handling = f.service.handleWebhook(f.endpoint.publicId, "github", request);
        await wakeQueued;
        const [wake] = await db().select().from(agentWakeupRequests).where(and(
          eq(agentWakeupRequests.agentId, f.assignedAgentId),
          eq(agentWakeupRequests.status, "deferred_issue_execution"),
        ));
        wakeId = wake!.id;
        expect(wake).toMatchObject({ status: "deferred_issue_execution", runId: null });
        const stopSupersededRun = vi.fn((runId: string) => heartbeat.cancelRun(runId, "Replacement review queued", {
          expectedStatus: "running", errorCode: "github_review_superseded", suppressImmediateRecovery: true,
        }));
        const error = await githubChatReviewService(db(), f.providerFetch, stopSupersededRun)
          .execute(f.session, "read_pull_request", { section: "metadata" })
          .then(() => null, (caught: unknown) => caught as { message: string; details?: Record<string, unknown> });
        expect(error?.details).toMatchObject({ reasonCode: "github_review_superseded", newerReviewQueued: true });
        expect(stopSupersededRun).toHaveBeenCalledExactlyOnceWith(f.run.id);
        expect((await db().select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.run.id)))[0])
          .toMatchObject({ status: "cancelled", errorCode: "github_review_superseded" });
        await db().update(agentWakeupRequests).set({ status: declinedStatus, error: "test: replacement declined" })
          .where(eq(agentWakeupRequests.id, wakeId));
      } finally {
        releaseWake();
        await handling?.catch(() => undefined);
      }
      await expect.poll(async () => (await db().select({ status: chatActions.status }).from(chatActions)
        .where(eq(chatActions.id, wakeId)))[0]?.status, { timeout: 15_000 }).toBe("failed");
      await expect.poll(async () => (await db().select().from(heartbeatRuns)
        .where(eq(heartbeatRuns.agentId, f.assignedAgentId))).filter(run => run.id !== f.run.id).length,
      { timeout: 15_000 }).toBeGreaterThan(0);
      const restarted = (await db().select().from(heartbeatRuns)
        .where(eq(heartbeatRuns.agentId, f.assignedAgentId))).filter(run => run.id !== f.run.id);
      expect(restarted.some(run => {
        const snapshot = run.contextSnapshot as Record<string, unknown> | null;
        return snapshot?.source === "chat:github" && snapshot?.issueId === f.session.issueId && snapshot?.wakeCommentId;
      })).toBe(true);
      const [issue] = await db().select().from(issues).where(eq(issues.id, f.session.issueId));
      expect(issue?.status).not.toBe("blocked");
    },
    60_000,
  );

  function db() { return h.db; }
});
