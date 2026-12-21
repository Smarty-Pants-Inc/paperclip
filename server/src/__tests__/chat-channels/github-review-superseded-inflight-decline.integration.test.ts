import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { describe, expect, it, onTestFinished, vi } from "vitest";
import {
  agents,
  agentWakeupRequests,
  chatActions,
  chatDeliveries,
  companies,
  createDb,
  heartbeatRuns,
  issues,
} from "@paperclipai/db";
import { githubChatReviewService } from "../../services/chat-github-reviews.js";
import { githubAutomaticReviewEvent } from "../../services/chat-github-events.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { recordDeferredChatWakeDecline } from "../../services/durable-chat-wakeup.js";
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

  async function startInFlightReplacement() {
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
    let released = false;
    const release = async () => {
      if (released) return;
      released = true;
      releaseWake();
      await handling?.catch(() => undefined);
    };
    onTestFinished(async () => {
      await release();
      await heartbeat.drainActiveRunExecutions();
      unregisterServerAdapter(adapterType);
      vi.unstubAllEnvs();
    });
    handling = f.service.handleWebhook(f.endpoint.publicId, "github", request);
    await wakeQueued;
    const [wake] = await db().select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.agentId, f.assignedAgentId),
      eq(agentWakeupRequests.status, "deferred_issue_execution"),
    ));
    expect(wake).toMatchObject({ status: "deferred_issue_execution", runId: null });
    const wakeId = wake!.id;
    const stopSupersededRun = vi.fn((runId: string) => heartbeat.cancelRun(runId, "Replacement review queued", {
      expectedStatus: "running", errorCode: "github_review_superseded", suppressImmediateRecovery: true,
    }));
    const stopReview = () => githubChatReviewService(db(), f.providerFetch, stopSupersededRun)
      .execute(f.session, "read_pull_request", { section: "metadata" })
      .then(() => null, (caught: unknown) => caught as { message: string; details?: Record<string, unknown> });
    return { f, heartbeat, stopSupersededRun, stopReview, wakeId, release };
  }

  async function replacementRuns(agentId: string, originalRunId: string) {
    return (await db().select().from(heartbeatRuns)
      .where(eq(heartbeatRuns.agentId, agentId))).filter(run => run.id !== originalRunId);
  }

  async function undoWakeRequests(agentId: string, runId: string) {
    return db().select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.agentId, agentId),
      eq(agentWakeupRequests.idempotencyKey, `superseded-review-undo:${runId}`),
    ));
  }

  it.each(["skipped", "failed"] as const)(
    "restarts the stopped review when the in-flight replacement wake later settles declared %s",
    async declinedStatus => {
      const setup = await startInFlightReplacement();
      try {
        const error = await setup.stopReview();
        expect(error?.details).toMatchObject({ reasonCode: "github_review_superseded", newerReviewQueued: true });
        expect(setup.stopSupersededRun).toHaveBeenCalledExactlyOnceWith(setup.f.run.id);
        expect((await db().select().from(heartbeatRuns).where(eq(heartbeatRuns.id, setup.f.run.id)))[0])
          .toMatchObject({ status: "cancelled", errorCode: "github_review_superseded" });
        await db().update(agentWakeupRequests).set({ status: declinedStatus, error: "test: replacement declined" })
          .where(eq(agentWakeupRequests.id, setup.wakeId));
      } finally {
        await setup.release();
      }
      await expect.poll(async () => (await db().select({ status: chatActions.status }).from(chatActions)
        .where(eq(chatActions.id, setup.wakeId)))[0]?.status, { timeout: 15_000 }).toBe("failed");
      await expect.poll(async () => (await replacementRuns(setup.f.assignedAgentId, setup.f.run.id)).length,
      { timeout: 15_000 }).toBeGreaterThan(0);
      const restarted = await replacementRuns(setup.f.assignedAgentId, setup.f.run.id);
      expect(restarted.some(run => {
        const snapshot = run.contextSnapshot as Record<string, unknown> | null;
        return snapshot?.source === "chat:github" && snapshot?.issueId === setup.f.session.issueId && snapshot?.wakeCommentId;
      })).toBe(true);
      const [issue] = await db().select().from(issues).where(eq(issues.id, setup.f.session.issueId));
      expect(issue?.status).not.toBe("blocked");
    },
    60_000,
  );

  it("retries the undo on a later durable pass when the undoer throws at settlement", async () => {
    const setup = await startInFlightReplacement();
    const suffix = randomUUID().replaceAll("-", "");
    const triggerName = `reject_superseded_undo_${suffix}`;
    const functionName = `reject_superseded_undo_fn_${suffix}`;
    try {
      const error = await setup.stopReview();
      expect(error?.details).toMatchObject({ reasonCode: "github_review_superseded", newerReviewQueued: true });
      expect(setup.stopSupersededRun).toHaveBeenCalledExactlyOnceWith(setup.f.run.id);
      await db().execute(sql.raw(`CREATE FUNCTION ${functionName}() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
          IF NEW.evidence->'automaticRecovery'->>'reason' = 'superseded_review_stop_undone' THEN
            RAISE EXCEPTION 'injected superseded review undo failure';
          END IF;
          RETURN NEW;
        END $$`));
      await db().execute(sql.raw(`CREATE TRIGGER ${triggerName} BEFORE UPDATE ON issue_recovery_actions
        FOR EACH ROW EXECUTE FUNCTION ${functionName}()`));
      await db().update(agentWakeupRequests).set({ status: "failed", error: "test: replacement declined" })
        .where(eq(agentWakeupRequests.id, setup.wakeId));
      await setup.release();
      await expect.poll(async () => (await db().select({ status: chatActions.status }).from(chatActions)
        .where(eq(chatActions.id, setup.wakeId)))[0]?.status, { timeout: 15_000 }).toBe("failed");
      const [afterFailure] = await db().select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, setup.wakeId));
      expect(afterFailure?.payload).toHaveProperty("supersededReviewStoppedRunId", setup.f.run.id);
      expect(await replacementRuns(setup.f.assignedAgentId, setup.f.run.id)).toHaveLength(0);
    } finally {
      await db().execute(sql.raw(`DROP TRIGGER IF EXISTS ${triggerName} ON issue_recovery_actions`));
      await db().execute(sql.raw(`DROP FUNCTION IF EXISTS ${functionName}()`));
      await setup.release();
    }
    await setup.heartbeat.resumeDeferredExecutionReceipts({ companyId: setup.f.companyId });
    await expect.poll(async () => (await replacementRuns(setup.f.assignedAgentId, setup.f.run.id)).length,
      { timeout: 15_000 }).toBe(1);
    expect(await undoWakeRequests(setup.f.assignedAgentId, setup.f.run.id)).toHaveLength(1);
    await setup.heartbeat.resumeDeferredExecutionReceipts({ companyId: setup.f.companyId });
    expect(await replacementRuns(setup.f.assignedAgentId, setup.f.run.id)).toHaveLength(1);
    expect(await undoWakeRequests(setup.f.assignedAgentId, setup.f.run.id)).toHaveLength(1);
    const [cleared] = await db().select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, setup.wakeId));
    expect(cleared?.payload).not.toHaveProperty("supersededReviewStoppedRunId");
  }, 60_000);

  it("retries the undo on a later durable pass when no undoer was registered at settlement", async () => {
    const setup = await startInFlightReplacement();
    const settlementDb = createDb(h.connectionString, { maxConnections: 2 });
    onTestFinished(async () => { await settlementDb.$client.end(); });
    try {
      const error = await setup.stopReview();
      expect(error?.details).toMatchObject({ reasonCode: "github_review_superseded", newerReviewQueued: true });
      expect(setup.stopSupersededRun).toHaveBeenCalledExactlyOnceWith(setup.f.run.id);
      // This connection has no registered chat owner or undoer, like the
      // durable deferred-wake drain settling after a process replacement.
      const declined = await recordDeferredChatWakeDecline(settlementDb, {
        companyId: setup.f.companyId, issueId: setup.f.session.issueId, requestId: setup.wakeId,
      }, { settle: "task_missing" });
      expect(declined).toMatchObject({ outcome: "settled", reason: "task_missing" });
      const [afterFailure] = await db().select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, setup.wakeId));
      expect(afterFailure?.payload).toHaveProperty("supersededReviewStoppedRunId", setup.f.run.id);
      expect(await replacementRuns(setup.f.assignedAgentId, setup.f.run.id)).toHaveLength(0);
      await setup.heartbeat.resumeDeferredExecutionReceipts({ companyId: setup.f.companyId });
      await expect.poll(async () => (await replacementRuns(setup.f.assignedAgentId, setup.f.run.id)).length,
        { timeout: 15_000 }).toBe(1);
      expect(await undoWakeRequests(setup.f.assignedAgentId, setup.f.run.id)).toHaveLength(1);
    } finally {
      await setup.release();
    }
    await expect.poll(async () => (await db().select({ status: chatActions.status }).from(chatActions)
      .where(eq(chatActions.id, setup.wakeId)))[0]?.status, { timeout: 15_000 }).toBe("failed");
    expect(await replacementRuns(setup.f.assignedAgentId, setup.f.run.id)).toHaveLength(1);
    expect(await undoWakeRequests(setup.f.assignedAgentId, setup.f.run.id)).toHaveLength(1);
    const [cleared] = await db().select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, setup.wakeId));
    expect(cleared?.payload).not.toHaveProperty("supersededReviewStoppedRunId");
  }, 60_000);

  it("keeps the stop and clears the marker with no undo when the replacement settles processed", async () => {
    const setup = await startInFlightReplacement();
    try {
      const error = await setup.stopReview();
      expect(error?.details).toMatchObject({ reasonCode: "github_review_superseded", newerReviewQueued: true });
      expect(setup.stopSupersededRun).toHaveBeenCalledExactlyOnceWith(setup.f.run.id);
      await setup.release();
    } finally {
      await setup.release();
    }
    await expect.poll(async () => (await db().select({ status: chatActions.status }).from(chatActions)
      .where(eq(chatActions.id, setup.wakeId)))[0]?.status, { timeout: 15_000 }).toBe("processed");
    const [original] = await db().select().from(heartbeatRuns).where(eq(heartbeatRuns.id, setup.f.run.id));
    expect(original).toMatchObject({ status: "cancelled", errorCode: "github_review_superseded" });
    await expect.poll(async () => {
      const [cleared] = await db().select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, setup.wakeId));
      return cleared?.payload;
    }, { timeout: 15_000 }).not.toHaveProperty("supersededReviewStoppedRunId");
    expect(await undoWakeRequests(setup.f.assignedAgentId, setup.f.run.id)).toHaveLength(0);
  }, 60_000);

  function db() { return h.db; }
});
