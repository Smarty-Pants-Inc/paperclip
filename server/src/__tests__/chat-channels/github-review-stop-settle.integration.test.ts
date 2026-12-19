import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { beforeAll, expect, it, onTestFinished, vi } from "vitest";
import { agents, chatDeliveries, companies, heartbeatRuns, issues, toolInvocations } from "@paperclipai/db";
import { githubAutomaticReviewEvent } from "../../services/chat-github-events.js";
import { githubBotToolsForSession } from "../../services/chat-github-tools.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { createToolGatewayService } from "../../services/tool-gateway.js";
import { registerServerAdapter, unregisterServerAdapter } from "../../adapters/index.js";
import { type TestDb, describeEmbeddedPostgres } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

// An automatic review whose head was superseded stops its own run inside
// begin_review. The stopped run's refused call must not leave a call the
// recovery fence reads as an unconfirmed upstream write: a run linked to it
// must still be able to call begin_review.
describeEmbeddedPostgres("chat channels: github review stops itself inside begin_review", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });
  const gh = createGitHubHarness(h);
  const rev = createGitHubReviewHarness(h, gh);

  it("settles the refused begin_review before the run is stopped, so a linked run is not fenced", async () => {
    const f = await rev.toolReplyFixture("github:paperclipai/paperclip:418");
    const [delivery] = await db.select().from(chatDeliveries).where(eq(chatDeliveries.endpointId, f.endpoint.id));
    const staleHead = "e".repeat(40), currentHead = "f".repeat(40);
    const context = githubAutomaticReviewEvent({ action: "opened", repository: { id: 97531, full_name: "paperclipai/paperclip" },
      sender: { id: 42, login: "octocat" }, pull_request: { number: 418, title: "Review", body: "", draft: false,
        base: { sha: "a".repeat(40), ref: "master" }, head: { sha: staleHead }, user: { id: 42, login: "octocat" }, labels: [] } },
    randomUUID())!;
    await db.update(chatDeliveries).set({ normalizedEvent: { ...delivery.normalizedEvent, githubAutomatic: { context } } })
      .where(eq(chatDeliveries.id, delivery.id));
    const heartbeat = heartbeatService(db);
    const adapterType = `github-review-stop-settle-${randomUUID()}`;
    // The replacement run stays running until the test has used it.
    let release!: () => void;
    const gate = new Promise<void>(resolve => { release = resolve; });
    const execute = vi.fn(async (_input: { runId: string }) => {
      await gate;
      return {
      exitCode: 0, signal: null, timedOut: false, errorMessage: null, summary: "Checked the replacement head" }; });
    registerServerAdapter({ type: adapterType, supportsLocalAgentJwt: false, execute,
      testEnvironment: async () => ({ adapterType, status: "pass", checks: [], testedAt: new Date().toISOString() }) });
    vi.stubEnv("PAPERCLIP_API_URL", "https://paperclip.example.test");
    onTestFinished(async () => {
      release();
      await heartbeat.drainActiveRunExecutions();
      unregisterServerAdapter(adapterType);
      vi.unstubAllEnvs();
      vi.unstubAllGlobals();
    });
    await db.update(companies).set({ defaultResponsibleUserId: "owner-user" }).where(eq(companies.id, f.companyId));
    await db.update(agents).set({ adapterType, runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } })
      .where(eq(agents.id, f.assignedAgentId));
    await db.update(heartbeatRuns).set({ runtimeMode: "legacy", startedAt: new Date(), issueId: f.session.issueId,
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } }).where(eq(heartbeatRuns.id, f.run.id));
    await db.update(issues).set({ status: "in_progress", executionRunId: f.run.id,
      executionAgentNameKey: "maya", executionLockedAt: new Date() }).where(eq(issues.id, f.session.issueId));
    f.wakeup.mockImplementation((agentId, options) => heartbeat.wakeup(agentId, { ...options, allowRunCoalescing: false }));
    // A push to the current head queues an independent wake behind this run.
    const pull = { number: 418, title: "Review", body: "", state: "open", draft: false,
      base: { sha: "a".repeat(40), ref: "master" }, head: { sha: currentHead }, user: { id: 42, login: "octocat" }, labels: [] };
    f.setSupplementalProviderFetch(async input => String(input).endsWith("/pulls/418") ? Response.json(pull) : undefined);
    const request = gh.signedGitHubWebhookRequest({ event: "pull_request", delivery: randomUUID(), webhookSecret: f.webhookSecret,
      payload: { action: "synchronize", installation: { id: 2468 },
        repository: { id: 97531, full_name: "paperclipai/paperclip", name: "paperclip", owner: { id: 1357, login: "paperclipai" } },
        sender: { id: 42, login: "octocat" }, pull_request: pull } });
    expect((await f.service.handleWebhook(f.endpoint.publicId, "github", request)).status).toBe(202);
    await expect.poll(async () => (await db.select().from((await import("@paperclipai/db")).agentWakeupRequests)
      .where(eq((await import("@paperclipai/db")).agentWakeupRequests.agentId, f.assignedAgentId)))
      .some(row => row.status === "deferred_issue_execution"), { timeout: 10_000 }).toBe(true);

    // The gateway is wired as app.ts wires it: the review service stops the calling run.
    vi.stubGlobal("fetch", f.providerFetch);
    const gateway = createToolGatewayService(db, { stopSupersededGitHubReviewRun: runId => heartbeat.cancelRun(runId,
      "A replacement GitHub review is queued for the current head",
      { errorCode: "github_review_superseded", expectedStatus: "running", suppressImmediateRecovery: true }) });
    const tool = (await githubBotToolsForSession(db, f.session)).find(item => item.upstreamToolName === "begin_review")!;
    const beginReview = async (runId: string, reviewedCommit = staleHead) => {
      const session = await gateway.createSession({ companyId: f.companyId, agentId: f.assignedAgentId, runId });
      return gateway.executeTool({ sessionToken: session.token, tool: tool.name, idempotencyKey: randomUUID(),
        parameters: { reviewedCommit } });
    };

    // 1. R calls begin_review on the superseded head: refused, and R is stopped.
    await expect(beginReview(f.run.id)).resolves.toMatchObject({ status: "completed",
      result: { data: { status: "superseded", reasonCode: "github_review_superseded", retryable: false, newerReviewQueued: true } } });
    const [stopped] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.run.id));
    const [invocation] = await db.select().from(toolInvocations).where(and(eq(toolInvocations.runId, f.run.id),
      eq(toolInvocations.toolName, tool.name)));
    expect(stopped).toMatchObject({ status: "cancelled", errorCode: "github_review_superseded" });
    // The refused call must read as settled, not as an unknown or failed write.
    expect(invocation.startedAt === null || !["executing", "failed", "timed_out"].includes(invocation.status)).toBe(true);

    // 2. A run linked to R (retry_of_run_id) calls begin_review: the fence must not refuse it.
    const [linked] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.assignedAgentId,
      issueId: f.session.issueId, status: "running", runtimeMode: "legacy", startedAt: new Date(), retryOfRunId: f.run.id,
      contextSnapshot: f.run.contextSnapshot }).returning();
    const outcome = await beginReview(linked.id).then(() => null, (error: { status?: number; reasonCode?: string }) => error);
    expect(outcome).toBeNull();

    // 3. The old head's submit_review is still refused (a thrown refusal).
    const submit = (await githubBotToolsForSession(db, f.session)).find(item => item.upstreamToolName === "submit_review")!;
    const submitSession = await gateway.createSession({ companyId: f.companyId, agentId: f.assignedAgentId, runId: linked.id });
    await expect(gateway.executeTool({ sessionToken: submitSession.token, tool: submit.name, idempotencyKey: randomUUID(),
      parameters: {} })).rejects.toThrow(/older pull request head/);

    // 4. The independently queued review's run, on the same task, gets its own begin_review on the new head:
    // it runs fresh (no stored refusal handed back) and is not fenced.
    const replacementRun = async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, f.assignedAgentId)))
      .find(run => run.id !== f.run.id && run.id !== linked.id && run.status === "running");
    await expect.poll(replacementRun, { timeout: 30_000 }).toBeTruthy();
    const replacement = (await replacementRun())!;
    const fresh = await beginReview(replacement.id, currentHead).then(
      result => ({ result }), (error: { status?: number; reasonCode?: string; message?: string }) => ({ error }));
    expect("error" in fresh ? fresh.error : null).toBeNull();
    expect(fresh).toMatchObject({ result: { status: "completed" } });
    expect((fresh as { result: { result: { data: { status?: string } } } }).result.result.data.status).not.toBe("superseded");
    const [stillRunning] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, replacement.id));
    expect(stillRunning.status).toBe("running");
  }, 120_000);
});
