import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { expect, it, onTestFinished, vi } from "vitest";
import { agentInstructionWorkingCopies, agents, chatActions, chatEndpointLeases, chatGitHubReviews, companies, nativeRunFinalizations } from "@paperclipai/db";
import { environmentTaskErrorCodeData, JsonRpcCallError, PluginEnvironmentTaskError } from "@paperclipai/plugin-sdk";
import type { NativeBackendFactoryOptions } from "@paperclipai/paperclip-runner";
import { registerServerAdapter, unregisterServerAdapter } from "../../adapters/index.js";
import { HttpError } from "../../errors.js";
import { AGENT_FILES_CONTRACT } from "../../services/agent-file-store.js";
import { agentInstructionWorkingCopyService } from "../../services/agent-instruction-working-copies.js";
import { prepareWithAgentDirectoryDeferral } from "../../services/heartbeat/agent-directory-busy.js";
import { chatChannelService } from "../../services/chat-channels.js";
import { canRetryGitHubReview } from "../../services/chat-channels/github/review-check-state.js";
import { recoverGitHubSteeredWake } from "../../services/chat-channels/github/inbound-steering.js";
import { registerGitHubReviewProjectionWork } from "../../services/chat-channels/github/review-projection-work.js";
import { settleEndedGitHubReview } from "../../services/chat-channels/github/review-run-settlement.js";
import { githubReviewCheckService } from "../../services/chat-github-checks.js";
import { githubChatReviewService } from "../../services/chat-github-reviews.js";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { instanceSettingsService } from "../../services/instance-settings.js";
import { nativeRunProjectionWork } from "../../services/native-runtime/native-run-projection-work.js";
import { settleOwnableKind } from "../../services/recovery/ownership-invariant-report.js";
import { idleWorkSnapshot } from "../../services/task-admission.js";
import { createNativeSessionBackend } from "../../vendor/paperclip-runner/index.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";
import { createChatChannelHarness } from "./harness.js";
import { describeEmbeddedPostgres } from "./providers.js";

// Use the Runner's test transport across the server rootDir boundary, like native-warm-checkpoint-ownership.
type ProviderTransport = ReturnType<NonNullable<NativeBackendFactoryOptions["codexTransportFactory"]>>;
const { FakeCodexTransport } = await import(new URL(
  "../../../../packages/paperclip-runner/src/drivers/codex/codex-app-server-driver.test-support.ts", import.meta.url,
).href) as { FakeCodexTransport: new () => ProviderTransport & { push(method: string, params: Record<string, unknown>): void } };

describeEmbeddedPostgres("GitHub review check exhaustion during heartbeat retry handoff", () => {
  const h = createChatChannelHarness();
  const gh = createGitHubHarness(h);
  const rev = createGitHubReviewHarness(h, gh);

  // Exercise the real directory lock and deferral conversion before the adapter calls a review
  // tool. No remote files are read: the other controller owns collection of this working copy.
  async function contendForDirectory(session: { companyId: string; agentId: string; runId: string }) {
    const db = h.db;
    const ephemeral = process.env.PAPERCLIP_EPHEMERAL_SERVER;
    const { companyId, agentId, runId } = session;
    await db.insert(agentInstructionWorkingCopies).values({ companyId, agentId, runId, responsibleUserId: "owner-user",
      entryFile: "AGENTS.md", baseHash: "0".repeat(64), localRoot: "local", executionRoot: "remote",
      location: "remote:review", receipt: { schema: AGENT_FILES_CONTRACT } });
    try {
      vi.stubEnv("PAPERCLIP_EPHEMERAL_SERVER", "true");
      await db.transaction(async tx => {
        await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`agent-directory:${companyId}:${agentId}`}, 0))`);
        await prepareWithAgentDirectoryDeferral(() => agentInstructionWorkingCopyService(db).collectStopped(session));
      });
    } finally {
      vi.stubEnv("PAPERCLIP_EPHEMERAL_SERVER", ephemeral);
      await db.delete(agentInstructionWorkingCopies).where(eq(agentInstructionWorkingCopies.runId, runId));
    }
  }

  async function start(firstStatus: 429 | 404 | "claimed" | "directory" | "steer" | "runner_revision_mismatch", failAfterClaim = false,
    healthyCheck = false) {
    const db = h.db;
    const f = await rev.reviewBotFixture();
    // Only use the harness for endpoint configuration. The webhook goes to the real heartbeat.
    await f.service.shutdown();
    vi.stubGlobal("fetch", f.providerFetch);
    const native = firstStatus === "runner_revision_mismatch" || firstStatus === "steer";
    const pull = { number: 418, title: "Review", body: "", state: "open", merged: false, draft: false,
      base: { sha: "a".repeat(40), ref: "master" }, head: { sha: "b".repeat(40) },
      user: { id: 42, login: "octocat", type: "User" }, labels: [] };
    const delivery = randomUUID();
    let release!: () => void;
    const response = new Promise<void>(resolve => { release = resolve; });
    let attempts = 0;
    // As in native-procedure-measurement, script the transport, not the Runner backend's
    // session methods. The driver reaches the RPC boundary before any turn can start.
    class RefusingTransport extends FakeCodexTransport {
      override async request(method: string): Promise<never> {
        expect(method).toBe("initialize");
        attempts++;
        await response;
        throw new JsonRpcCallError({ code: -32002, message: "Runner mismatch",
          data: environmentTaskErrorCodeData(new PluginEnvironmentTaskError("runner_revision_mismatch")) });
      }
    }
    class SteerTransport extends FakeCodexTransport {
      override async request(method: string, params: Record<string, unknown>) {
        if (method === "turn/start") attempts++;
        const result = await super.request(method, params);
        if (method === "thread/start") result.cwd = params.cwd;
        return result;
      }
    }
    const steering = new SteerTransport();
    if (native) {
      const settings = instanceSettingsService(db);
      const { enableNativeRunner } = await settings.getExperimental();
      await settings.updateExperimental({ enableNativeRunner: true });
      onTestFinished(async () => { await settings.updateExperimental({ enableNativeRunner }); });
    }
    // The synchronous backend factory gets the execution, not its randomly assigned Runner id.
    // Observe the real selection write so the driver emits events with the assigned source identity.
    let runnerInstanceId: string | undefined;
    if (firstStatus === "steer") {
      const debug = db.$client.options.debug;
      db.$client.options.debug = (_connection, query, params) => {
        const runner = /"runner_instance_id" = \$(\d+)/.exec(query);
        if (runner && query.startsWith('update "heartbeat_runs"')) runnerInstanceId = String(params[Number(runner[1]) - 1]);
      };
      onTestFinished(() => { db.$client.options.debug = debug; });
    }
    const heartbeat = heartbeatService(db, native ? {
      nativeSessionBackendFactory: execution => createNativeSessionBackend(execution, {
        runnerInstanceId,
        environment: { PAPERCLIP_WORKSPACE_CWD: execution.workspace.cwd ?? undefined },
        codexTransportFactory: () => firstStatus === "steer" ? steering : new RefusingTransport(),
      }),
    } : {});
    const service = chatChannelService(db, { heartbeat, fetch: f.providerFetch, publicBaseUrl: "https://paperclip.example" });
    f.setSupplementalProviderFetch(async input => {
      const url = String(input);
      if (url === "https://api.github.com/user" || url.startsWith("https://api.github.com/users/")) return Response.json({ id: 51, login: f.endpoint.botUsername });
      if (url.endsWith("/pulls/418")) return Response.json(pull);
      if (url.includes("/files?")) return failAfterClaim
        ? Response.json({ message: "Files unavailable" }, { status: 404 })
        : Response.json([{ filename: "math.ts", status: "modified", patch: "@@ -1 +1 @@\n-old\n+new" }]);
      if (url.includes("/check-runs?")) return Response.json({ check_runs: [] });
      if (url.includes("/check-runs")) return Response.json({ id: 419, html_url: "https://github.com/checks/419" });
      return undefined;
    });
    // The local adapter runs the review tools. Hold the first GitHub response until check exhaustion.
    const reviews = githubChatReviewService(db, async (input, init) => {
      if (!native && firstStatus !== "directory" && String(input).endsWith("/pulls/418") && ++attempts === 1) {
        await response;
        if (firstStatus === "claimed") return f.providerFetch(input, init);
        return Response.json({ message: "PR unavailable" }, { status: firstStatus, headers: { "retry-after": "3600" } });
      }
      return f.providerFetch(input, init);
    });
    const adapterType = `github-review-${randomUUID()}`;
    if (!native) registerServerAdapter({ type: adapterType, supportsLocalAgentJwt: false,
      testEnvironment: async () => ({ adapterType, status: "pass", checks: [], testedAt: new Date().toISOString() }),
      async execute({ runId, context }) {
        const session = { companyId: f.companyId, agentId: f.assignedAgentId, issueId: String(context.issueId), runId };
        if (firstStatus === "directory" && ++attempts === 1) {
          await response;
          await contendForDirectory(session);
        }
        const reviewedCommit = pull.head.sha;
        try {
          await reviews.execute(session, "begin_review", { reviewedCommit });
          await reviews.execute(session, "submit_review", { reviewedCommit, score: 3, complete: true,
            summary: "Reviewed math.ts", rationale: "Reviewed the change", findings: [],
            coverage: { reviewedPaths: ["math.ts"], omittedPaths: [], limitations: [] } });
          return { exitCode: 0, signal: null, timedOut: false, summary: "Review submitted" };
        } catch (error) {
          if (!(error instanceof HttpError)) throw error;
          const details = error.details as { providerStatus?: number; retryable?: boolean; code?: string };
          if (!details?.providerStatus && !details?.code) throw error;
          // A permanent refusal while fetching review inputs ends setup before any model work.
          const githubFailure = details.providerStatus ? `github_${details.providerStatus}` : details.code;
          return { exitCode: 1, signal: null, timedOut: false, errorMessage: error.message,
            errorCode: details.retryable ? githubFailure : "setup_failed", resultJson: { githubFailure },
            errorFamily: details.retryable ? "transient_upstream" : undefined,
            executionRecovery: { kind: "bootstrap", providerWorkStarted: false } };
        }
      },
    });
    vi.stubEnv("PAPERCLIP_API_URL", "https://paperclip.example.test");
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
    onTestFinished(async () => {
      release();
      if (firstStatus === "steer") await heartbeat.cancelActiveForAgent(f.assignedAgentId);
      await heartbeat.drainActiveRunExecutions();
      await coordinator.stop();
      await service.shutdown();
      if (!native) unregisterServerAdapter(adapterType);
      await db.delete(chatGitHubReviews).where(eq(chatGitHubReviews.companyId, f.companyId));
      vi.unstubAllEnvs();
      vi.unstubAllGlobals();
      expect(errors).toEqual([]);
    });
    await db.update(companies).set({ defaultResponsibleUserId: "owner-user" }).where(eq(companies.id, f.companyId));
    await db.update(agents).set({ ...(native ? { adapterType: "paperclip_runner", adapterConfig: { provider: "codex" } } : { adapterType }),
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } })
      .where(eq(agents.id, f.assignedAgentId));
    const send = (delivery: string, manual = false) => service.handleWebhook(f.endpoint.publicId, "github", gh.signedGitHubWebhookRequest({
      event: manual ? "pull_request_review" : "pull_request", delivery, webhookSecret: f.webhookSecret,
      payload: { ...(manual ? { action: "submitted", review: { id: 101, body: `@${f.endpoint.botUsername} review again` } } : { action: "opened" }),
        installation: { id: 2468 }, sender: { id: 42, login: "octocat" }, pull_request: pull,
        repository: { id: 97531, full_name: "paperclipai/paperclip", name: "paperclip", owner: { id: 1357, login: "paperclipai" } } } }));
    expect((await send(delivery)).status).toBe(202);
    const runs = () => h.readHeartbeatRunsByCompanyId(f.companyId);
    await expect.poll(() => attempts, { timeout: 15_000 }).toBe(1);
    await expect.poll(async () => (await db.select().from(chatEndpointLeases)
      .where(eq(chatEndpointLeases.endpointId, f.endpoint.id))).length).toBe(0);
    const read = async () => (await h.readChatGitHubReviewsByEndpointId(f.endpoint.id))[0];
    const review = await read();
    const [run] = await runs();
    const receipt = async () => (await h.readAgentWakeupRequestsById(run.wakeupRequestId!))[0];
    expect(await receipt()).toMatchObject({ status: "claimed", runId: run.id });
    const notices = async () => (await h.readIssueCommentsByIssueId(review.issueId))
      .filter(c => c.authorType === "system" && c.body.includes("after 8 attempts"));
    const [check] = await db.select().from(chatActions).where(and(eq(chatActions.endpointId, f.endpoint.id),
      eq(chatActions.providerActionId, `github-check:${delivery}`)));
    const worker = githubReviewCheckService(db, healthyCheck ? f.providerFetch
      : async () => Response.json({ message: "Refused" }, { status: 401 }));
    const dispatch = async () => {
      await worker.dispatch(check.id);
      return (await h.readChatActionsById(check.id))[0];
    };
    if (healthyCheck) {
      expect(await dispatch()).toMatchObject({ status: "received", result: { state: "running" } });
      expect(await read()).toMatchObject({ runId: run.id, state: "running", checkId: "419" });
    } else {
      for (let i = 0; i < 8; i++) await worker.dispatch(check.id);
      expect((await h.readChatActionsById(check.id))[0]).toMatchObject({ status: "failed",
        result: { attempts: 8, retryable: false, code: "check_publication_failed" } });
      expect(await read()).toMatchObject({ runId: null, state: "queued" });
    }
    const promote = async (id: string) => {
      expect(await heartbeat.retryScheduledRetryNow({ issueId: review.issueId })).toMatchObject({ outcome: "promoted" });
      await heartbeat.resumeQueuedRuns();
      await expect.poll(async () => (await heartbeat.getRun(id))?.status, { timeout: 10_000 }).not.toBe("queued");
      await heartbeat.drainActiveRunExecutions();
      return heartbeat.getRun(id);
    };
    const project = () => registerGitHubReviewProjectionWork(db, coordinator, () => true).ready;
    const failTurn = async () => {
      steering.push("turn/completed", { threadId: "thread-1", turn: { id: "turn-1", status: "failed", items: [],
        error: { message: "failed", codexErrorInfo: "other" } } });
      await heartbeat.drainActiveRunExecutions();
    };
    return { db, release, runs, run, receipt, review, read, notices, heartbeat, service, coordinator, promote, project,
      dispatch, send, failTurn, reviews, worker };
  }

  it("an acknowledged manual steer reviews its own input, not the automatic row on the same run", async () => {
    const { run, review, send, failTurn, reviews, heartbeat } = await start("steer");
    const session = { companyId: run.companyId, agentId: run.agentId, issueId: review.issueId, runId: run.id };
    const reviewedCommit = review.headSha;
    expect(await reviews.execute(session, "begin_review", { reviewedCommit })).toMatchObject({ reviewId: review.id });
    expect((await send(randomUUID(), true)).status).toBe(202);
    await expect.poll(async () => (await heartbeat.getRun(run.id))?.activeIdentityContextId, { timeout: 10_000 }).not.toBe(run.activeIdentityContextId);
    const manual = await reviews.execute(session, "begin_review", { reviewedCommit });
    expect(manual).not.toMatchObject({ reviewId: review.id });
    await reviews.execute(session, "submit_review", { reviewedCommit, score: 3, complete: true,
      summary: "Reviewed math.ts", rationale: "Reviewed the change", findings: [],
      coverage: { reviewedPaths: ["math.ts"], omittedPaths: [], limitations: [] } });
    const rows = await h.readChatGitHubReviewsByEndpointId(review.endpointId);
    expect(rows.find(r => r.id === review.id)).toMatchObject({ runId: run.id, assessment: null });
    expect(rows.find(r => r.id !== review.id)).toMatchObject({ deliveryId: `run:${run.id}:${review.headSha}`,
      event: { event: "mention" }, assessment: { complete: true } });
    await failTurn();
  }, 60_000);

  it.each([true, false])("recognizes a recovered steer until its check ends (healthy: %s)", async healthy => {
    const { db, run, review, failTurn, send, worker } = await start("steer", false, healthy);
    const id = randomUUID();
    const rows = () => h.readChatGitHubReviewsByEndpointId(review.endpointId);
    // Lose just the consume commit, not the Runner's persisted steering acknowledgement.
    await db.execute(sql`alter table agent_wakeup_requests add constraint lost_steer
      check (status <> 'coalesced' or not (payload ? 'githubSteering')) not valid`);
    try {
      expect((await send(id)).status).toBe(202);
      await expect.poll(async () => (await rows()).length, { timeout: 10_000 }).toBe(2);
      await expect.poll(async () => (await db.select().from(chatEndpointLeases).where(eq(chatEndpointLeases.endpointId, review.endpointId))).length).toBe(0);
      await failTurn();
    } finally {
      await db.execute(sql`alter table agent_wakeup_requests drop constraint lost_steer`);
    }
    const read = async () => (await rows()).find(row => row.event.deliveryId === id)!;
    const [wake] = await db.select().from(chatActions).where(and(eq(chatActions.deliveryId, (await read()).deliveryId), eq(chatActions.kind, "inbound_wakeup")));
    expect((await h.readAgentWakeupRequestsById(wake.id))[0]).toMatchObject({ status: "deferred_issue_execution", runId: null,
      payload: { githubSteering: { runId: run.id } } });
    expect(await recoverGitHubSteeredWake(db, wake)).toBe(true);
    expect(await read()).toMatchObject({ state: "error", runId: run.id, checkId: null, conclusion: null });
    const [check] = await db.select().from(chatActions).where(and(eq(chatActions.endpointId, review.endpointId),
      eq(chatActions.providerActionId, `github-check:${id}`)));
    expect(check.status).toBe("received");
    // Native replay has a separate admission fence. Exercise the review guard on
    // the recovered row, without bypassing that fence to fabricate a retry.
    expect(await canRetryGitHubReview(db, await read())).toBe(true);
    for (let i = 0; i < (healthy ? 1 : 8); i++) await worker.dispatch(check.id);
    expect((await h.readChatActionsById(check.id))[0]).toMatchObject(healthy
      ? { status: "processed", result: { state: "error" } } : { status: "failed", result: { retryable: false } });
    expect(await read()).toMatchObject({ state: "error", checkId: null, conclusion: null });
    expect(await canRetryGitHubReview(db, await read())).toBe(false);
  }, 60_000);

  it.each(["before scheduling", "scheduled", "no poll", "later retry"])("a healthy check leaves retry eligible: %s", async order => {
    const automatic = order !== "later retry";
    const { db, release, runs, run, receipt, review, read, heartbeat, promote, dispatch } = await start(automatic ? 429 : 404, false, true);
    if (order === "before scheduling") {
      // Hold the scheduler after the terminal run commit but before the retry is visible.
      await db.transaction(async tx => {
        await tx.execute(sql`select id from issues where id = ${review.issueId} for key share`);
        release();
        await expect.poll(async () => (await heartbeat.getRun(run.id))?.status).toBe("failed");
        expect(await receipt()).toMatchObject({ status: "claimed" });
        expect.soft(await dispatch()).toMatchObject({ status: "received", result: { state: expect.stringMatching(/^(queued|running)$/) } });
        expect(await runs()).toHaveLength(1);
      });
    } else release();
    await heartbeat.drainActiveRunExecutions();
    expect(await heartbeat.getRun(run.id)).toMatchObject({ status: "failed", errorCode: automatic ? "github_429" : "setup_failed" });
    if (!automatic) {
      // A later Retry can follow a successfully posted attempt failure, not a local settlement notice.
      expect(await dispatch()).toMatchObject({ status: "processed", result: { state: "error" } });
      expect(await read()).toMatchObject({ state: "error", checkId: "419", assessment: null });
      expect(await heartbeat.scheduleBoundedRetry(run.id)).toMatchObject({ outcome: "scheduled" });
    }
    const retry = (await runs()).find(r => r.retryOfRunId === run.id)!;
    expect(retry).toMatchObject({ status: "scheduled_retry" });
    if (order === "scheduled") {
      expect.soft(await dispatch()).toMatchObject({ status: "received", result: { state: expect.stringMatching(/^(queued|running)$/) } });
      expect.soft((await read()).state).toMatch(/^(queued|running)$/);
    }
    const systemComments = async () => (await h.readIssueCommentsByIssueId(review.issueId)).filter(c => c.authorType === "system").map(c => c.id);
    // A permanent setup failure can already have its own heartbeat recovery message.
    const before = automatic ? [] : await systemComments();
    const after = await promote(retry.id);
    expect.soft({ status: after?.status, failure: after?.resultJson?.githubFailure }).toEqual({ status: "succeeded" });
    const rows = await h.readChatGitHubReviewsByEndpointId(review.endpointId);
    expect.soft(rows.filter(row => row.assessment)).toMatchObject([{ runId: retry.id, event: { deliveryId: review.event.deliveryId },
      assessment: { complete: true } }]);
    await dispatch();
    for (const row of rows) await settleEndedGitHubReview(db, row.id);
    expect(await systemComments()).toEqual(before);
  }, 60_000);

  it("a posted attempt cannot hide a later settled retry of that delivery", async () => {
    const { db, release, run, review, heartbeat, promote, dispatch } = await start(404, true, true);
    release();
    await heartbeat.drainActiveRunExecutions();
    expect(await dispatch()).toMatchObject({ status: "processed", result: { state: "error" } });
    const retry = async (id: string) => {
      const scheduled = await heartbeat.scheduleBoundedRetry(id);
      if (scheduled.outcome !== "scheduled") throw new Error("No retry admitted");
      const result = await promote(scheduled.run.id);
      const rows = await h.readChatGitHubReviewsByEndpointId(review.endpointId);
      for (const row of rows) await settleEndedGitHubReview(db, row.id);
      expect((await h.readIssueCommentsByIssueId(review.issueId)).filter(c => c.authorType === "system" && c.body.includes("new review"))).toHaveLength(1);
      return result;
    };
    const second = await retry(run.id);
    expect(second).toMatchObject({ status: "failed", resultJson: { githubFailure: "github_404" } });
    expect(await retry(second!.id)).toMatchObject({ status: "failed", resultJson: { githubFailure: "github_review_already_settled" } });
  }, 60_000);

  it.each(["before", "after"])("a ready event %s draft settlement cannot rewrite it or duplicate its warning", async order => {
    const db = h.db;
    const f = await rev.reviewBotFixture();
    await f.service.shutdown();
    const saved = await f.management.configuration(f.endpoint.id, "owner-user");
    await f.management.saveConfiguration(f.endpoint.id, { expectedRevision: saved.revision, configuration: {
      ...saved.configuration, defaults: { ...saved.configuration.defaults, reviewDrafts: true, events: ["opened"], ratingThreshold: 3 },
    } }, "owner-user");
    await db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: false } } }).where(eq(agents.id, f.assignedAgentId));
    vi.stubGlobal("fetch", f.providerFetch);
    const heartbeat = heartbeatService(db);
    const service = chatChannelService(db, { heartbeat, fetch: f.providerFetch, publicBaseUrl: "https://paperclip.example" });
    onTestFinished(async () => {
      await heartbeat.drainActiveRunExecutions();
      await service.shutdown();
      vi.unstubAllGlobals();
      await db.delete(chatGitHubReviews).where(eq(chatGitHubReviews.companyId, f.companyId));
    });
    const pull = { number: 418, title: "Review", body: "", state: "open", merged: false, draft: true,
      base: { sha: "a".repeat(40), ref: "master" }, head: { sha: "b".repeat(40) },
      user: { id: 42, login: "octocat", type: "User" }, labels: [] };
    f.setSupplementalProviderFetch(async input => {
      const url = String(input);
      if (url === "https://api.github.com/user" || url.startsWith("https://api.github.com/users/")) return Response.json({ id: 51, login: f.endpoint.botUsername });
      if (url.endsWith("/pulls/418")) return Response.json(pull);
      if (url.includes("/check-runs?")) return Response.json({ check_runs: [] });
      if (url.includes("/check-runs")) return Response.json({ id: 420, html_url: "https://github.com/checks/420" });
      return undefined;
    });
    const send = async (action: "opened" | "ready_for_review") => {
      const delivery = randomUUID();
      const result = await service.handleWebhook(f.endpoint.publicId, "github", gh.signedGitHubWebhookRequest({
        event: "pull_request", delivery, webhookSecret: f.webhookSecret, payload: { action, installation: { id: 2468 },
          sender: { id: 42, login: "octocat" }, pull_request: pull,
          repository: { id: 97531, full_name: "paperclipai/paperclip", name: "paperclip", owner: { id: 1357, login: "paperclipai" } } } }));
      expect(result.status).toBe(action === "opened" ? 202 : 200);
      await expect.poll(async () => (await h.readChatGitHubReviewsByEndpointId(f.endpoint.id)).length, { timeout: 10_000 }).toBe(1);
      await expect.poll(async () => (await db.select().from(chatEndpointLeases).where(eq(chatEndpointLeases.endpointId, f.endpoint.id))).length).toBe(0);
      return (await db.select().from(chatActions).where(and(eq(chatActions.endpointId, f.endpoint.id),
        eq(chatActions.providerActionId, `github-check:${delivery}`))))[0]!;
    };
    const draft = await send("opened");
    const read = async () => (await h.readChatGitHubReviewsByEndpointId(f.endpoint.id))[0]!;
    const review = await read();
    const [wake] = await db.select().from(chatActions).where(and(eq(chatActions.deliveryId, review.deliveryId), eq(chatActions.kind, "inbound_wakeup")));
    expect((await h.readAgentWakeupRequestsById(wake.id))[0]).toMatchObject({ status: "skipped", runId: null });
    const refused = githubReviewCheckService(db, async () => Response.json({ message: "Refused" }, { status: 401 }));
    for (let i = 0; i < 8; i++) await refused.dispatch(draft.id);
    const notices = async () => (await h.readIssueCommentsByIssueId(review.issueId)).filter(c => c.authorType === "system" && c.body.includes("after 8 attempts"));
    if (order === "after") {
      await settleEndedGitHubReview(db, review.id);
      expect(await read()).toMatchObject({ state: "error", checkId: null });
      expect(await notices()).toHaveLength(1);
    }
    pull.draft = false;
    const ready = await send("ready_for_review");
    expect(ready.payload.admitted).toBe(false);
    const healthy = githubReviewCheckService(db, f.providerFetch);
    if (order === "before") {
      await healthy.dispatch(ready.id);
      expect((await h.readChatActionsById(ready.id))[0]).toMatchObject({ status: "received", result: { state: "queued" } });
      expect(await read()).toMatchObject({ state: "queued", checkId: null });
    }
    await settleEndedGitHubReview(db, review.id);
    expect(await notices()).toHaveLength(1);
    await healthy.dispatch(ready.id);
    expect.soft((await h.readChatActionsById(ready.id))[0]).toMatchObject({ status: "processed", result: { state: "manual_required" } });
    expect.soft(await read()).toMatchObject({ state: "error", checkId: null });
    await settleEndedGitHubReview(db, review.id);
    expect(await notices()).toHaveLength(1);
  }, 60_000);

  const transient = { input: 429, status: "failed", errorCode: "github_429", retryReason: "transient_failure" } as const;
  const revision = { input: "runner_revision_mismatch", status: "failed", errorCode: "runner_revision_mismatch", retryReason: "runner_revision_wait" } as const;
  const directory = { input: "directory", status: "cancelled", errorCode: "agent_directory_busy", retryReason: "agent_directory_busy" } as const;

  it.each([
    { ...transient, order: "settlement first" }, { ...transient, order: "retry first" },
    { ...transient, order: "retry fails after claim" }, { ...transient, order: "ownership recovery" },
    { ...revision, order: "native repair" }, { ...directory, order: "settlement first" },
    { ...directory, order: "retry first" }, { ...directory, order: "ownership recovery" },
  ])("holds an unclaimed review: $input / $order", async ({ input, status, errorCode, retryReason, order }) => {
    const native = order === "native repair";
    const { db, release, runs, run, receipt, review, read, notices, heartbeat, promote, project } =
      await start(input, order === "retry fails after claim");
    if (order !== "retry first") {
      // KEY SHARE lets legacy terminalization take NO KEY UPDATE but queues both settlement and
      // retry (FOR UPDATE). Put settlement first; unlock only once the retry is waiting behind it.
      let pending!: Promise<number | null>;
      await db.transaction(async tx => {
        await tx.execute(sql`select id from issues where id = ${review.issueId} for key share`);
        pending = settleEndedGitHubReview(db, review.id);
        const blocked = async (pattern: string) => Number((await db.execute(sql`select count(*) n from pg_stat_activity
          where datname=current_database() and state='active' and wait_event_type='Lock' and query ilike ${pattern}`))[0].n);
        await expect.poll(() => blocked("%for update of i%"), { timeout: 8000 }).toBeGreaterThan(0);
        release();
        await expect.poll(() => blocked("%select id from issues where company_id%for update%"), { timeout: 10_000 }).toBeGreaterThan(0);
        expect(await runs()).toMatchObject([{ id: run.id, status, errorCode, runtimeMode: native ? "native" : "legacy" }]);
        if (native) {
          const [owner] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, run.id));
          expect(owner).toMatchObject({ phase: "terminal_failure", resultId: null, failureCode: "runner_revision_mismatch" });
          // Only a committed result is eligible for native projection repair, not this pre-turn refusal.
          expect(await nativeRunProjectionWork(db).load({ companyId: run.companyId, runId: run.id })).toEqual([]);
        }
        if (order === "ownership recovery" || native) {
          expect.soft(await settleOwnableKind(db, "wake_request_claimed", { runIds: [run.id] })).toEqual([]);
        }
        expect.soft(await receipt()).toMatchObject({ runId: run.id, status: "claimed" });
      });
      expect.soft(await pending).not.toBeNull();
    } else release();
    await heartbeat.drainActiveRunExecutions();
    const retry = (await runs()).find(r => r.retryOfRunId === run.id);
    expect(retry).toMatchObject({ status: "scheduled_retry", scheduledRetryReason: retryReason });
    expect(await receipt()).toMatchObject({ status, runId: run.id });
    await settleEndedGitHubReview(db, review.id);
    await project();
    expect.soft((await read()).state).toBe("queued");
    expect.soft(await notices()).toHaveLength(0);
    if (native) {
      // A pause can cancel the just-scheduled successor. Its receipt must now unblock one notice.
      await heartbeat.cancelActiveForAgent(run.agentId);
      expect(await heartbeat.getRun(retry!.id)).toMatchObject({ status: "cancelled" });
      expect((await h.readAgentWakeupRequestsById(retry!.wakeupRequestId!))[0]).toMatchObject({ status: "cancelled" });
      await expect.poll(read, { timeout: 10_000 }).toMatchObject({ state: "error" });
      expect(await notices()).toHaveLength(1);
      return;
    }
    const after = await promote(retry!.id);
    if (order === "retry fails after claim") {
      expect(after).toMatchObject({ status: "failed", resultJson: { githubFailure: "github_404" } });
      await expect.poll(read, { timeout: 10_000 }).toMatchObject({ state: "error", runId: retry!.id });
      expect(await notices()).toHaveLength(1);
    } else {
      expect({ status: after?.status, failure: after?.resultJson?.githubFailure }).toEqual({ status: "succeeded" });
      expect(await read()).toMatchObject({ id: review.id, runId: retry!.id, assessment: { complete: true } });
      expect(await notices()).toHaveLength(0);
    }
  }, 60_000);

  it("releases the cancelled claim if a pause prevents retry admission", async () => {
    const { db, release, run, receipt, read, notices, heartbeat, project, runs } = await start("directory");
    await project();
    await db.update(agents).set({ status: "paused" }).where(eq(agents.id, run.agentId));
    release();
    await heartbeat.drainActiveRunExecutions();
    expect(await runs()).toMatchObject([{ id: run.id, status: "cancelled", errorCode: "agent_directory_busy" }]);
    expect(await receipt()).toMatchObject({ status: "cancelled", runId: run.id });
    await expect.poll(read, { timeout: 5000 }).toMatchObject({ state: "error" });
    expect(await notices()).toHaveLength(1);
  }, 60_000);

  it.each([transient, revision, directory])("restart recovers a lost retry handoff ($input)", async ({ input, status, errorCode }) => {
    const { db, release, run, receipt, review, read, notices, heartbeat, project, runs } = await start(input);
    // Reproduce the durable state a crash leaves: commit the real terminal run, but neither of
    // the later writes (retry and wake settlement). No service or transaction is mocked.
    await db.transaction(async tx => {
      await tx.execute(sql`alter table heartbeat_runs add constraint lost_retry check (status <> 'scheduled_retry') not valid`);
      await tx.execute(sql`alter table agent_wakeup_requests add constraint lost_receipt check (status not in ('failed', 'cancelled')) not valid`);
    });
    try {
      release();
      await heartbeat.drainActiveRunExecutions();
    } finally {
      await db.execute(sql`alter table heartbeat_runs drop constraint lost_retry`);
      await db.execute(sql`alter table agent_wakeup_requests drop constraint lost_receipt`);
    }
    expect(await runs()).toMatchObject([{ id: run.id, status, errorCode }]);
    expect(await receipt()).toMatchObject({ status: "claimed", runId: run.id });
    await project();
    const replacement = heartbeatService(db);
    await replacement.recoverNativeRunsAfterRestart();
    await replacement.reconcileHotRestartAdoption();
    await replacement.resumeFreshQueuedRunsAtStartup();
    await replacement.reapOrphanedRuns();
    await settleOwnableKind(db, "wake_request_claimed", { runIds: [run.id], now: new Date(Date.now() + 120_000) });
    await replacement.drainActiveRunExecutions();
    expect(await runs()).toMatchObject([{ id: run.id, status }]);
    expect(await receipt()).toMatchObject({ status, runId: run.id });
    await expect.poll(read, { timeout: 5000 }).toMatchObject({ state: "error" });
    await settleEndedGitHubReview(db, review.id);
    expect(await notices()).toHaveLength(1);
  }, 60_000);

  it.each([404, "claimed"] as const)("does not reclaim an already settled delivery on a later retry (%s)", async failure => {
    const { db, release, heartbeat, project, read, run, review, promote, notices } = await start(failure, true);
    const runId = failure === "claimed" ? run.id : null;
    await project();
    release();
    await heartbeat.drainActiveRunExecutions();
    await expect.poll(read, { timeout: 10_000 }).toMatchObject({ state: "error", runId });
    expect(await notices()).toHaveLength(1);
    const retry = await heartbeat.scheduleBoundedRetry(run.id);
    expect(retry.outcome).toBe("scheduled");
    if (retry.outcome !== "scheduled") throw new Error("No retry admitted");
    const after = await promote(retry.run.id);
    const rows = await h.readChatGitHubReviewsByEndpointId(review.endpointId);
    for (const row of rows) await settleEndedGitHubReview(db, row.id);
    expect.soft(await notices()).toHaveLength(1);
    expect.soft(rows.map(row => ({ id: row.id, state: row.state, runId: row.runId, delivery: row.deliveryId,
      event: row.event.deliveryId }))).toEqual([{ id: review.id, state: "error", runId, delivery: review.deliveryId, event: review.event.deliveryId }]);
    expect(after).toMatchObject({ status: "failed", resultJson: { githubFailure: "github_review_already_settled" } });
  }, 60_000);

  it("a terminal failure without a retry settles once and leaves no recurring SQL", async () => {
    const { db, release, runs, read, review, notices, heartbeat, service, coordinator, project } = await start(404);
    await project();
    release();
    await heartbeat.drainActiveRunExecutions();
    expect(await runs()).toMatchObject([{ status: "failed", resultJson: { githubFailure: "github_404" } }]);
    await expect.poll(async () => (await read()).state, { timeout: 10_000 }).toBe("error");
    await settleEndedGitHubReview(db, review.id);
    expect(await notices()).toHaveLength(1);
    await service.shutdown();
    await expect.poll(() => ({ active: idleWorkSnapshot().active, next: coordinator.nextWakeAt() })).toEqual({ active: 0, next: null });
    const debug = db.$client.options.debug;
    const queries: string[] = [];
    db.$client.options.debug = (_connection, query) => { queries.push(query); };
    vi.useFakeTimers({ toFake: ["Date", "setInterval", "clearInterval", "setTimeout", "clearTimeout"] });
    try {
      await vi.advanceTimersByTimeAsync(240_000);
      expect(queries).toEqual([]);
    } finally { vi.useRealTimers(); db.$client.options.debug = debug; }
  }, 60_000);
});
