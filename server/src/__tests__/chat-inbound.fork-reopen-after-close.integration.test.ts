// Fork-only: a person's chat message is saved (deferred) because the task is held, and the same person then
// cancels the task on the board. The deferred-receipt recovery sweep resumes the saved message through the
// production chat inbound owner and its production authorization. A message saved before the cancel must leave the
// task cancelled and start nothing. Outside the sweep the production authorization already refuses a cancelled
// task. Embedded Postgres, the real chat delivery (GitHub provider, faked at fetch), the real issues route for the
// cancel, and the production sweep; the hold that saved the message is seeded as the recovery action it was.
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, ne, sql } from "drizzle-orm";
import { beforeAll, expect, it, onTestFinished } from "vitest";
import { withGitHubPublicationLease } from "../services/chat-github-publication-lease.js";
import { githubReviewCheckService } from "../services/chat-github-checks.js";
import { githubReviewCheckState } from "../services/chat-channels/github/review-check-state.js";
import { closedBeforeRun } from "../services/chat-channels/github/response-run-state.js";
import { githubResponseCommentService } from "../services/chat-github-response-comments.js";
import { agentWakeupRequests, chatActions, chatEndpointLeases, chatIdentityLinks, heartbeatRuns, issueRecoveryActions, issues } from "@paperclipai/db";
import { errorHandler } from "../middleware/error-handler.js";
import { issueRoutes } from "../routes/issues.js";
import { DEFERRED_CHAT_WAKE_RETRY_DELAYS_MS } from "../services/durable-chat-wakeup.js";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { subscribeCompanyLiveEvents } from "../services/live-events.js";
import { type TestDb, boardActor, describeEmbeddedPostgres, makeMessage, makeThread } from "./chat-channels/providers.js";
import { createChatChannelHarness } from "./chat-channels/harness.js";
import { createGitHubHarness } from "./chat-channels/github-harness.js";
import { createGitHubReviewHarness } from "./chat-channels/github-review-harness.js";

describeEmbeddedPostgres("a saved chat message on a task the person then closed", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });
  const gh = createGitHubHarness(h);
  const rev = createGitHubReviewHarness(h, gh);

  /** A GitHub chat task whose last run failed and whose recovery action holds it. The person's next chat message is
   * saved behind that hold; then the person closes the task on the board (the issues route). */
  async function savedThenClosed(closeAs: "cancelled" | "backlog",
    providerCase?: "review" | "same-head" | "paused" | "late-version" | "late-lost" | "posting" | "busy" | "lost-receipt" | "shared-busy" | "shared-lost" | "shared-unposted",
    beforeRetry?: (id: string, retry: () => Promise<unknown>) => Promise<void>) {
    const f = await rev.reviewBotFixture();
    const heartbeat = heartbeatService(db);
    const automatic = providerCase === "review" || providerCase === "same-head";
    const retryShared = providerCase === "shared-lost" || providerCase === "shared-unposted";
    const shared = providerCase === "shared-busy" || retryShared;
    const thread = makeThread({ channelId: "paperclipai/paperclip", id: automatic || shared
      ? "github:paperclipai/paperclip:427" : "github:paperclipai/paperclip:issue:427" }).thread;
    const say = (id: string, text: string) => h.deliverMessage({ callbacks: f.callbacks, endpointId: f.endpoint.id,
      provider: "github", thread, trigger: "mention",
      message: makeMessage({ id, text: `@${f.endpoint.botUsername} ${text}`, userId: "42", userName: "octocat", mentioned: true }) });
    await say("42701", "start this thread");
    const [conversation] = await h.readChatConversationsByEndpointId(f.endpoint.id);
    const issueId = conversation!.issueId!;
    // The task's last run failed, and its recovery action holds the task's next run.
    const ended = new Date(Date.now() - 60_000);
    const [failed] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.assignedAgentId,
      status: "failed", invocationSource: "assignment", runtimeMode: "native", issueId, nativeIssueId: issueId,
      startedAt: ended, finishedAt: ended, errorCode: "adapter_failed", contextSnapshot: { issueId, taskId: issueId } }).returning();
    await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, issueId));
    await db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      status: "active", ownerType: "system", returnOwnerAgentId: f.assignedAgentId,
      cause: "native_continuation_requires_reconciliation", fingerprint: `native-continuation:${failed!.id}`,
      nextAction: "Recovering saved work…", maxAttempts: 3, evidence: { runId: failed!.id } });
    // The person's next message, through the real chat delivery and the real wake: saved behind the hold.
    f.wakeup.mockImplementation((agentId, options) => heartbeat.wakeup(agentId, { ...options, allowRunCoalescing: false }));
    closeProcessRunAdmission();
    const before = new Set((await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests)
      .where(eq(agentWakeupRequests.companyId, f.companyId))).map(row => row.id));
    const writes: { head_sha: string; status: string; conclusion?: string }[] = [];
    const saved = async () => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId)))
      .filter(row => !before.has(row.id));
    const deferred = async () => (await saved()).filter(row => row.status === "deferred_issue_execution");
    // The receipt is visible before the webhook finishes its acknowledgement.
    // The check writer uses the same publication lease and yields if it is busy.
    const publisherIdle = async () => !(await db.select({ id: chatEndpointLeases.id }).from(chatEndpointLeases).where(and(
      eq(chatEndpointLeases.endpointId, f.endpoint.id), eq(chatEndpointLeases.leaseKey, "github-publication:97531:427")))).length;
    const waitForReview = async (count: number) => {
      await expect.poll(deferred, { timeout: 10_000 }).toHaveLength(count);
      await expect.poll(async () => {
        const actions = await db.select().from(chatActions).where(eq(chatActions.endpointId, f.endpoint.id));
        const settled = (await deferred()).every(wake => {
          const source = actions.find(a => a.id === wake.id && a.status === "processed");
          return source && actions.some(a => a.deliveryId === source.deliveryId && a.kind === "github_response_comment" && a.status === "processed");
        });
        return settled && await publisherIdle();
      }, { timeout: 10_000 }).toBe(true);
    };
    let reopen: (() => Promise<number>) | undefined;
    let finishPost: (() => Promise<void>) | undefined;
    const followUp = () => say("42702", "please also check the migration");
    /** The failed run is written once more after the message came, so the pause is newer than the message. */
    const pauseAfterLaterWrite = () => f.wakeup.mockImplementation(async (agentId, options) => {
      await db.update(heartbeatRuns).set({ updatedAt: new Date() }).where(eq(heartbeatRuns.id, failed!.id));
      return heartbeat.wakeup(agentId, { ...options, allowRunCoalescing: false });
    });
    if (automatic) {
      const pull = { number: 427, title: "Review", body: "", state: "open", draft: false,
        base: { sha: "a".repeat(40), ref: "master" }, head: { sha: "b".repeat(40) }, user: { id: 42, login: "octocat" }, labels: [] };
      f.setSupplementalProviderFetch(async (input, init) => {
        const url = String(input);
        if (url.endsWith("/pulls/427")) return Response.json(pull);
        if (url.includes("/check-runs?")) return Response.json({ check_runs: [] });
        if (url.endsWith("/check-runs") && init?.method === "POST") {
          writes.push(JSON.parse(String(init.body)));
          return Response.json({ id: 427, html_url: "https://github.com/checks/427" });
        }
        return undefined;
      });
      const send = async (action: "synchronize" | "reopened") => {
        const delivery = gh.signedGitHubWebhookRequest({ event: "pull_request", delivery: randomUUID(), webhookSecret: f.webhookSecret,
          payload: { action, installation: { id: 2468 },
            repository: { id: 97531, full_name: "paperclipai/paperclip", name: "paperclip", owner: { id: 1357, login: "paperclipai" } },
            sender: { id: 42, login: "octocat" }, pull_request: pull } });
        return (await f.service.handleWebhook(f.endpoint.publicId, "github", delivery)).status;
      };
      reopen = () => send("reopened");
      expect(await send("synchronize")).toBe(202);
      await waitForReview(1);
      if (providerCase === "same-head") {
        expect(await reopen()).toBe(202);
        await waitForReview(2);
      }
    } else if (providerCase === "lost-receipt" || providerCase === "late-lost" || retryShared) {
      if (providerCase === "late-lost") pauseAfterLaterWrite();
      f.setSupplementalProviderFetch(async (input, init) => {
        if (init?.method !== "POST" || !String(init.body).includes("Work is paused")) return undefined;
        f.setSupplementalProviderFetch(null);
        if (providerCase !== "shared-unposted") await f.providerFetch(input, init);
        throw new Error("connection closed before receiving the response");
      });
      await followUp();
    } else if (providerCase === "posting") {
      const posting = Promise.withResolvers<void>();
      const release = Promise.withResolvers<void>();
      onTestFinished(() => release.resolve());
      f.setSupplementalProviderFetch(async (_, init) => {
        if (init?.method === "POST" && String(init.body).includes("Work is paused")) {
          posting.resolve();
          await release.promise;
        }
        return undefined;
      });
      const sent = followUp();
      await posting.promise;
      finishPost = async () => {
        release.resolve();
        await sent;
        await expect.poll(publisherIdle, { timeout: 10_000 }).toBe(true);
      };
    } else if (providerCase === "busy") {
      await withGitHubPublicationLease(db, { companyId: f.companyId, endpointId: f.endpoint.id,
        repositoryId: "97531", number: 427 }, f.providerFetch, followUp);
    } else {
      if (providerCase === "late-version") pauseAfterLaterWrite();
      await followUp();
    }
    await expect.poll(deferred, { timeout: 10_000 }).toHaveLength(providerCase === "same-head" ? 2 : 1);
    const receipt = (await deferred())[0]!;
    const [source] = await db.select().from(chatActions).where(eq(chatActions.id, receipt.id));
    const responses = githubResponseCommentService(db, f.providerFetch);
    const response = async () => (await db.select().from(chatActions).where(and(eq(chatActions.companyId, f.companyId),
      eq(chatActions.deliveryId, source!.deliveryId!), eq(chatActions.kind, "github_response_comment"))))[0];
    if (providerCase === "shared-busy" || providerCase === "paused" || providerCase === "late-version") {
      await responses.tryAcknowledge(source!.deliveryId!);
      const ack = await response();
      expect(ack?.result?.final).toBe(false);
      expect(f.responseComments.get(Number(ack!.result!.id))?.body).toContain("Work is paused");
    }
    if (shared) {
      const newer = () => say("42703", "one more question on this pull request");
      await withGitHubPublicationLease(db, { companyId: f.companyId, endpointId: f.endpoint.id,
        repositoryId: "97531", number: 427 }, f.providerFetch, newer);
      await expect.poll(deferred, { timeout: 10_000 }).toHaveLength(2);
      if (retryShared) {
        // Retry A while still blocked. B has staged an acknowledgement but never acquired the lease.
        expect(await response()).toMatchObject({ status: "failed", result: { code: "acknowledgement_unconfirmed" } });
        expect((await response())?.result?.id).toBeUndefined();
        const retry = () => responses.tryAcknowledge(source!.deliveryId!);
        if (beforeRetry) await beforeRetry((await response())!.id, retry);
        else await retry();
      }
    }
    // The same person closes the task on the board.
    const board = express(); board.use(express.json());
    board.use((req, _res, next) => { req.actor = boardActor(f.companyId); next(); });
    board.use("/api", issueRoutes(db, h.createStorageService().storage, { chatRunRetries: f.service })); board.use(errorHandler);
    expect((await request(board).patch(`/api/issues/${issueId}`).send({ status: closeAs })).status).toBe(200);
    const [closed] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect(closed!.status).toBe(closeAs);
    const runsAfter = () => db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, f.companyId), ne(heartbeatRuns.id, failed!.id),
        sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`));
    const readReceipt = async () => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, receipt.id)))[0]!;
    const state = async () => {
      const [task] = await db.select().from(issues).where(eq(issues.id, issueId));
      const wake = await readReceipt();
      return { status: task!.status, statusVersionDelta: task!.statusVersion - closed!.statusVersion,
        runs: (await runsAfter()).map(run => run.status), receipt: { status: wake.status, error: wake.error } };
    };
    const commentId = String(source!.payload.commentId);
    /** What the open task page lists as queued for this task, through the board's own route. */
    const queuedCommentIds = async () => {
      const response = await request(board).get(`/api/issues/${issueId}/queued-comments`);
      expect(response.status).toBe(200);
      return (response.body.entries as { comment: { id: string } }[]).map(entry => entry.comment.id);
    };
    const checkActions = () => db.select().from(chatActions).where(and(eq(chatActions.companyId, f.companyId),
      eq(chatActions.endpointId, f.endpoint.id), eq(chatActions.kind, "github_review_check"))).orderBy(chatActions.createdAt);
    return { f, heartbeat, issueId, receipt, readReceipt, state, commentId, queuedCommentIds, board, writes, responses, response,
      saved, checkActions, deliveryId: source!.deliveryId!, reopen, finishPost };
  }

  it("completes the check for a cancelled automatic review without starting the review", async () => {
    const s = await savedThenClosed("cancelled", "review");
    try {
      await s.heartbeat.resumeDeferredExecutionReceipts({ companyId: s.f.companyId });
      expect(await s.state()).toMatchObject({ status: "cancelled", runs: [], receipt: { status: "skipped", error: "task_closed" } });
      const checks = githubReviewCheckService(db, s.f.providerFetch);
      await checks.processPending();
      expect(s.writes).toMatchObject([{ head_sha: "b".repeat(40), status: "completed", conclusion: "action_required" }]);
      const [check] = await db.select().from(chatActions).where(and(eq(chatActions.endpointId, s.f.endpoint.id),
        eq(chatActions.kind, "github_review_check")));
      expect(check).toMatchObject({ status: "processed", result: { state: "error" } });
      await checks.processPending();
      expect(s.writes).toHaveLength(1);
    } finally { resetProcessRunAdmissionForTests(); }
  }, 120_000);

  /** Every try at its own time, until the saved message is given up. */
  async function useUpAllTries(s: Awaited<ReturnType<typeof savedThenClosed>>) {
    for (const wait of [...DEFERRED_CHAT_WAKE_RETRY_DELAYS_MS, 0]) {
      await s.heartbeat.resumeDeferredExecutionReceipts({ companyId: s.f.companyId });
      await db.update(agentWakeupRequests).set({ createdAt: sql`${agentWakeupRequests.createdAt} - make_interval(secs => ${wait / 1000 + 1})`,
        payload: sql`case when ${agentWakeupRequests.payload} ? 'chatResume' then jsonb_set(${agentWakeupRequests.payload}, '{chatResume,nextAttemptAt}',
          to_jsonb(((${agentWakeupRequests.payload} #>> '{chatResume,nextAttemptAt}')::timestamptz - make_interval(secs => ${wait / 1000 + 1}))::text))
          else ${agentWakeupRequests.payload} end` }).where(and(eq(agentWakeupRequests.companyId, s.f.companyId), eq(agentWakeupRequests.id, s.receipt.id)));
    }
    expect(await s.state()).toMatchObject({ status: "backlog", runs: [], receipt: { status: "skipped", error: "retry_exhausted:task_backlog" } });
  }

  it("completes the check of an automatic review that used up all its tries", async () => {
    const s = await savedThenClosed("backlog", "review");
    try {
      await useUpAllTries(s);
      await githubReviewCheckService(db, s.f.providerFetch).processPending();
      expect(s.writes).toMatchObject([{ head_sha: "b".repeat(40), status: "completed", conclusion: "action_required" }]);
    } finally { resetProcessRunAdmissionForTests(); }
  }, 120_000);

  it("says on the pause of a person's comment that it was not started, once it used up all its tries", async () => {
    const s = await savedThenClosed("backlog", "paused");
    try {
      await useUpAllTries(s);
      await s.responses.processPending();
      const ack = await s.response();
      expect(ack).toMatchObject({ status: "processed", result: { final: true } });
      expect(s.f.responseComments.get(Number(ack!.result!.id))?.body).toContain("This follow-up was not started.");
    } finally { resetProcessRunAdmissionForTests(); }
  }, 120_000);

  it("says it on a pause that is newer than the message, also when the answer to the pause's POST was lost", async () => {
    const s = await savedThenClosed("backlog", "late-lost");
    try {
      expect((await s.response())?.result?.id).toBeUndefined();
      await useUpAllTries(s);
      await s.responses.processPending();
      await s.responses.processPending();
      expect([...s.f.responseComments.values()].map(comment => String(comment.body).split("\n\n<!--")[0]))
        .toEqual(["This follow-up was not started. Open the task in Paperclip for details."]);
      expect(await s.response()).toMatchObject({ status: "processed", result: { final: true } });
    } finally { resetProcessRunAdmissionForTests(); }
  }, 120_000);

  it("retires only the older cancelled review at the same head without writing over the current check", async () => {
    const s = await savedThenClosed("cancelled", "same-head");
    try {
      await s.heartbeat.resumeDeferredExecutionReceipts({ companyId: s.f.companyId });
      expect((await s.saved()).map(wake => [wake.status, wake.error])).toEqual([
        ["skipped", "task_closed"], ["skipped", "task_closed"],
      ]);
      const checks = githubReviewCheckService(db, s.f.providerFetch);
      await checks.processPending();
      expect((await s.checkActions()).map(action => [action.status, action.result?.code ?? action.result?.state]))
        .toEqual([["processed", "superseded"], ["processed", "error"]]);
      await checks.processPending();
      expect(s.writes).toMatchObject([{ head_sha: "b".repeat(40), status: "completed", conclusion: "action_required" }]);
      expect(await s.state()).toMatchObject({ status: "cancelled", runs: [] });
    } finally { resetProcessRunAdmissionForTests(); }
  }, 120_000);

  it("does not read a skipped receipt or settle the same pull and head in another company", async () => {
    const a = await savedThenClosed("cancelled", "review");
    const b = await savedThenClosed("cancelled", "review");
    try {
      const [check] = await a.checkActions();
      const other = await b.checkActions();
      const otherReceipt = await b.readReceipt();
      await a.heartbeat.resumeDeferredExecutionReceipts({ companyId: a.f.companyId });
      const scope = { companyId: a.f.companyId, endpointId: a.f.endpoint.id, issueId: a.issueId,
        deliveryId: a.deliveryId, agentId: a.f.assignedAgentId };
      expect(await closedBeforeRun(db, scope)).toBe(true);
      expect(await closedBeforeRun(db, { ...scope, companyId: b.f.companyId })).toBe(false);
      expect(await githubReviewCheckState(db, { ...check!, companyId: b.f.companyId }))
        .toMatchObject({ disposition: "connection_changed" });
      expect(await githubReviewCheckState(db, check!)).toMatchObject({ state: "error", status: "completed" });
      expect(await githubReviewCheckState(db, other[0]!)).toMatchObject({ state: "queued", status: "in_progress" });
      expect(await b.readReceipt()).toEqual(otherReceipt);
      expect(await b.checkActions()).toEqual(other);
      expect(b.writes).toHaveLength(0);
    } finally { resetProcessRunAdmissionForTests(); }
  }, 120_000);

  it.each(["recover", "no-match", "superseded", "deferred"] as const)("does not update another company's response after a stale read: %s", async path => {
    const other = await rev.reviewBotFixture();
    // IDs are globally unique. Use a real row lock to change the binding after
    // the worker reads it but before Postgres rechecks its UPDATE predicate.
    const changeOwner = async (id: string, write: () => Promise<unknown>) => {
      let pending: Promise<unknown> | undefined;
      const before = await db.transaction(async tx => {
        const [holder] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`);
        const [row] = await tx.update(chatActions).set({ companyId: other.companyId, endpointId: other.endpoint.id,
          deliveryId: null, conversationId: null, principalId: null, payload: {}, result: { final: false, code: "other_company" },
        }).where(eq(chatActions.id, id)).returning();
        pending = write();
        await expect.poll(async () => {
          const [waiter] = await db.execute(sql`select 1 from pg_stat_activity where datname = current_database()
            and ${holder!.pid} = any(pg_blocking_pids(pid)) and query ilike '%update%chat_actions%'`);
          return Boolean(waiter);
        }, { timeout: 10_000 }).toBe(true);
        return row;
      });
      await pending;
      const [after] = await db.select().from(chatActions).where(and(eq(chatActions.id, id), eq(chatActions.companyId, other.companyId)));
      expect(after).toEqual(before);
    };
    try {
      if (path === "recover" || path === "superseded") {
        await savedThenClosed("cancelled", path === "recover" ? "shared-lost" : "shared-unposted", changeOwner);
      } else {
        const s = await savedThenClosed("cancelled", "busy");
        // Before the sweep the worker defers; after it the missing pause is terminal.
        if (path === "no-match") await s.heartbeat.resumeDeferredExecutionReceipts({ companyId: s.f.companyId });
        await changeOwner((await s.response())!.id, () => s.responses.tryAcknowledge(s.deliveryId));
      }
    } finally { resetProcessRunAdmissionForTests(); }
  }, 120_000);

  it("leaves a pause older than a day silent on settlement and later publication passes", async () => {
    const s = await savedThenClosed("cancelled", "paused");
    try {
      const before = await s.response();
      const writes = s.f.responseWrites.length;
      await db.update(agentWakeupRequests).set({ createdAt: new Date(Date.now() - 25 * 3600_000) })
        .where(eq(agentWakeupRequests.id, s.receipt.id));
      await s.heartbeat.resumeDeferredExecutionReceipts({ companyId: s.f.companyId });
      expect(await s.readReceipt()).toMatchObject({ status: "skipped", payload: { silentSettlement: true } });
      await s.responses.processPending();
      expect(s.f.responseWrites).toHaveLength(writes);
      expect(await s.response()).toEqual(before);
      expect(await closedBeforeRun(db, { companyId: s.f.companyId, endpointId: s.f.endpoint.id,
        agentId: s.f.assignedAgentId, issueId: s.issueId, deliveryId: s.deliveryId })).toBe(false);
    } finally { resetProcessRunAdmissionForTests(); }
  }, 120_000);

  it("uses the pause's later run version for the closing edit", async () => {
    const s = await savedThenClosed("cancelled", "late-version");
    try {
      const before = (await s.response())!.result!;
      expect(Date.parse(String(before.versionAt))).toBeGreaterThan(s.receipt.requestedAt.getTime());
      await s.heartbeat.resumeDeferredExecutionReceipts({ companyId: s.f.companyId });
      await s.responses.processPending();
      expect(await s.response()).toMatchObject({ status: "processed", result: { id: before.id, versionAt: before.versionAt, final: true } });
    } finally { resetProcessRunAdmissionForTests(); }
  }, 120_000);

  it("settles a pause whose provider write finishes after the sweep", async () => {
    const s = await savedThenClosed("cancelled", "posting");
    try {
      await s.heartbeat.resumeDeferredExecutionReceipts({ companyId: s.f.companyId });
      expect(await s.readReceipt()).toMatchObject({ status: "skipped", error: "task_closed" });
      await s.finishPost!();
      expect((await s.response())?.result?.id).toBeTruthy();
      await s.responses.processPending();
      const ack = await s.response();
      expect(ack?.result?.final).toBe(true);
      expect(s.f.responseComments.get(Number(ack!.result!.id))?.body).toContain("stopped before completing");
    } finally { resetProcessRunAdmissionForTests(); }
  }, 120_000);

  it("does not keep requeuing the late pause when the task is blocked again for other work", async () => {
    const s = await savedThenClosed("cancelled", "posting");
    try {
      await s.heartbeat.resumeDeferredExecutionReceipts({ companyId: s.f.companyId });
      await s.finishPost!();
      await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, s.issueId));
      await s.responses.processPending();
      expect(await s.response()).toMatchObject({ status: "processed", result: { final: true } });
      const writes = s.f.responseWrites.length;
      await s.responses.processPending();
      expect(s.f.responseWrites).toHaveLength(writes);
    } finally { resetProcessRunAdmissionForTests(); }
  }, 120_000);

  it("retires the exact eyes reaction without posting a reply when the acknowledgement lease was busy", async () => {
    const s = await savedThenClosed("cancelled", "busy");
    try {
      expect((await s.response())?.result?.id).toBeUndefined();
      const writes = s.f.responseWrites.length;
      await s.heartbeat.resumeDeferredExecutionReceipts({ companyId: s.f.companyId });
      await s.responses.processPending();
      expect(await s.response()).toMatchObject({ status: "processed", result: { final: true, code: "task_closed" } });
      const removals = await db.select().from(chatActions).where(and(eq(chatActions.companyId, s.f.companyId),
        eq(chatActions.endpointId, s.f.endpoint.id), eq(chatActions.providerActionId, `receipt_reaction_remove:${s.deliveryId}`)));
      expect(removals).toHaveLength(1);
      expect(s.f.responseWrites).toHaveLength(writes);
    } finally { resetProcessRunAdmissionForTests(); }
  }, 120_000);

  it("does not reopen a completed check when a same-head reopen is denied", async () => {
    const s = await savedThenClosed("cancelled", "review");
    try {
      await s.heartbeat.resumeDeferredExecutionReceipts({ companyId: s.f.companyId });
      const checks = githubReviewCheckService(db, s.f.providerFetch);
      await checks.processPending();
      expect(s.writes).toMatchObject([{ status: "completed", conclusion: "action_required" }]);
      await db.update(chatIdentityLinks).set({ status: "revoked", revokedAt: new Date() }).where(eq(chatIdentityLinks.endpointId, s.f.endpoint.id));
      expect(await s.reopen!()).toBe(200);
      await checks.processPending();
      const actions = await s.checkActions();
      expect(actions).toHaveLength(2);
      expect(actions[1]).toMatchObject({ status: "processed", result: { code: "superseded" },
        payload: { admitted: false, reason: "identity_revoked" } });
      expect(s.writes).toHaveLength(1);
    } finally { resetProcessRunAdmissionForTests(); }
  }, 120_000);

  it("recovers a posted pause when the response to its POST was lost", async () => {
    const s = await savedThenClosed("cancelled", "lost-receipt");
    try {
      expect(await s.response()).toMatchObject({ status: "failed", result: { retryable: true, code: "acknowledgement_unconfirmed" } });
      expect((await s.response())?.result?.id).toBeUndefined();
      expect(s.f.responseWrites).toHaveLength(1);
      await s.heartbeat.resumeDeferredExecutionReceipts({ companyId: s.f.companyId });
      await s.responses.processPending();
      await s.responses.processPending();
      expect(await s.response()).toMatchObject({ status: "processed", result: { final: true } });
      expect(s.f.responseWrites.map(write => write.method)).toEqual(["POST", "PATCH"]);
      const id = s.f.responseWrites[0]!.id;
      expect(s.f.responseWrites[1]!.id).toBe(id);
      expect(s.f.responseComments.get(id)?.body).toContain("stopped before completing");
    } finally { resetProcessRunAdmissionForTests(); }
  }, 120_000);

  it.each(["shared-busy", "shared-lost"] as const)("closes the visible PR pause when a newer request could not acquire the lease: %s", async order => {
    const s = await savedThenClosed("cancelled", order);
    try {
      const before = s.f.responseWrites.slice();
      expect(before.map(write => write.method)).toEqual(["POST"]);
      const id = before[0]!.id;
      await s.heartbeat.resumeDeferredExecutionReceipts({ companyId: s.f.companyId });
      expect((await s.saved()).map(row => row.status)).toEqual(["skipped", "skipped"]);
      await s.responses.processPending();
      await s.responses.processPending();
      expect(s.f.responseComments.get(id)?.body).toContain("stopped before completing");
      expect(s.f.responseWrites.slice(before.length)).toMatchObject([{ method: "PATCH", id }]);
      expect(await s.response()).toMatchObject({ status: "processed", result: { id: String(id), final: true } });
      expect(await s.state()).toMatchObject({ status: "cancelled", runs: [] });
    } finally { resetProcessRunAdmissionForTests(); }
  }, 120_000);

  it("settles the paused GitHub reply for the cancelled message without starting work", async () => {
    const s = await savedThenClosed("cancelled", "paused");
    try {
      const id = Number((await s.response())!.result!.id);
      await s.heartbeat.resumeDeferredExecutionReceipts({ companyId: s.f.companyId });
      expect(await s.state()).toMatchObject({ status: "cancelled", runs: [], receipt: { status: "skipped", error: "task_closed" } });
      await s.responses.processPending();
      expect((await s.response())?.result).toMatchObject({ final: true, id: String(id) });
      expect(s.f.responseComments.get(id)?.body).toContain("stopped before completing");
      await s.responses.processPending();
      expect(s.f.responseWrites.filter(write => write.id === id).map(write => write.method)).toEqual(["POST", "PATCH"]);
    } finally { resetProcessRunAdmissionForTests(); }
  }, 120_000);

  it("the recovery sweep leaves the task cancelled when the message was saved before the person cancelled it", async () => {
    const s = await savedThenClosed("cancelled");
    try {
      await s.heartbeat.resumeDeferredExecutionReceipts({ companyId: s.f.companyId });
      const after = await s.state();
      console.log("REOPEN-AFTER-CANCEL sweep", JSON.stringify(after));
      // The task stays cancelled at the same version, no run starts, and the saved message is settled as task_closed.
      expect(after).toEqual({ status: "cancelled", statusVersionDelta: 0, runs: [],
        receipt: { status: "skipped", error: "task_closed" } });
    } finally { resetProcessRunAdmissionForTests(); }
  }, 120_000);

  it("the sweep tells the open task page when it settles the cancelled task's held message", async () => {
    const s = await savedThenClosed("cancelled");
    const updates: string[] = [];
    const unsubscribe = subscribeCompanyLiveEvents(s.f.companyId, event => {
      if (event.type === "issue.queued_comments.updated") updates.push(String(event.payload.issueId));
    });
    try {
      // The open task page lists the message as held until it is told otherwise.
      expect(await s.queuedCommentIds()).toContain(s.commentId);
      await s.heartbeat.resumeDeferredExecutionReceipts({ companyId: s.f.companyId });
      expect((await s.state()).receipt).toEqual({ status: "skipped", error: "task_closed" });
      expect(await s.queuedCommentIds()).not.toContain(s.commentId);
      // The page refetches only on this event; without it the message stays shown as held.
      expect(updates).toContain(s.issueId);
    } finally { unsubscribe(); resetProcessRunAdmissionForTests(); }
  }, 120_000);
});
