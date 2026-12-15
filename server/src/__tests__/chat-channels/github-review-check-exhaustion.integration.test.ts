import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { beforeAll, expect, it, onTestFinished, vi } from "vitest";
import { agents, agentWakeupRequests, chatActions, chatEndpointLeases, chatGitHubReviews, chatMessageLinks, heartbeatRuns,
  issueComments, issues } from "@paperclipai/db";
import { githubReviewCheckService } from "../../services/chat-github-checks.js";
import { githubChatReviewService } from "../../services/chat-github-reviews.js";
import { notifyGitHubReviewProjection, registerGitHubReviewProjectionWork, settleGitHubReviewProjection } from "../../services/chat-channels/github/review-projection-work.js";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { notifyChatRunMilestones } from "../../services/chat-run-milestone-notifications.js";
import { idleWorkSnapshot } from "../../services/task-admission.js";
import { recordDeferredChatWakeDecline } from "../../services/durable-chat-wakeup.js";
import { mergeCoalescedContextSnapshot } from "../../services/heartbeat/run-preparation.js";
import { type TestDb, describeEmbeddedPostgres, makeMessage, makeThread } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

// An automatic review admitted while GitHub refuses the bot (an App credential outage). The run's GitHub calls are
// refused, so it never claims its review row, and the check action is the row's only writer. After its eighth refused
// attempt the check stops for good (the upstream budget). Before this fix the row then stayed queued forever: nothing
// wrote it again. Real admission, check worker, projection repair and Postgres; GitHub only at fetch.
describeEmbeddedPostgres("chat channels: github review check exhaustion settles its own review", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });
  const gh = createGitHubHarness(h);
  const rev = createGitHubReviewHarness(h, gh);

  /** Admission goes through the real heartbeat wakeup: it writes the delivery's wake receipt and queues its run.
   * By default the agent's only run slot is taken by other work, so the queued run waits and a case can start and
   * end it as the scheduler would (hand-seeded run transitions). With execute, the run really executes. */
  async function realHeartbeat(f: Awaited<ReturnType<typeof rev.reviewBotFixture>>, execute: boolean) {
    await db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } })
      .where(eq(agents.id, f.assignedAgentId));
    if (!execute) await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.assignedAgentId, status: "running",
      runtimeMode: "native", startedAt: new Date(), contextSnapshot: { issueId: randomUUID() } });
    (f as unknown as { wakeup: { mockImplementation(fn: unknown): void } }).wakeup.mockImplementation(heartbeatService(db).wakeup);
  }

  async function admittedReview({ execute = false }: { execute?: boolean } = {}) {
    const f = await rev.reviewBotFixture();
    await realHeartbeat(f, execute);
    // The harness retains companies and cancels their pending actions between cases. Don't let that
    // cancellation turn a deliberately live fixture into a deadline for the next startup test.
    onTestFinished(async () => {
      await db.delete(chatGitHubReviews).where(eq(chatGitHubReviews.companyId, f.companyId));
    });
    const pull = { number: 418, title: "Review", body: "", state: "open", merged: false, draft: false,
      base: { sha: "a".repeat(40), ref: "master" }, head: { sha: "b".repeat(40) },
      user: { id: 42, login: "octocat", type: "User" }, labels: [] };
    let outage: number | null = null;
    const calls: string[] = [];
    f.setSupplementalProviderFetch(async (input, init) => {
      const url = String(input);
      calls.push(url);
      if (outage) return Response.json({ message: "injected GitHub refusal" }, { status: outage });
      if (url.endsWith("/pulls/418")) return Response.json(pull);
      if (url.includes("/check-runs?")) return Response.json({ check_runs: [] });
      if (url.includes("/check-runs") && init?.method && init.method !== "GET")
        return Response.json({ id: 419, html_url: "https://github.com/checks/419" });
      return undefined;
    });
    const worker = githubReviewCheckService(db, f.providerFetch);
    const admit = async (delivery: string = randomUUID()) => {
      const admitted = await f.service.handleWebhook(f.endpoint.publicId, "github", gh.signedGitHubWebhookRequest({
        event: "pull_request", delivery, webhookSecret: f.webhookSecret, payload: { action: "opened",
          installation: { id: 2468 }, sender: { id: 42, login: "octocat" }, pull_request: pull,
          repository: { id: 97531, full_name: "paperclipai/paperclip", name: "paperclip", owner: { id: 1357, login: "paperclipai" } } } }));
      expect(admitted.status).toBe(202);
      const own = async () => (await db.select().from(chatGitHubReviews).where(eq(chatGitHubReviews.endpointId, f.endpoint.id)))
        .find(row => row.event.deliveryId === delivery);
      await expect.poll(async () => !!(await own()), { timeout: 10_000 }).toBe(true);
      const review = (await own())!;
      await expect.poll(async () => (await db.select({ commentId: chatMessageLinks.commentId }).from(chatMessageLinks)
        .where(eq(chatMessageLinks.deliveryId, review.deliveryId))).some(link => link.commentId), { timeout: 10_000 }).toBe(true);
      await expect.poll(async () => (await db.select({ id: chatEndpointLeases.id }).from(chatEndpointLeases)
        .where(eq(chatEndpointLeases.endpointId, f.endpoint.id))).length, { timeout: 10_000 }).toBe(0);
      const action = async () => (await db.select().from(chatActions).where(and(eq(chatActions.endpointId, f.endpoint.id),
        eq(chatActions.kind, "github_review_check"), eq(chatActions.providerActionId, `github-check:${delivery}`))))[0]!;
      // Stands in for the wait until the action's saved retry time; then the check work dispatches it.
      const pass = async () => {
        const current = await action();
        await db.update(chatActions).set({ result: { ...current.result, retryAt: new Date(0).toISOString() } })
          .where(eq(chatActions.id, current.id));
        // Base has no exported dispatch: its pending read stands in there, so the base RED reads the same rows.
        if ("dispatch" in worker) await worker.dispatch(current.id); else await (worker as { processPending(): Promise<void> }).processPending();
      };
      // This delivery's own wake receipt (the durable inbound request has the action's id).
      const receipt = async () => (await db.select({ wake: agentWakeupRequests }).from(agentWakeupRequests)
        .innerJoin(chatActions, and(eq(chatActions.id, agentWakeupRequests.id), eq(chatActions.kind, "inbound_wakeup")))
        .where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(chatActions.deliveryId, review.deliveryId))))[0]?.wake;
      // The scheduler starts the real run the wakeup queued for this delivery and claims its receipt, as heartbeat does.
      const startRun = async () => {
        const own = await receipt();
        const runId = own?.runId;
        if (!own || !runId) throw new Error(`delivery ${delivery} has no queued run (receipt ${own?.status ?? "missing"})`);
        const [run] = await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date(), runtimeMode: "native" })
          .where(eq(heartbeatRuns.id, runId)).returning();
        await db.update(agentWakeupRequests).set({ status: "claimed", claimedAt: new Date() }).where(eq(agentWakeupRequests.id, own.id));
        const receiptRow = own;
        // The run's end, with the milestone notice heartbeat's run completion sends (run-completion.ts).
        const end = async (status: "succeeded" | "failed" | "cancelled", errorCode: string | null = null,
          { settleWake = true }: { settleWake?: boolean } = {}) => {
          await db.transaction(async tx => {
            await tx.update(heartbeatRuns).set({ status, errorCode, finishedAt: new Date() }).where(eq(heartbeatRuns.id, run!.id));
            if (settleWake) await tx.update(agentWakeupRequests).set({ status: "completed", finishedAt: new Date() })
              .where(eq(agentWakeupRequests.id, receiptRow.id));
            await notifyChatRunMilestones(tx, { companyId: f.companyId, runId: run!.id, issueId: review.issueId });
          });
        };
        // The legacy completion path settles the wake in its own later commit, with no milestone.
        const settleWake = async () => {
          await db.update(agentWakeupRequests).set({ status: "completed", finishedAt: new Date() })
            .where(eq(agentWakeupRequests.id, receiptRow.id));
        };
        return { run: run!, end, settleWake };
      };
      const read = async () => (await db.select().from(chatGitHubReviews).where(eq(chatGitHubReviews.id, review.id)))[0]!;
      const notices = async () => (await db.select().from(issueComments).where(eq(issueComments.issueId, review.issueId)))
        .filter(comment => comment.authorType === "system");
      const cancel = async () => {
        const check = await action();
        await db.update(chatActions).set({ payload: { ...check.payload, runtimeGeneration: -1 } }).where(eq(chatActions.id, check.id));
        await pass();
        expect(await action()).toMatchObject({ status: "cancelled", result: { code: "connection_changed" } });
      };
      // SQL-predicate seed: this delivery's receipt never got a run (the queued run the wakeup made is removed).
      const withoutRun = async () => {
        const own = await receipt();
        await db.update(agentWakeupRequests).set({ runId: null }).where(eq(agentWakeupRequests.id, own!.id));
        if (own!.runId) await db.delete(heartbeatRuns).where(eq(heartbeatRuns.id, own!.runId));
        return own!;
      };
      return { review, action, pass, startRun, read, notices, cancel, receipt, withoutRun };
    };
    return { ...f, worker, calls, admit, setOutage: (status: number | null) => { outage = status; } };
  }

  // The projection work has nothing running and nothing scheduled: every wake sent so far has been handled.
  const settledWork = (coordinator: ReturnType<typeof createDeliveryWorkCoordinator>) =>
    expect.poll(() => ({ active: idleWorkSnapshot().active, next: coordinator.nextWakeAt() }), { timeout: 10_000 })
      .toEqual({ active: 0, next: null });

  const heldWork = (coordinator: ReturnType<typeof createDeliveryWorkCoordinator>) =>
    expect.poll(() => idleWorkSnapshot().active === 0 && (coordinator.nextWakeAt() ?? 0) > Date.now() + 1000,
      { timeout: 10_000 }).toBe(true);

  function projection(enabled = true) {
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, enabled, canRun: () => true, onError: e => errors.push(e) });
    const work = registerGitHubReviewProjectionWork(db, coordinator, () => true);
    return { coordinator, work, stop: async () => { await coordinator.stop(); expect(errors).toEqual([]); } };
  }

  async function exhaust(f: Awaited<ReturnType<typeof admittedReview>>, d: Awaited<ReturnType<typeof f.admit>>) {
    f.setOutage(401);
    for (let attempt = 1; attempt <= 7; attempt++) {
      await d.pass();
      expect(await d.action()).toMatchObject({ status: "failed", result: { attempts: attempt, retryable: true } });
    }
    await d.pass();
    // The eighth refused attempt is final: the upstream budget is unchanged.
    expect(await d.action()).toMatchObject({ status: "failed",
      result: { attempts: 8, retryable: false, code: "check_publication_failed" } });
  }

  // The real heartbeat lifecycle for one delivery: admission writes the real wake receipt, starts the real run and
  // runs its real completion. The run fails for real here (the test server has no runtime API URL for the managed
  // MCP servers), which is the failed-run ending these cases need. Only GitHub is faked, at fetch.
  async function realFailedRun(f: Awaited<ReturnType<typeof admittedReview>>) {
    const d = await f.admit();
    const ownRun = async () => {
      const runId = (await d.receipt())?.runId;
      return runId ? (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0] : undefined;
    };
    await expect.poll(async () => (await ownRun())?.status, { timeout: 30_000 }).toBe("failed");
    return d;
  }

  it.each([
    ["succeeded", null, "incomplete"],
    ["cancelled", "github_review_superseded", "superseded"],
  ] as const)("an exhausted check whose own run %s settles only its own review, locally, and tells the person", async (runStatus, code, state) => {
    const f = await admittedReview();
    const d = await f.admit();
    const { end } = await d.startRun();
    await exhaust(f, d);
    // The run is still live: nothing is settled yet.
    await settleGitHubReviewProjection(db);
    expect((await d.read()).state).toBe("queued");
    await end(runStatus, code);
    const calls = f.calls.length;
    // The projection's own repair (what its worker and the publication maintenance run).
    await settleGitHubReviewProjection(db);
    expect(await d.read()).toMatchObject({ state, assessment: null });
    const notices = await d.notices();
    expect(notices).toHaveLength(1);
    // A superseded review (a push replaced it) says so and never asks for another review.
    if (state === "superseded") {
      expect(notices[0].body).toBe("This review was superseded before it completed.");
      expect(notices[0].body).not.toContain("Ask for a new review");
    } else expect(notices[0].body).toContain("after 8 attempts");
    // No GitHub write, no re-armed check, and no ninth attempt from a stale dequeue of the same action.
    if ("dispatch" in f.worker) await f.worker.dispatch((await d.action()).id);
    await d.pass();
    expect(f.calls).toHaveLength(calls);
    expect(await d.action()).toMatchObject({ status: "failed", result: { attempts: 8, retryable: false } });
    // Repeating the repair settles nothing twice and writes no second notice.
    await settleGitHubReviewProjection(db);
    expect(await d.notices()).toHaveLength(notices.length);
  });

  it("the eighth attempt wakes the real projection work, which settles the review whose run already ended", async () => {
    const f = await admittedReview();
    const d = await f.admit();
    const { end } = await d.startRun();
    await end("succeeded");
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
    try {
      await registerGitHubReviewProjectionWork(db, coordinator, () => true).ready;
      await exhaust(f, d);
      await expect.poll(async () => (await d.read()).state, { timeout: 10_000 }).toBe("incomplete");
      expect((await d.notices()).map(n => n.body).join("\n")).toContain("after 8 attempts");
      expect(errors).toEqual([]);
    } finally { await coordinator.stop(); }
  });

  it("a run that ends after the eighth attempt wakes the settlement for its own task, with no repair called", async () => {
    const f = await admittedReview();
    const d = await f.admit();
    const { end } = await d.startRun();
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
    try {
      await registerGitHubReviewProjectionWork(db, coordinator, () => true).ready;
      await exhaust(f, d);
      await heldWork(coordinator);
      expect((await d.read()).state).toBe("queued");
      await end("succeeded");
      await expect.poll(async () => (await d.read()).state, { timeout: 10_000 }).toBe("incomplete");
      expect(errors).toEqual([]);
    } finally { await coordinator.stop(); }
  });

  it("keeps the claimed wake's deadline across an unrelated run, an endpoint refresh and a restart", async () => {
    const f = await admittedReview();
    const d = await f.admit();
    const { end, settleWake } = await d.startRun();
    let p = projection();
    try {
      await p.work.ready;
      await exhaust(f, d);
      await end("succeeded", null, { settleWake: false });
      await heldWork(p.coordinator);
      const due = p.coordinator.nextWakeAt()!;
      const [other] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.assignedAgentId,
        status: "succeeded", runtimeMode: "legacy", finishedAt: new Date(), contextSnapshot: { taskId: randomUUID() } }).returning();
      await db.transaction(tx => notifyChatRunMilestones(tx, { companyId: f.companyId, runId: other.id }));
      await heldWork(p.coordinator);
      expect(p.coordinator.nextWakeAt()).toBe(due);
      await db.transaction(tx => notifyGitHubReviewProjection(tx, { companyId: f.companyId, endpointId: f.endpoint.id }));
      await heldWork(p.coordinator);
      expect(p.coordinator.nextWakeAt()).toBe(due);
      await p.stop();
      vi.useFakeTimers({ toFake: ["Date", "setTimeout", "clearTimeout"], shouldAdvanceTime: true });
      p = projection();
      await p.work.ready;
      expect(p.coordinator.nextWakeAt()).toBe(due);
      expect((await d.read()).state).toBe("queued");
      // Separate wake completion commit, no notification. Run only the saved deadline.
      await settleWake();
      await vi.advanceTimersByTimeAsync(due - Date.now() + 1);
      await settledWork(p.coordinator);
      expect((await d.read()).state).toBe("incomplete");
      expect(await d.notices()).toHaveLength(1);
    } finally { await p.stop(); vi.useRealTimers(); }
  });

  it("a late milestone cannot extend the total recheck budget; later events still settle", async () => {
    const f = await admittedReview();
    const d = await f.admit();
    const r = await d.startRun();
    await r.end("succeeded", null, { settleWake: false });
    await d.cancel();
    const endAt = (await d.action()).updatedAt.getTime() + 1_800_000;
    vi.useFakeTimers({ toFake: ["Date", "setTimeout", "clearTimeout"], shouldAdvanceTime: true });
    vi.setSystemTime(endAt - 20_000);
    const p = projection();
    try {
      await p.work.ready;
      await heldWork(p.coordinator);
      const milestone = () => db.transaction(tx => notifyChatRunMilestones(tx, { companyId: f.companyId, runId: r.run.id }));
      await milestone();
      await heldWork(p.coordinator);
      expect(p.coordinator.nextWakeAt()).toBe(endAt);
      await vi.advanceTimersByTimeAsync(21_000);
      await settledWork(p.coordinator);
      await milestone();
      await settledWork(p.coordinator);
      expect((await d.read()).state).toBe("queued");
      await r.settleWake();
      await milestone();
      await settledWork(p.coordinator);
      expect((await d.read()).state).toBe("incomplete");
    } finally { await p.stop(); vi.useRealTimers(); }
  });

  it("dispatch cancels on connection_changed after the real run failed and wakes settlement", async () => {
    const f = await admittedReview({ execute: true });
    const d = await realFailedRun(f);
    const p = projection();
    try {
      await p.work.ready;
      await settledWork(p.coordinator);
      expect((await d.read()).state).toBe("queued");
      await d.cancel();
      await settledWork(p.coordinator);
      expect((await d.read()).state).toBe("error");
      expect(await d.notices()).toHaveLength(1);
    } finally { await p.stop(); }
  });

  it("never supersedes an older delivery's live unclaimed review when its check is exhausted beside a newer one", async () => {
    const f = await admittedReview();
    const a = await f.admit();
    await a.startRun();
    const b = await f.admit();
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
    try {
      // The first '*' pass after start runs the supersede repair: it must not supersede A under its live run.
      await registerGitHubReviewProjectionWork(db, coordinator, () => true).ready;
      await settledWork(coordinator);
      expect((await a.read()).state).toBe("queued");
      await exhaust(f, a);
      await heldWork(coordinator);
      expect((await a.read()).state).toBe("queued");
      expect(await a.notices()).toHaveLength(0);
      expect((await b.read()).assessment).toBeNull();
    } finally { await coordinator.stop(); }
  });

  it.each([true, false])("matches the earlier comment of a coalesced run (live: %s)", async live => {
    const f = await admittedReview();
    const d = await f.admit();
    const r = await d.startRun();
    const [later] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: d.review.issueId,
      authorAgentId: f.assignedAgentId, body: "another input" }).returning();
    const merged = mergeCoalescedContextSnapshot(r.run.contextSnapshot, { issueId: d.review.issueId,
      wakeCommentId: later.id, wakeCommentIds: [later.id] });
    expect(merged.wakeCommentIds).toEqual([r.run.contextSnapshot!.wakeCommentId, later.id]);
    await db.update(heartbeatRuns).set({ contextSnapshot: merged, runtimeMode: "legacy" }).where(eq(heartbeatRuns.id, r.run.id));
    if (live) await f.admit();
    else { await exhaust(f, d); await r.end("succeeded"); }
    // Exercise the comment fallback, not just receipt.run_id.
    await db.update(agentWakeupRequests).set({ runId: null }).where(eq(agentWakeupRequests.id, r.run.wakeupRequestId!));
    const p = projection();
    try {
      await p.work.ready;
      await settledWork(p.coordinator);
      expect((await d.read()).state).toBe(live ? "queued" : "incomplete");
      expect(await d.notices()).toHaveLength(live ? 0 : 1);
    } finally { await p.stop(); }
  });

  it("the receipt identifies a run without a wake comment even after the connection changes", async () => {
    const f = await admittedReview();
    const d = await f.admit();
    const r = await d.startRun();
    await db.update(heartbeatRuns).set({ contextSnapshot: { taskId: d.review.issueId } }).where(eq(heartbeatRuns.id, r.run.id));
    await d.cancel();
    const p = projection();
    try {
      await p.work.ready;
      await heldWork(p.coordinator);
      expect((await d.read()).state).toBe("queued");
      await r.end("succeeded");
      await settledWork(p.coordinator);
      expect((await d.read()).state).toBe("incomplete");
      expect(await d.notices()).toHaveLength(1);
    } finally { await p.stop(); }
  });

  it("settles the manual begin_review check after the bound run fails", async () => {
    const f = await rev.reviewBotFixture();
    await realHeartbeat(f, false);
    const head = "b".repeat(40);
    f.setSupplementalProviderFetch(async (input, init) => {
      const url = String(input);
      if (url.endsWith("/pulls/418")) return Response.json({ number: 418, state: "open", draft: false, head: { sha: head },
        base: { sha: "a".repeat(40), ref: "master" }, user: { id: 42, login: "octocat", type: "User" }, labels: [] });
      if (url.includes("/files?")) return Response.json([{ filename: "src/math.ts", status: "modified", patch: "@@ -1 +1 @@\n-old\n+new" }]);
      if (url.includes("/check-runs?")) return Response.json({ check_runs: [] });
      if (url.includes("/check-runs") && init?.method)
        return Response.json({ id: 419, external_id: JSON.parse(String(init.body)).external_id, html_url: "https://github.com/checks/419" });
      return undefined;
    });
    // A person mentions the bot on the pull request: the real wakeup writes the receipt and queues the run.
    await h.deliverMessage({ callbacks: f.callbacks, endpointId: f.endpoint.id, provider: "github",
      thread: makeThread({ channelId: "paperclipai/paperclip", id: "github:paperclipai/paperclip:418" }).thread, trigger: "mention",
      message: makeMessage({ id: "41801", text: "Please review", userId: "42", userName: "octocat", mentioned: true }) });
    const [conversation] = await h.readChatConversationsByEndpointId(f.endpoint.id);
    const [receipt] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${conversation!.issueId}`));
    expect(receipt?.runId).toBeTruthy();
    // The scheduler starts that run (seeded transition), and the run begins the review itself.
    const [run] = await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date(), runtimeMode: "native" })
      .where(eq(heartbeatRuns.id, receipt!.runId!)).returning();
    await db.update(agentWakeupRequests).set({ status: "claimed", claimedAt: new Date() }).where(eq(agentWakeupRequests.id, receipt!.id));
    await githubChatReviewService(db, f.providerFetch).execute({ companyId: f.companyId, agentId: f.assignedAgentId,
      issueId: conversation!.issueId, runId: run!.id }, "begin_review", { reviewedCommit: head });
    const [review] = await db.select().from(chatGitHubReviews).where(eq(chatGitHubReviews.endpointId, f.endpoint.id));
    expect(review.deliveryId).toBe(`run:${run!.id}:${review.headSha}`);
    const [check] = await db.select().from(chatActions).where(and(eq(chatActions.endpointId, f.endpoint.id),
      eq(chatActions.kind, "github_review_check")));
    f.setSupplementalProviderFetch(async () => Response.json({ message: "refused" }, { status: 401 }));
    const worker = githubReviewCheckService(db, f.providerFetch);
    for (let i = 0; i < 8; i++) {
      await db.update(chatActions).set({ result: sql`coalesce(result, '{}'::jsonb) || '{"retryAt":"1970-01-01T00:00:00Z"}'::jsonb` })
        .where(eq(chatActions.id, check.id));
      if ("dispatch" in worker) await worker.dispatch(check.id);
      else await (worker as { processPending(): Promise<void> }).processPending();
    }
    const [ended] = await db.select().from(chatActions).where(eq(chatActions.id, check.id));
    expect(ended.result).toMatchObject({ attempts: 8, retryable: false });
    await db.transaction(async tx => {
      await notifyChatRunMilestones(tx, { companyId: f.companyId, runId: run!.id, issueId: review.issueId });
      await tx.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run!.id));
      await tx.update(agentWakeupRequests).set({ status: "completed", finishedAt: new Date() })
        .where(eq(agentWakeupRequests.id, receipt!.id));
    });
    await settleGitHubReviewProjection(db);
    const [after] = await db.select().from(chatGitHubReviews).where(eq(chatGitHubReviews.id, review.id));
    expect(after.state).toBe("error");
    expect(await db.select().from(issueComments).where(and(eq(issueComments.issueId, review.issueId),
      eq(issueComments.authorType, "system")))).toHaveLength(1);
  });

  it.each([false, true])("protects a deferred wake until its terminal decline commits (silent: %s)", async silent => {
    const f = await admittedReview();
    const d = await f.admit();
    const inbound = await d.withoutRun();
    const [wake] = await db.update(agentWakeupRequests).set({ status: "deferred_issue_execution",
      ...(silent ? { createdAt: new Date(Date.now() - 25 * 60 * 60_000) } : {}) })
      .where(eq(agentWakeupRequests.id, inbound.id)).returning();
    expect(wake.runId).toBeNull();
    await exhaust(f, d);
    const p = projection();
    try {
      await p.work.ready;
      await heldWork(p.coordinator);
      expect((await d.read()).state).toBe("queued");
      const scope = { companyId: f.companyId, issueId: d.review.issueId, requestId: wake.id };
      await expect(db.transaction(async tx => {
        await recordDeferredChatWakeDecline(tx as unknown as TestDb, scope, { settle: "task_closed" });
        throw new Error("rollback");
      })).rejects.toThrow("rollback");
      await heldWork(p.coordinator);
      expect((await d.read()).state).toBe("queued");
      expect(await recordDeferredChatWakeDecline(db, scope, { settle: "task_closed" })).toMatchObject({ outcome: "settled", silent });
      await settledWork(p.coordinator);
      expect((await d.read()).state).toBe("error");
      expect(await d.notices()).toHaveLength(1);
    } finally { await p.stop(); }
  });

  it("startup pages past held reviews without starving a later eligible row", async () => {
    const f = await admittedReview();
    const d = await f.admit();
    const { end } = await d.startRun();
    await end("succeeded");
    await d.cancel();
    const companyId = f.companyId, agentId = f.assignedAgentId;
    const blockers = Array.from({ length: 101 }, (_, i) => ({ issueId: randomUUID(), runId: randomUUID(), eventId: randomUUID(), i }));
    await db.insert(issues).values(blockers.map(b => ({ id: b.issueId, title: "other PR", companyId })));
    await db.insert(heartbeatRuns).values(blockers.map(b => ({ id: b.runId, companyId, agentId, status: "succeeded",
      runtimeMode: "legacy" as const, finishedAt: new Date(), contextSnapshot: { issueId: b.issueId } })));
    await db.insert(agentWakeupRequests).values(blockers.map(b => ({ companyId, agentId, source: "automation",
      status: "deferred_issue_execution", payload: { issueId: b.issueId }, requestedByActorType: "system", requestedByActorId: "test" })));
    const check = await d.action();
    await db.insert(chatActions).values(blockers.map(b => ({ ...check, id: randomUUID(), providerActionId: `github-check:${b.eventId}`,
      payload: { ...check.payload, event: { ...d.review.event, pullNumber: 100 + b.i, deliveryId: b.eventId } } })));
    await db.insert(chatGitHubReviews).values(blockers.map(b => ({ ...d.review,
      id: `00000000-0000-0000-0000-${String(b.i).padStart(12, "0")}`, issueId: b.issueId, runId: b.runId,
      deliveryId: randomUUID(), pullNumber: 100 + b.i, event: { ...d.review.event, pullNumber: 100 + b.i, deliveryId: b.eventId },
      updatedAt: new Date(Date.now() - 60_000 - b.i) })));
    // An unrelated live run with a populated issue column must not hold the ready row.
    await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", runtimeMode: "legacy", issueId: blockers[0].issueId });
    const p = projection();
    try {
      await p.work.ready;
      await expect.poll(async () => (await d.read()).state, { timeout: 10_000 }).toBe("incomplete");
      await heldWork(p.coordinator);
      expect(await d.notices()).toHaveLength(1);
      expect(await db.select().from(chatGitHubReviews).where(and(eq(chatGitHubReviews.companyId, companyId),
        eq(chatGitHubReviews.state, "queued")))).toHaveLength(blockers.length);
    } finally { await p.stop(); }
  });

  it("a disabled coordinator never starts settlement", async () => {
    const f = await admittedReview();
    const d = await f.admit();
    await (await d.startRun()).end("succeeded");
    await d.cancel();
    vi.useFakeTimers({ toFake: ["setInterval", "clearInterval"] });
    const p = projection(false);
    try {
      await p.work.ready;
      await vi.advanceTimersByTimeAsync(240_000);
      await settledWork(p.coordinator);
      expect((await d.read()).state).toBe("queued");
      expect(await d.notices()).toHaveLength(0);
    } finally { await p.stop(); vi.useRealTimers(); }
  });

  it.each([false, true])("stop joins a blocked settler and the issue lock protects a late run (%s)", async lateRun => {
    const f = await admittedReview();
    const d = await f.admit();
    await (await d.startRun()).end("succeeded");
    await d.cancel();
    const jobs: Promise<void>[] = [];
    let stopped = false;
    await db.transaction(async tx => {
      await tx.execute(sql`select id from issues where id = ${d.review.issueId} for update`);
      const p = projection();
      jobs.push(settleGitHubReviewProjection(db, d.review.id));
      try {
        await expect.poll(async () => Number((await db.execute(sql`select count(*) n from pg_stat_activity
          where datname = current_database() and state = 'active' and wait_event_type = 'Lock'
          and query ilike '%for update of i%'`))[0].n), { timeout: 8000 }).toBeGreaterThanOrEqual(2);
      } finally { jobs.push(p.stop().then(() => { stopped = true; })); }
      if (lateRun) await tx.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.assignedAgentId,
        status: "running", runtimeMode: "native", contextSnapshot: { taskId: d.review.issueId } });
      expect((await d.read()).state).toBe("queued");
      expect(stopped).toBe(false);
    });
    await Promise.all(jobs);
    expect(stopped).toBe(true);
    expect((await d.read()).state).toBe(lateRun ? "queued" : "incomplete");
    expect(await d.notices()).toHaveLength(lateRun ? 0 : 1);
  });

  it("protects pending wakes under each supported task binding", async () => {
    const f = await admittedReview();
    const d = await f.admit();
    await (await d.startRun()).end("succeeded");
    await d.cancel();
    const issueId = d.review.issueId;
    for (const payload of [{ issueId }, { taskId: issueId }, { _paperclipWakeContext: { issueId } },
      { _paperclipWakeContext: { taskId: issueId } }]) {
      const [other] = await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.assignedAgentId,
        source: "automation", status: "queued", payload, requestedByActorType: "system", requestedByActorId: "test" }).returning();
      await settleGitHubReviewProjection(db);
      expect((await d.read()).state).toBe("queued");
      await db.update(agentWakeupRequests).set({ status: "completed" }).where(eq(agentWakeupRequests.id, other.id));
    }
    await settleGitHubReviewProjection(db);
    expect((await d.read()).state).toBe("incomplete");
  });

  it("leaves the review untouched while a run bound to its task only by taskId is live", async () => {
    const f = await admittedReview();
    const d = await f.admit();
    const { end } = await d.startRun();
    await exhaust(f, d);
    await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.assignedAgentId, status: "running",
      runtimeMode: "native", startedAt: new Date(), contextSnapshot: { taskId: d.review.issueId } });
    await end("succeeded");
    await settleGitHubReviewProjection(db);
    expect((await d.read()).state).toBe("queued");
    expect(await d.notices()).toHaveLength(0);
  });

  it("leaves the review untouched while its own run, linked but unclaimed, is still live", async () => {
    const f = await admittedReview();
    const d = await f.admit();
    const { run } = await d.startRun();
    await exhaust(f, d);
    await settleGitHubReviewProjection(db);
    expect(await d.read()).toMatchObject({ state: "queued", runId: null });
    expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id)))[0]!.status).toBe("running");
    expect(await d.notices()).toHaveLength(0);
  });

  it("leaves the review untouched when neither its run nor its receipt can be found", async () => {
    const f = await admittedReview();
    const d = await f.admit();
    await d.withoutRun();
    await db.delete(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId));
    await exhaust(f, d);
    await settleGitHubReviewProjection(db);
    expect((await d.read()).state).toBe("queued");
    expect(await d.notices()).toHaveLength(0);
  });

  it("a newer delivery steered into the same run and assessed supersedes the older review instead of failing it", async () => {
    const f = await admittedReview();
    const a = await f.admit();
    const { run, end } = await a.startRun();
    const b = await f.admit();
    // B's wake is steered into A's running review: its receipt is answered by A's run.
    await db.update(agentWakeupRequests).set({ status: "completed", runId: run.id, finishedAt: new Date() })
      .where(and(eq(agentWakeupRequests.companyId, f.companyId), sql`${agentWakeupRequests.payload}->>'issueId' = ${b.review.issueId}`,
        sql`${agentWakeupRequests.id} <> ${run.wakeupRequestId}`));
    await exhaust(f, a);
    await db.update(chatGitHubReviews).set({ state: "completed", conclusion: "success",
      assessment: { complete: true, rating: 5, summary: "ok", findings: [] } as never }).where(eq(chatGitHubReviews.id, b.review.id));
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
    try {
      await registerGitHubReviewProjectionWork(db, coordinator, () => true).ready;
      const before = (await a.notices()).length;
      await end("succeeded");
      await expect.poll(async () => (await a.read()).state, { timeout: 10_000 }).toBe("superseded");
      // B's assessment speaks for the pull request: settling A posts nothing (no "Ask for a new review").
      await settledWork(coordinator);
      expect(await a.notices()).toHaveLength(before);
      expect(errors).toEqual([]);
    } finally { await coordinator.stop(); }
  });

  it("the real heartbeat lifecycle: the delivery's real run fails, the check exhausts, the review settles as error", async () => {
    const f = await admittedReview({ execute: true });
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
    try {
      await registerGitHubReviewProjectionWork(db, coordinator, () => true).ready;
      const d = await realFailedRun(f);
      expect((await d.read()).state).toBe("queued");
      await exhaust(f, d);
      await expect.poll(async () => (await d.read()).state, { timeout: 10_000 }).toBe("error");
      expect(await d.read()).toMatchObject({ state: "error", assessment: null });
      const notices = await d.notices();
      expect(notices).toHaveLength(1);
      expect(notices[0]!.body).toContain("after 8 attempts");
      // No GitHub write, no re-armed check, and no ninth attempt from a stale dequeue of the same action.
      const calls = f.calls.length;
      await f.worker.dispatch((await d.action()).id);
      await d.pass();
      expect(f.calls).toHaveLength(calls);
      expect(await d.action()).toMatchObject({ status: "failed", result: { attempts: 8, retryable: false } });
      // Repeating the repair settles nothing twice and writes no second notice.
      await settleGitHubReviewProjection(db);
      expect(await d.notices()).toHaveLength(1);
      expect(errors).toEqual([]);
    } finally { await coordinator.stop(); }
  });

  it.each(["cancelled", "ran"] as const)("a coalesced rider's receipt with no run resolves through the wake it merged into (%s)", async outcome => {
    const f = await admittedReview();
    const d = await f.admit();
    const rider = await d.withoutRun();
    // The delivery's wake merged into a deferred wake of the same task: the rider stays coalesced with no run.
    const [owner] = await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.assignedAgentId,
      source: "automation", status: "deferred_issue_execution", payload: { issueId: d.review.issueId },
      requestedByActorType: "system", requestedByActorId: "test" }).returning();
    await db.update(agentWakeupRequests).set({ status: "coalesced", runId: null,
      payload: sql`coalesce(${agentWakeupRequests.payload}, '{}'::jsonb) || ${JSON.stringify({ coalescedIntoWakeupRequestId: owner!.id })}::jsonb` })
      .where(eq(agentWakeupRequests.id, rider!.id));
    await exhaust(f, d);
    await settleGitHubReviewProjection(db);
    expect((await d.read()).state).toBe("queued");
    if (outcome === "cancelled") {
      await db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: new Date() }).where(eq(agentWakeupRequests.id, owner!.id));
    } else {
      const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.assignedAgentId, status: "failed",
        runtimeMode: "native", finishedAt: new Date(), wakeupRequestId: owner!.id, contextSnapshot: { issueId: d.review.issueId } }).returning();
      await db.update(agentWakeupRequests).set({ status: "completed", runId: run!.id, finishedAt: new Date() })
        .where(eq(agentWakeupRequests.id, owner!.id));
    }
    await settleGitHubReviewProjection(db);
    expect((await d.read()).state).toBe("error");
  });

  it("a delivery coalesced behind a direct-adapter run settles once a person's Stop cancels the wake it merged into", async () => {
    const f = await admittedReview();
    const { heartbeatService } = await import("../../services/heartbeat.js");
    const { settleStartupStop } = await import("../../services/person-stop-before-turn.js");
    const { agents } = await import("@paperclipai/db");
    // A Codex bot (a supported bot runtime) runs on the direct adapter, so its runs are legacy mode, and a later
    // delivery may join the task's saved wake (inbound-steering.ts allows run coalescing only behind a legacy run).
    await db.update(agents).set({ adapterType: "codex_local" }).where(eq(agents.id, f.assignedAgentId));
    const a = await f.admit();
    const { run } = await a.startRun();
    await db.update(heartbeatRuns).set({ runtimeMode: "legacy" }).where(eq(heartbeatRuns.id, run.id));
    await db.update(issues).set({ executionRunId: run.id, assigneeAgentId: f.assignedAgentId }).where(eq(issues.id, a.review.issueId));
    // Later deliveries go through the real wake queue.
    (f as unknown as { wakeup: { mockImplementation(fn: unknown): void } }).wakeup.mockImplementation(heartbeatService(db).wakeup);
    const b = await f.admit();
    const c = await f.admit();
    const receipt = async (d: typeof b) => (await db.select().from(agentWakeupRequests).innerJoin(chatActions, and(
      eq(chatActions.id, agentWakeupRequests.id), eq(chatActions.kind, "inbound_wakeup")))
      .where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(chatActions.deliveryId, d.review.deliveryId))))[0]?.agent_wakeup_requests;
    const owner = await receipt(b);
    expect(owner).toMatchObject({ status: "deferred_issue_execution", runId: null });
    // C's wake merged into B's saved wake: its own receipt is coalesced, with no run, and names B's wake.
    expect(await receipt(c)).toMatchObject({ status: "coalesced", runId: null, payload: { coalescedIntoWakeupRequestId: owner!.id } });
    await exhaust(f, b);
    await exhaust(f, c);
    // The person stops A before its first turn: Stop returns the queued messages, which cancels B's saved wake
    // (it never runs), and the route then cancels the stopped run.
    const [current] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id));
    expect(await settleStartupStop(db, current!, { pressedAt: new Date().toISOString(), userId: "owner-user" })).not.toBeNull();
    await heartbeatService(db).cancelRun(run.id);
    expect(await receipt(b)).toMatchObject({ status: "cancelled", runId: null });
    expect(await receipt(c)).toMatchObject({ status: "coalesced", runId: null });
    await settleGitHubReviewProjection(db);
    // Nothing is owed any more for C: it settles through the wake it merged into instead of staying queued.
    expect((await c.read()).state).toBe("error");
    expect((await c.notices()).map(n => n.body).join("\n")).toContain("after 8 attempts");
  });

  it.each([
    ["the receipt", "receipt", "incomplete"],
    ["an early check's observed binding", "binding", "incomplete"],
    ["the receipt, but the retry carries only a newer message", "newer-input", "error"],
  ] as const)("a run that fails before claiming its review is judged through %s by the retry that carries its input",
    async (_label, variant, state) => {
    const f = await admittedReview();
    const d = await f.admit();
    const { run, end } = await d.startRun();
    if (variant === "binding") {
      // A successful early poll of the check observes the running review's run and saves it on the row.
      await d.pass();
      expect(await d.read()).toMatchObject({ runId: run.id, assessment: null });
    }
    await end("failed", "adapter_failed");
    // Heartbeat's real bounded retry: a new run with its own wake, retry_of_run_id naming the failed run.
    const scheduled = await heartbeatService(db).scheduleBoundedRetry(run.id) as { outcome: string; run?: { id: string } };
    expect(scheduled).toMatchObject({ outcome: "scheduled" });
    const [retry] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, run.id));
    expect(retry).toMatchObject({ id: scheduled.run!.id, status: "scheduled_retry" });
    if (variant === "newer-input") {
      // A Task Retry may pick only a newer pending message; heartbeat still names the failed run as its origin.
      await db.update(heartbeatRuns).set({ contextSnapshot: { ...retry!.contextSnapshot, wakeCommentId: randomUUID(),
        wakeCommentIds: [randomUUID()] } }).where(eq(heartbeatRuns.id, retry!.id));
    }
    await exhaust(f, d);
    await settleGitHubReviewProjection(db);
    // The retry is still on the task: nothing settles while it waits.
    expect((await d.read()).state).toBe(variant === "binding" ? "running" : "queued");
    // The scheduler starts the retry and it ends without beginning or submitting the review.
    await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(eq(heartbeatRuns.id, retry!.id));
    await db.transaction(async tx => {
      await tx.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, retry!.id));
      await tx.update(agentWakeupRequests).set({ status: "completed", finishedAt: new Date() })
        .where(eq(agentWakeupRequests.id, retry!.wakeupRequestId!));
      await notifyChatRunMilestones(tx, { companyId: f.companyId, runId: retry!.id, issueId: d.review.issueId });
    });
    await settleGitHubReviewProjection(db);
    // Judged by the retry only when it carried this delivery's input; otherwise by the failed first attempt.
    expect((await d.read()).state).toBe(state);
    expect(await d.notices()).toHaveLength(1);
  });

  it("never settles a review whose check is still retrying", async () => {
    const f = await admittedReview();
    const d = await f.admit();
    const { end } = await d.startRun();
    f.setOutage(401);
    await d.pass();
    await end("succeeded");
    await settleGitHubReviewProjection(db);
    expect((await d.read()).state).toBe("queued");
    expect(await d.action()).toMatchObject({ status: "failed", result: { attempts: 1, retryable: true } });
  });
});
