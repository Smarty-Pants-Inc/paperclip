import { randomUUID } from "node:crypto";
import { and, desc, eq, inArray, sql } from "drizzle-orm";
import { beforeAll, describe, expect, it, vi } from "vitest";
import { agentWakeupRequests, chatActions, chatDeliveries, chatEndpoints, chatGitHubReviews, chatMessageLinks, heartbeatRuns, issues } from "@paperclipai/db";
import type { ChatChannelService } from "../../services/chat-channels.js";
import { githubReviewCheckService } from "../../services/chat-github-checks.js";
import { githubChatReviewService } from "../../services/chat-github-reviews.js";
import { idleChatHistoryChecks } from "../../services/chat-channels/idle-history-proof.js";
import { DEFERRED_CHAT_WAKE_RETRY_DELAYS_MS, recordDeferredChatWakeDecline } from "../../services/durable-chat-wakeup.js";
import { HttpError } from "../../errors.js";
import { type TestDb, FakeChatSdkRuntime, describeEmbeddedPostgres } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

// A review starts only from a pull_request delivery. The review sweep reads each
// enabled repository's open pull requests and starts a review for an admitted
// head that has none, on the path a synchronize delivery takes. Real server
// service, real webhook entry point and sweep tick, real PostgreSQL; GitHub is
// faked only at its HTTP boundary.
const GRACE_MS = 15 * 60_000;
const REPOSITORY = { id: 97531, full_name: "paperclipai/paperclip", name: "paperclip", owner: { id: 1357, login: "paperclipai" } };

describeEmbeddedPostgres("chat channels: github review sweep", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });
  const gh = createGitHubHarness(h);
  const reviews = createGitHubReviewHarness(h, gh);

  type Pull = { number: number; title: string; body: string; draft: boolean; base: { sha: string; ref: string };
    head: { sha: string; ref: string; repo: { full_name: string } }; user: { id: number; login: string; type: string };
    labels: Array<{ name: string }>; updated_at: string };
  const pull = (number: number, head: string, overrides: Partial<Pull> = {}): Pull => ({
    number, title: `Change ${number}`, body: "", draft: false, base: { sha: "a".repeat(40), ref: "master" },
    head: { sha: head, ref: `change/${number}`, repo: { full_name: REPOSITORY.full_name } }, user: { id: 42, login: "octocat", type: "User" },
    labels: [], updated_at: new Date().toISOString(), ...overrides,
  });
  const HOUR_MS = 60 * 60_000;
  const ago = (ms: number) => new Date(Date.now() - ms).toISOString();

  /** GitHub's side of the sweep and of the review check: open pull requests, one pull, check runs. */
  function fakeGitHub(f: { setSupplementalProviderFetch(value: (input: string | URL | Request, init?: RequestInit) =>
    Promise<Response | undefined>): void }, fallback?: (input: string | URL | Request, init?: RequestInit) => Promise<Response | undefined>) {
    let open: Pull[] = [];
    const checkWrites: Array<Record<string, unknown>> = [];
    const listReads: string[] = [];
    // A head was pushed when its pull request was last updated, unless a case says otherwise.
    const pushed = new Map<string, string>();
    const pushReads: string[] = [];
    f.setSupplementalProviderFetch(async (input, init) => {
      const url = new URL(String(input));
      const method = init?.method ?? "GET";
      if (url.pathname === "/repos/paperclipai/paperclip/pulls" && method === "GET") {
        listReads.push(url.search);
        const page = Number(url.searchParams.get("page")), size = Number(url.searchParams.get("per_page"));
        return Response.json(open.slice((page - 1) * size, page * size));
      }
      const one = /^\/repos\/paperclipai\/paperclip\/pulls\/([0-9]+)$/.exec(url.pathname);
      if (one && method === "GET") {
        const found = open.find(row => row.number === Number(one[1]));
        if (found) return Response.json({ ...found, state: "open" });
      }
      if (url.pathname === "/repos/paperclipai/paperclip/activity" && method === "GET") {
        const ref = url.searchParams.get("ref");
        const found = open.find(row => `refs/heads/${row.head.ref}` === ref);
        if (!found) return Response.json([]);
        pushReads.push(found.head.sha);
        const timestamp = pushed.get(found.head.sha) ?? found.updated_at;
        if (timestamp === "unreadable") return Response.json({ message: "Not Found" }, { status: 404 });
        // Newest first: the push of the head, then the one that made the branch.
        // An "unlisted" head's push lies behind the lines GitHub returns.
        return Response.json([...(timestamp === "unlisted" ? [] : [{ activity_type: "push", ref, before: "b".repeat(40), after: found.head.sha, timestamp }]),
          { activity_type: "branch_creation", ref, before: "0".repeat(40), after: "b".repeat(40), timestamp: "2020-01-01T00:00:00Z" }]);
      }
      // A commit's own date, from a committer whose clock runs an hour ahead: a sweep that goes by it takes old heads.
      const commit = /^\/repos\/paperclipai\/paperclip\/git\/commits\/([0-9a-f]{40})$/.exec(url.pathname)?.[1];
      if (commit && method === "GET") return Response.json({ sha: commit, committer: { date: new Date(Date.now() + HOUR_MS).toISOString() } });
      if (/^\/repos\/paperclipai\/paperclip\/commits\/[0-9a-f]{40}\/check-runs$/.test(url.pathname) && method === "GET")
        return Response.json({ check_runs: [] });
      if (url.pathname === "/repos/paperclipai/paperclip/check-runs" && method === "POST") {
        checkWrites.push(JSON.parse(String(init!.body)));
        return Response.json({ id: 7000 + checkWrites.length, html_url: `https://github.com/checks/${7000 + checkWrites.length}` });
      }
      return fallback?.(input, init);
    });
    return { checkWrites, listReads, pushed, pushReads, setOpen: (value: Pull[]) => { open = value; } };
  }

  async function fixture(defaults: Record<string, unknown> = {}) {
    const f = await reviews.reviewBotFixture();
    if (Object.keys(defaults).length) {
      const config = await f.management.configuration(f.endpoint.id, "owner-user");
      await f.management.saveConfiguration(f.endpoint.id, { expectedRevision: config.revision,
        configuration: { ...config.configuration, defaults: { ...config.configuration.defaults, ...defaults } } }, "owner-user");
    }
    const github = fakeGitHub(f);
    return { ...f, ...github, ...helpers(f) };
  }

  /** A connection whose sweep was first switched on before the case's pull requests were pushed. */
  async function sweptFixture(defaults: Record<string, unknown> = {}) {
    const f = await fixture(defaults);
    expect(await f.sweep(Date.now())).toEqual({ started: 0 });
    f.listReads.length = 0;
    return f;
  }

  function helpers(f: { companyId: string; endpoint: { id: string; publicId: string }; webhookSecret: string;
    service: ChatChannelService }) {
    const reviewsOf = (number: number, head: string) => db.select().from(chatGitHubReviews).where(and(
      eq(chatGitHubReviews.endpointId, f.endpoint.id), eq(chatGitHubReviews.pullNumber, number),
      eq(chatGitHubReviews.headSha, head)));
    const checkActionsOf = async (head: string) => (await db.select().from(chatActions).where(and(
      eq(chatActions.endpointId, f.endpoint.id), eq(chatActions.kind, "github_review_check"))))
      .filter(row => (row.payload.event as { headSha: string }).headSha === head);
    const sweepLines = () => db.select().from(chatActions).where(and(
      eq(chatActions.endpointId, f.endpoint.id), eq(chatActions.kind, "github_review_sweep")));
    const sweep = (now: number) => f.service.processGitHubReviewSweep(now);
    const deliveries = async () => (await db.select().from(chatDeliveries).where(eq(chatDeliveries.endpointId, f.endpoint.id))).length;
    const deliver = async (action: "opened" | "synchronize" | "reopened", value: Pull) => {
      const response = await f.service.handleWebhook(f.endpoint.publicId, "github", gh.signedGitHubWebhookRequest({
        event: "pull_request", delivery: randomUUID(), webhookSecret: f.webhookSecret,
        payload: { action, installation: { id: 2468 }, repository: REPOSITORY, sender: { id: 42, login: "octocat" },
          pull_request: value },
      }));
      expect(response.status).toBeLessThan(300);
    };
    /** The review task's run ended with no assessment: its wake was taken by a run that failed. */
    const pending = () => db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, f.companyId),
      inArray(agentWakeupRequests.status, ["queued", "deferred_issue_execution", "claimed"])));
    // The review request's wake is recorded after its review row.
    const queuedWake = () => expect.poll(async () => (await pending()).length, { timeout: 10_000 }).toBeGreaterThan(0);
    const endRunsOf = async (issueId: string) => {
      await queuedWake();
      const waiting = await pending();
      const [endpoint] = await db.select().from(chatEndpoints).where(eq(chatEndpoints.id, f.endpoint.id));
      const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: endpoint!.assignedAgentId,
        status: "failed", contextSnapshot: { issueId }, startedAt: new Date(), finishedAt: new Date() }).returning();
      if (waiting.length) await db.update(agentWakeupRequests).set({ status: "completed", runId: run!.id, finishedAt: new Date() })
        .where(inArray(agentWakeupRequests.id, waiting.map(row => row.id)));
    };
    /** Moves the endpoint's sweep claims back in database time, as if that much time had passed since each. */
    const ageSweepClaims = (ms: number) => db.update(chatActions)
      .set({ createdAt: sql`${chatActions.createdAt} - ${`${ms} milliseconds`}::interval` })
      .where(and(eq(chatActions.endpointId, f.endpoint.id), eq(chatActions.kind, "github_review_sweep")));
    return { reviewsOf, checkActionsOf, sweepLines, sweep, deliveries, deliver, queuedWake, endRunsOf, ageSweepClaims };
  }

  it("starts one review for an eligible head that no delivery reached, with its check queued, and none on the next tick", async () => {
    const f = await sweptFixture();
    const head = "c".repeat(40);
    f.setOpen([pull(81, head)]);
    const t0 = Date.now();
    // First sight: inside the grace period nothing starts.
    expect(await f.sweep(t0)).toEqual({ started: 0 });
    expect(f.listReads).toEqual(["?state=open&per_page=100&page=1"]);
    expect(await f.reviewsOf(81, head)).toHaveLength(0);

    expect(await f.sweep(t0 + GRACE_MS)).toEqual({ started: 1 });
    await expect.poll(async () => (await f.reviewsOf(81, head)).length, { timeout: 10_000 }).toBe(1);
    const [review] = await f.reviewsOf(81, head);
    expect(review).toMatchObject({ state: "queued", assessment: null, event: expect.objectContaining({
      event: "synchronize", headSha: head, deliveryId: `review-sweep:97531:81:${head}:1` }) });
    const [check] = await f.checkActionsOf(head);
    expect(check).toMatchObject({ status: "received", payload: expect.objectContaining({ admitted: true }) });
    // The check shares the pull request's publication lease with the request's working comment, so its
    // worker may find the lease held; the worker runs again until it writes.
    const checks = githubReviewCheckService(db, f.providerFetch);
    await expect.poll(async () => { await checks.processPending(); return f.checkWrites.length; }, { timeout: 10_000 }).toBe(1);
    expect(f.checkWrites).toEqual([expect.objectContaining({ name: "Paperclip Review", head_sha: head,
      status: "in_progress", output: expect.objectContaining({ title: "Queued for agent" }) })]);
    expect((await db.select().from(chatActions).where(eq(chatActions.id, check!.id)))[0]!.result)
      .toMatchObject({ state: "queued" });

    // The review is queued: later ticks start nothing for this head.
    expect(await f.sweep(t0 + 3 * GRACE_MS)).toEqual({ started: 0 });
    expect(await f.reviewsOf(81, head)).toHaveLength(1);
    expect(await f.sweepLines()).toHaveLength(1);
    const activity = await f.service.listActivity(f.endpoint.id);
    expect(activity).toContainEqual(expect.objectContaining({ kind: "repair", status: "started",
      summary: "Paperclip Review started again by the review sweep",
      detail: expect.stringContaining(`paperclipai/paperclip#81 at ${head.slice(0, 12)}`) }));
  });

  it("starts a pull request refused for its base once its base changes with no event", async () => {
    const f = await sweptFixture({ targetBranches: ["main"] });
    const head = "d".repeat(40);
    const opened = pull(82, head, { base: { sha: "a".repeat(40), ref: "feature" } });
    f.setOpen([opened]);
    await f.deliver("opened", opened);
    await expect.poll(async () => (await f.checkActionsOf(head)).map(row => row.payload.reason), { timeout: 10_000 })
      .toEqual(["branch_excluded"]);
    const t0 = Date.now();
    expect(await f.sweep(t0)).toEqual({ started: 0 });
    expect(await f.reviewsOf(82, head)).toHaveLength(0);

    // Retargeted on GitHub: an `edited` event, which starts no review.
    f.setOpen([{ ...opened, base: { sha: "a".repeat(40), ref: "main" } }]);
    expect(await f.sweep(t0 + GRACE_MS)).toEqual({ started: 1 });
    await expect.poll(async () => (await f.reviewsOf(82, head)).length, { timeout: 10_000 }).toBe(1);
    expect((await f.reviewsOf(82, head))[0]!.event).toMatchObject({ baseBranch: "main", headSha: head });
    expect((await f.checkActionsOf(head)).map(row => row.payload.admitted).sort()).toEqual([false, true]);
  });

  it("starts an admitted review again once its run ended with no assessment, at most three times, 15 minutes of database time apart", async () => {
    const f = await sweptFixture();
    const head = "e".repeat(40);
    const value = pull(83, head);
    f.setOpen([value]);
    await f.deliver("synchronize", value);
    await expect.poll(async () => (await f.reviewsOf(83, head)).length, { timeout: 10_000 }).toBe(1);
    const issueId = (await f.reviewsOf(83, head))[0]!.issueId;
    await f.queuedWake();
    const t0 = Date.now();
    // While the admitted review waits for its run, the sweep leaves it alone.
    expect(await f.sweep(t0 + GRACE_MS)).toEqual({ started: 0 });

    for (let attempt = 1; attempt <= 3; attempt++) {
      await f.endRunsOf(issueId);
      if (attempt > 1) {
        // A pass whose own clock reads 15 minutes on, seconds after the last claim by the
        // database's clock, starts nothing: the 15 minutes count from the claim.
        expect(await f.sweep(t0 + attempt * GRACE_MS)).toEqual({ started: 0 });
        await f.ageSweepClaims(GRACE_MS - 60_000);
        expect(await f.sweep(t0 + attempt * GRACE_MS)).toEqual({ started: 0 });
        await f.ageSweepClaims(60_000);
      }
      expect(await f.sweep(t0 + attempt * GRACE_MS)).toEqual({ started: 1 });
      await expect.poll(async () => (await f.reviewsOf(83, head)).length, { timeout: 10_000 }).toBe(1 + attempt);
      expect((await f.reviewsOf(83, head)).every(row => row.issueId === issueId)).toBe(true);
    }
    await f.endRunsOf(issueId);
    await f.ageSweepClaims(GRACE_MS);
    expect(await f.sweep(t0 + 10 * GRACE_MS)).toEqual({ started: 0 });
    expect(await f.reviewsOf(83, head)).toHaveLength(4);
    expect((await f.sweepLines()).map(row => [row.providerActionId, row.payload.reason]).sort()).toEqual([1, 2, 3]
      .map(n => [`review-sweep:97531:83:${head}:${n}`, "run_ended"]));
  });

  /** A pull request delivery skipped because the sweep's review of its head is on its way. */
  const inProgressSkips = (endpointId: string) => db.select().from(chatDeliveries).where(and(eq(chatDeliveries.endpointId, endpointId),
    sql`${chatDeliveries.normalizedEvent}->'filtering'->>'reason' = 'review_in_progress'`));

  it("asks for no second review when a delivery for the head comes after the sweep started one", async () => {
    const f = await sweptFixture();
    const head = "1".repeat(40);
    const value = pull(85, head);
    f.setOpen([value]);
    const t0 = Date.now();
    expect(await f.sweep(t0)).toEqual({ started: 0 });
    expect(await f.sweep(t0 + GRACE_MS)).toEqual({ started: 1 });
    await expect.poll(async () => (await f.reviewsOf(85, head)).length, { timeout: 10_000 }).toBe(1);
    await f.queuedWake();
    // The delivery GitHub sends late, or sends again, while the sweep's review is still queued.
    await f.deliver("synchronize", value);
    await expect.poll(async () => (await inProgressSkips(f.endpoint.id)).length, { timeout: 10_000 }).toBe(1);
    expect(await f.reviewsOf(85, head)).toHaveLength(1);
    expect((await f.checkActionsOf(head)).map(row => (row.payload.event as { deliveryId: string }).deliveryId)).toEqual([`review-sweep:97531:85:${head}:1`]);
  });

  it("asks for one review when a delivery and the sweep reach the same head at once", async () => {
    const f = await sweptFixture();
    const head = "2".repeat(40);
    const value = pull(86, head);
    f.setOpen([value]);
    const t0 = Date.now();
    expect(await f.sweep(t0)).toEqual({ started: 0 });
    const [, swept] = await Promise.all([f.deliver("synchronize", value), f.sweep(t0 + GRACE_MS)]);
    await expect.poll(async () => (await f.reviewsOf(86, head)).length, { timeout: 10_000 }).toBeGreaterThan(0);
    // Whichever came second stood down: the sweep started nothing, or the delivery was skipped.
    if (swept.started) await expect.poll(async () => (await inProgressSkips(f.endpoint.id)).length, { timeout: 10_000 }).toBe(1);
    await f.queuedWake();
    expect(await f.reviewsOf(86, head)).toHaveLength(1);
    expect(await f.checkActionsOf(head)).toHaveLength(1);
    // The next tick leaves the head alone too.
    expect(await f.sweep(t0 + 2 * GRACE_MS)).toEqual({ started: 0 });
    expect(await f.reviewsOf(86, head)).toHaveLength(1);
  });

  it("binds the check of a review started again to the new run, and ends it with that review's assessment", async () => {
    const f = await sweptFixture();
    const head = "3".repeat(40);
    const value = pull(87, head);
    f.setOpen([value]);
    await f.deliver("synchronize", value);
    await expect.poll(async () => (await f.reviewsOf(87, head)).length, { timeout: 10_000 }).toBe(1);
    await f.queuedWake();
    const [first] = await f.reviewsOf(87, head);
    const [endpoint] = await db.select().from(chatEndpoints).where(eq(chatEndpoints.id, f.endpoint.id));
    const checks = githubReviewCheckService(db, f.providerFetch);
    /** Runs every check that is due now, as its worker does when a run's state changes. */
    const publish = async () => {
      await db.update(chatActions).set({ result: sql`${chatActions.result} - 'retryAt'` }).where(and(
        eq(chatActions.endpointId, f.endpoint.id), eq(chatActions.kind, "github_review_check"), eq(chatActions.status, "received")));
      await checks.processPending();
      return f.checkWrites.at(-1)?.output as { title?: string } | undefined;
    };
    /** The run the agent starts from a review's own request comment. */
    const runFrom = async (review: typeof first, status: "running" | "failed") => {
      const [link] = await db.select().from(chatMessageLinks).where(eq(chatMessageLinks.deliveryId, review!.deliveryId));
      const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: endpoint!.assignedAgentId,
        status, contextSnapshot: { issueId: review!.issueId, wakeCommentId: link!.commentId },
        startedAt: new Date(), ...(status === "failed" ? { finishedAt: new Date() } : {}) }).returning();
      await db.update(agentWakeupRequests).set({ status: "completed", runId: run!.id, finishedAt: new Date() }).where(and(
        eq(agentWakeupRequests.companyId, f.companyId),
        inArray(agentWakeupRequests.status, ["queued", "deferred_issue_execution", "claimed"])));
      return run!;
    };
    await expect.poll(publish, { timeout: 10_000 }).toMatchObject({ title: "Queued for agent" });
    // The first review's run ends with no assessment. Its check has not yet run again when the sweep starts the review again.
    const failed = await runFrom(first, "failed");

    const t0 = Date.now();
    expect(await f.sweep(t0 + GRACE_MS)).toEqual({ started: 1 });
    await expect.poll(async () => (await f.reviewsOf(87, head)).length, { timeout: 10_000 }).toBe(2);
    await f.queuedWake();
    const [retried] = (await f.reviewsOf(87, head)).filter(row => row.id !== first!.id);
    expect(retried!.event).toMatchObject({ deliveryId: `review-sweep:97531:87:${head}:1` });
    // The head's check reports the new attempt, queued, not the first run's result, and binds no run to it yet.
    expect(await publish()).toMatchObject({ title: "Queued for agent" });
    expect(f.checkWrites.map(write => (write.output as { title: string }).title)).not.toContain("Review execution did not complete");
    expect((await db.select().from(chatGitHubReviews).where(eq(chatGitHubReviews.id, retried!.id)))[0]!.runId).toBeNull();
    const running = await runFrom(retried, "running");
    await expect.poll(publish, { timeout: 10_000 }).toMatchObject({ title: "Agent is reviewing this commit" });
    expect((await db.select().from(chatGitHubReviews).where(eq(chatGitHubReviews.id, retried!.id)))[0]!.runId).toBe(running.id);
    expect(running.id).not.toBe(failed.id);

    // The retried review's assessment owns the head's check from here, and no older check writes over it.
    const writes = f.checkWrites.length;
    await db.update(chatGitHubReviews).set({ state: "completed", assessment: { reviewedCommit: head, score: 4, complete: true,
      summary: "Reviewed", rationale: "Reviewed", findings: [], coverage: { reviewedPaths: [], omittedPaths: [], limitations: [] } } as never })
      .where(eq(chatGitHubReviews.id, retried!.id));
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, running.id));
    await publish();
    expect(f.checkWrites).toHaveLength(writes);
    const settled = (await f.checkActionsOf(head)).sort((a, b) => a.createdAt.getTime() - b.createdAt.getTime());
    expect(settled.map(row => [(row.payload.event as { deliveryId: string }).deliveryId, row.status])).toEqual([
      [first!.event.deliveryId, "processed"], [retried!.event.deliveryId, "processed"]]);
    expect(settled[1]!.result).toMatchObject({ code: "assessment_owns_check", reviewId: retried!.id });
  });

  /** The rows of these two kinds on one endpoint that the server's idle check still counts as unfinished. */
  async function idleHolds(endpointId: string) {
    const check = idleChatHistoryChecks.find(value => value.reason === "chat_actions");
    const select = "SELECT 1 FROM chat_actions a WHERE ";
    expect(typeof check?.query === "string" && check.query.startsWith(select)).toBe(true);
    const unfinished = (check!.query as string).replace(select, "SELECT a.id FROM chat_actions a WHERE ");
    const rows = await db.execute<{ id: string }>(sql`SELECT held.provider_action_id AS id FROM chat_actions held
      WHERE held.endpoint_id = ${endpointId} AND held.kind IN ('github_review_request', 'github_review_sweep')
        AND held.id IN (${sql.raw(unfinished)})`);
    return [...rows].map(row => row.id).sort();
  }

  it("lets the server go idle once a request and an attempt settle, holds it while a start may run, and frees a stopped server's attempt", async () => {
    const f = await sweptFixture();
    const delivered = "4".repeat(40), swept = "5".repeat(40), stopped = "6".repeat(40), running = "7".repeat(40);
    const pulls = [pull(88, delivered), pull(89, swept), pull(90, stopped)];
    f.setOpen(pulls);
    // An ordinary admitted delivery: its request line is a receipt once written.
    await f.deliver("synchronize", pulls[0]!);
    await expect.poll(async () => (await f.reviewsOf(88, delivered)).length, { timeout: 10_000 }).toBe(1);
    const claim = (number: number, head: string, createdAt: ReturnType<typeof sql>) => ({ companyId: f.companyId,
      endpointId: f.endpoint.id, kind: "github_review_sweep", providerActionId: `review-sweep:97531:${number}:${head}:1`,
      status: "processed" as const, createdAt, payload: { repositoryId: "97531", repository: REPOSITORY.full_name,
        pullNumber: number, headSha: head, attempt: 1, reason: "no_review_started" } });
    // A server that stopped between its claim and the claim's result, 16 minutes ago, and a
    // start that may still be running now.
    await db.insert(chatActions).values([claim(90, stopped, sql`clock_timestamp() - interval '16 minutes'`),
      claim(91, running, sql`clock_timestamp()`)]);
    expect(await idleHolds(f.endpoint.id)).toEqual([`review-sweep:97531:91:${running}:1`]);

    const t0 = Date.now();
    expect(await f.sweep(t0)).toEqual({ started: 0 });
    // The sweep starts the head no delivery reached, and the head the stopped server never started.
    expect(await f.sweep(t0 + GRACE_MS)).toEqual({ started: 2 });
    const [cut] = await db.select().from(chatActions).where(eq(chatActions.providerActionId, `review-sweep:97531:90:${stopped}:1`));
    expect(cut!.result).toEqual({ started: false, code: "start_interrupted" });
    // The stopped server's attempt never asked for a review, so it is not one of the head's three.
    const [next] = await db.select().from(chatActions).where(eq(chatActions.providerActionId, `review-sweep:97531:90:${stopped}:2`));
    expect(next).toMatchObject({ result: { started: true }, payload: expect.objectContaining({ attempt: 1 }) });
    expect(await idleHolds(f.endpoint.id)).toEqual([`review-sweep:97531:91:${running}:1`]);
    expect(await f.service.listActivity(f.endpoint.id)).toContainEqual(expect.objectContaining({ status: "not_started",
      detail: expect.stringContaining("The server stopped before this start finished") }));

    // Once the running start's grace has passed with no result, its server stopped too: it no longer holds.
    await f.ageSweepClaims(GRACE_MS);
    expect(await idleHolds(f.endpoint.id)).toEqual([]);
  });

  describe("a sweep review whose wake ended with no run", () => {
    it.each([
      ["its task was cancelled before any run", "task_closed"],
      ["its wake ran out of retries", "retry_exhausted"],
    ])("lets a reopened delivery start a new review once %s", async (_name, ending) => {
      const f = await sweptFixture();
      const head = ending === "task_closed" ? "8".repeat(40) : "9a".repeat(20);
      const number = ending === "task_closed" ? 93 : 94;
      const value = pull(number, head);
      f.setOpen([value]);
      const t0 = Date.now();
      expect(await f.sweep(t0)).toEqual({ started: 0 });
      expect(await f.sweep(t0 + GRACE_MS)).toEqual({ started: 1 });
      await expect.poll(async () => (await f.reviewsOf(number, head)).length, { timeout: 10_000 }).toBe(1);
      await f.queuedWake();
      const [review] = await f.reviewsOf(number, head);
      // The request's wake is admitted and deferred: it waits for the task.
      const [receipt] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
        inArray(agentWakeupRequests.status, ["queued", "deferred_issue_execution", "claimed"]),
        sql`${agentWakeupRequests.payload}->>'issueId' = ${review!.issueId}`));
      await db.update(agentWakeupRequests).set({ status: "deferred_issue_execution" }).where(eq(agentWakeupRequests.id, receipt!.id));
      const scope = { companyId: f.companyId, issueId: review!.issueId, requestId: receipt!.id };
      if (ending === "task_closed") {
        // A person cancels the task before any run, and the deferred wake settles as closed.
        await db.update(issues).set({ status: "cancelled", cancelledAt: new Date() }).where(eq(issues.id, review!.issueId));
        expect(await recordDeferredChatWakeDecline(db, scope, { settle: "task_closed" })).toMatchObject({ outcome: "settled", reason: "task_closed" });
      } else {
        // The wake cannot resume and its retries run out: it settles with no run, the task still open.
        for (const _ of DEFERRED_CHAT_WAKE_RETRY_DELAYS_MS) await recordDeferredChatWakeDecline(db, scope, { retry: "resume_failed" });
        expect(await recordDeferredChatWakeDecline(db, scope, { retry: "resume_failed" }))
          .toMatchObject({ outcome: "settled", reason: "retry_exhausted:resume_failed" });
      }
      const [settled] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, receipt!.id));
      expect(settled).toMatchObject({ status: "skipped", runId: null });

      // The pull request is reopened: its delivery asks for a review of its own, with its own check.
      await f.deliver("reopened", value);
      await expect.poll(async () => (await f.reviewsOf(number, head)).length, { timeout: 10_000 }).toBe(2);
      expect(await inProgressSkips(f.endpoint.id)).toHaveLength(0);
      expect((await f.checkActionsOf(head)).map(row => (row.payload.event as { event: string }).event).sort())
        .toEqual(["reopened", "synchronize"]);
      // The ended wake stays as it was.
      expect((await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, receipt!.id)))[0])
        .toMatchObject({ status: "skipped", runId: null });
    });
  });

  describe("a review keyed by its run, and a wake that ended before its receipt", () => {
    /** A second run began the review of the same head: its row is keyed by that run, not by a delivery. */
    async function linkedRetry(f: { companyId: string; endpoint: { id: string } }, first: typeof chatGitHubReviews.$inferSelect) {
      const [endpoint] = await db.select().from(chatEndpoints).where(eq(chatEndpoints.id, f.endpoint.id));
      const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: endpoint!.assignedAgentId,
        status: "failed", contextSnapshot: { issueId: first.issueId }, startedAt: new Date(), finishedAt: new Date() }).returning();
      const { id: _id, createdAt: _createdAt, updatedAt: _updatedAt, ...copy } = first;
      const [retry] = await db.insert(chatGitHubReviews).values({ ...copy, deliveryId: `run:${run!.id}:${first.headSha}`,
        runId: run!.id, state: "error" }).returning();
      return retry!;
    }

    it("sweeps past a linked retry row and starts the head's review again once both runs ended", async () => {
      const f = await sweptFixture();
      const head = "ab".repeat(20);
      const value = pull(95, head);
      f.setOpen([value]);
      await f.deliver("synchronize", value);
      await expect.poll(async () => (await f.reviewsOf(95, head)).length, { timeout: 10_000 }).toBe(1);
      const [first] = await f.reviewsOf(95, head);
      await f.endRunsOf(first!.issueId);
      const retry = await linkedRetry(f, first!);
      expect(retry.event).toMatchObject({ deliveryId: first!.event.deliveryId });
      // The pass reads both rows, ends with no error and starts the head's review again.
      expect(await f.sweep(Date.now())).toEqual({ started: 1 });
      expect((await f.sweepLines()).map(row => row.payload.reason)).toEqual(["run_ended"]);
      await expect.poll(async () => (await f.reviewsOf(95, head)).length, { timeout: 10_000 }).toBe(3);
    });

    it("accepts a reopened delivery when the sweep's review has a linked retry row and both runs ended", async () => {
      const f = await sweptFixture();
      const head = "cd".repeat(20);
      const value = pull(96, head);
      f.setOpen([value]);
      const t0 = Date.now();
      expect(await f.sweep(t0)).toEqual({ started: 0 });
      expect(await f.sweep(t0 + GRACE_MS)).toEqual({ started: 1 });
      await expect.poll(async () => (await f.reviewsOf(96, head)).length, { timeout: 10_000 }).toBe(1);
      const [first] = await f.reviewsOf(96, head);
      await f.endRunsOf(first!.issueId);
      await linkedRetry(f, first!);
      await f.deliver("reopened", value);
      await expect.poll(async () => (await f.reviewsOf(96, head)).length, { timeout: 10_000 }).toBe(3);
      expect(await inProgressSkips(f.endpoint.id)).toHaveLength(0);
      expect((await f.checkActionsOf(head)).map(row => (row.payload.event as { event: string }).event).sort())
        .toEqual(["reopened", "synchronize"]);
    });

    it("lets a reopened delivery start a new review once the sweep's wake failed before it had a receipt", async () => {
      const f = await sweptFixture();
      const head = "ef".repeat(20);
      const value = pull(97, head);
      f.setOpen([value]);
      const t0 = Date.now();
      expect(await f.sweep(t0)).toEqual({ started: 0 });
      // After the review's task is made, the work start finds the request's authority changed.
      const runtime = (f.service.runtime as unknown as FakeChatSdkRuntime).get(f.endpoint.id)!;
      const thread = runtime.thread.bind(runtime);
      const refused = vi.spyOn(runtime, "thread").mockImplementation(id => ({ ...thread(id), subscribe: async () => {
        throw new HttpError(409, "Chat action authorization changed", { code: "chat_action_authorization_changed" });
      } }) as ReturnType<typeof thread>);
      const wakeOf = async () => {
        const [review] = await f.reviewsOf(97, head);
        if (!review) return undefined;
        const [wake] = await db.select().from(chatActions).where(and(eq(chatActions.deliveryId, review.deliveryId),
          eq(chatActions.kind, "inbound_wakeup")));
        return wake;
      };
      try {
        expect(await f.sweep(t0 + GRACE_MS)).toEqual({ started: 1 });
        // The delivery ends failed and its wake, made with the review's task, fails before it has a receipt.
        await expect.poll(async () => (await wakeOf())?.status, { timeout: 10_000 }).toBe("failed");
      } finally { refused.mockRestore(); }
      const wake = await wakeOf();
      expect(wake!.result).toMatchObject({ code: "inbound_wakeup_delivery_rejected" });
      expect(await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wake!.id))).toHaveLength(0);

      await f.deliver("reopened", value);
      await expect.poll(async () => (await f.reviewsOf(97, head)).length, { timeout: 10_000 }).toBe(2);
      expect(await inProgressSkips(f.endpoint.id)).toHaveLength(0);
      expect((await f.checkActionsOf(head)).map(row => (row.payload.event as { event: string }).event).sort())
        .toEqual(["reopened", "synchronize"]);
    });
  });

  describe("an old head", () => {
    /** The endpoint's row that keeps when a sweep first passed over it. */
    const firstOn = (f: { companyId: string; endpoint: { id: string } }) => and(eq(chatActions.companyId, f.companyId),
      eq(chatActions.endpointId, f.endpoint.id), sql`${chatActions.payload}->>'deliveryId' = 'review-sweep-first-on'`);
    const firstOnRows = (f: Parameters<typeof firstOn>[0]) => db.select().from(chatActions).where(firstOn(f));

    it("is left alone with no trace when it was pushed before the first switch-on, and a later one is started", async () => {
      const f = await fixture();
      const untouched = "a1".repeat(20), commented = "a2".repeat(20), pushed = "a3".repeat(20);
      // Both were pushed two hours before the sweep was first switched on; someone then comments on the second, which
      // moves its pull request's last update.
      f.setOpen([pull(301, untouched, { updated_at: ago(2 * HOUR_MS) }), pull(302, commented, { updated_at: ago(2 * HOUR_MS) })]);
      const t0 = Date.now();
      expect(await f.sweep(t0)).toEqual({ started: 0 });
      f.pushed.set(commented, ago(2 * HOUR_MS));
      f.setOpen([pull(301, untouched, { updated_at: ago(2 * HOUR_MS) }), pull(302, commented), pull(303, pushed)]);
      expect(await f.sweep(t0 + GRACE_MS)).toEqual({ started: 0 });
      expect(await f.sweep(t0 + 2 * GRACE_MS)).toEqual({ started: 1 });
      expect(await f.sweep(t0 + 3 * GRACE_MS)).toEqual({ started: 0 });
      await expect.poll(async () => (await f.reviewsOf(303, pushed)).length, { timeout: 10_000 }).toBe(1);
      for (const [number, head] of [[301, untouched], [302, commented]] as const) {
        expect(await f.reviewsOf(number, head)).toHaveLength(0);
        expect(await f.checkActionsOf(head)).toHaveLength(0);
      }
      expect((await f.sweepLines()).map(row => row.payload.headSha)).toEqual([pushed]);
      expect((await f.service.listActivity(f.endpoint.id)).filter(row => row.summary.includes("review sweep"))).toHaveLength(1);
      // Only a head it would start costs a read of its push: the new one once, the commented one on each visit.
      expect([...f.pushReads].sort()).toEqual([commented, commented, pushed]);
    });

    it("is not started again when its review's run ended with no assessment", async () => {
      const f = await sweptFixture();
      const head = "b1".repeat(20);
      const value = pull(304, head);
      f.pushed.set(head, ago(2 * HOUR_MS));
      f.setOpen([value]);
      // Its own delivery still starts its review: only the sweep looks at its age.
      await f.deliver("reopened", value);
      await expect.poll(async () => (await f.reviewsOf(304, head)).length, { timeout: 10_000 }).toBe(1);
      await f.endRunsOf((await f.reviewsOf(304, head))[0]!.issueId);
      const t0 = Date.now();
      expect(await f.sweep(t0)).toEqual({ started: 0 });
      expect(await f.sweep(t0 + 4 * GRACE_MS)).toEqual({ started: 0 });
      expect(await f.reviewsOf(304, head)).toHaveLength(1);
      expect(await f.sweepLines()).toHaveLength(0);
    });

    it("is judged by the first switch-on ever, over a second server and over off and on again", async () => {
      const f = await fixture();
      const other = h.createService(new FakeChatSdkRuntime(), f.providerFetch).service;
      const before = "c1".repeat(20), after = "c2".repeat(20);
      f.pushed.set(before, ago(1_000));
      const off = async (run: () => Promise<unknown>) => {
        process.env.PAPERCLIP_GITHUB_REVIEW_SWEEP_DISABLED = "true";
        try { return await run(); } finally { delete process.env.PAPERCLIP_GITHUB_REVIEW_SWEEP_DISABLED; }
      };
      // A server with the sweep switched off reads nothing and keeps no date.
      expect(await off(() => f.sweep(Date.now()))).toEqual({ started: 0 });
      expect(f.listReads).toHaveLength(0);
      expect(await firstOnRows(f)).toHaveLength(0);

      // Two servers pass over it for the first time at once: one date is kept.
      expect(await Promise.all([f.sweep(Date.now()), other.processGitHubReviewSweep(Date.now())])).toEqual([{ started: 0 }, { started: 0 }]);
      const kept = await firstOnRows(f);
      expect(kept).toHaveLength(1);
      // It is a date, not work: it never keeps a server awake.
      expect(await idleHolds(f.endpoint.id)).toEqual([]);
      // Pushed after the first switch-on and before every later one.
      f.setOpen([pull(305, before), pull(306, after)]);
      const t0 = Date.now();
      await off(() => f.sweep(t0));
      expect(await f.sweep(t0)).toEqual({ started: 0 });
      expect(await other.processGitHubReviewSweep(t0)).toEqual({ started: 0 });
      expect(await firstOnRows(f)).toEqual(kept);
      expect(await other.processGitHubReviewSweep(t0 + GRACE_MS)).toEqual({ started: 1 });
      expect((await f.sweepLines()).map(row => row.payload.headSha)).toEqual([after]);
    });

    it("is one pushed more than 48 hours ago once the first switch-on is further back", async () => {
      const f = await sweptFixture();
      const older = "d1".repeat(20), newer = "d2".repeat(20);
      f.pushed.set(older, ago(49 * HOUR_MS)).set(newer, ago(47 * HOUR_MS));
      f.setOpen([pull(307, older), pull(308, newer)]);
      const t0 = Date.now();
      // Both were pushed before a sweep that was first switched on just now.
      expect(await f.sweep(t0)).toEqual({ started: 0 });
      expect(await f.sweep(t0 + GRACE_MS)).toEqual({ started: 0 });
      await db.update(chatActions).set({ createdAt: sql`${chatActions.createdAt} - interval '72 hours'` })
        .where(firstOn(f));
      expect(await f.sweep(t0 + 2 * GRACE_MS)).toEqual({ started: 1 });
      expect((await f.sweepLines()).map(row => row.payload.headSha)).toEqual([newer]);
    });

    it("is a new one once its branch has left it and is pushed back to it between two visits", async () => {
      const f = await sweptFixture();
      const head = "f1".repeat(20);
      f.pushed.set(head, ago(2 * HOUR_MS));
      f.setOpen([pull(311, head)]);
      const t0 = Date.now();
      // The same service reads the old push on two visits and leaves the head alone.
      for (const visit of [0, 1, 2]) expect(await f.sweep(t0 + visit * GRACE_MS)).toEqual({ started: 0 });
      // Away and back a minute before the next visit: no visit sees another head. The pull request's update
      // shows first, and GitHub's activity list has the push one visit later.
      const again = new Date(t0 + 3 * GRACE_MS - 60_000).toISOString();
      f.setOpen([pull(311, head, { updated_at: again })]);
      expect(await f.sweep(t0 + 3 * GRACE_MS)).toEqual({ started: 0 });
      f.pushed.set(head, again);
      // Six minutes after that push its own delivery may still be on its way; 16 minutes after it, the head is started.
      expect(await f.sweep(t0 + 3 * GRACE_MS + 5 * 60_000)).toEqual({ started: 0 });
      expect(await f.sweep(t0 + 4 * GRACE_MS)).toEqual({ started: 1 });
      expect((await f.sweepLines()).map(row => row.payload.headSha)).toEqual([head]);
      await expect.poll(async () => (await f.reviewsOf(311, head)).length, { timeout: 10_000 }).toBe(1);
    });

    it("is one whose push GitHub's newest lines for the branch do not name, with no failure", async () => {
      const f = await sweptFixture();
      const unlisted = "d1".repeat(20), listed = "d2".repeat(20);
      f.pushed.set(unlisted, "unlisted");
      f.setOpen([pull(312, unlisted), pull(313, listed)]);
      const t0 = Date.now();
      expect(await f.sweep(t0)).toEqual({ started: 0 });
      expect(await f.sweep(t0 + GRACE_MS)).toEqual({ started: 1 });
      expect(await f.sweep(t0 + 2 * GRACE_MS)).toEqual({ started: 0 });
      expect((await f.sweepLines()).map(row => row.payload.headSha)).toEqual([listed]);
    });

    it("is not told from a new one while its push cannot be read, so that visit leaves it alone", async () => {
      const f = await sweptFixture();
      const unread = "e1".repeat(20), readable = "e2".repeat(20);
      f.pushed.set(unread, "unreadable");
      f.setOpen([pull(309, unread), pull(310, readable)]);
      const t0 = Date.now();
      expect(await f.sweep(t0)).toEqual({ started: 0 });
      // The visit reports the failed read, and still starts the repository's other head.
      await expect(f.sweep(t0 + GRACE_MS)).rejects.toThrow("GitHub review sweep had 1 failures");
      expect((await f.sweepLines()).map(row => row.payload.headSha)).toEqual([readable]);
      f.pushed.delete(unread);
      expect(await f.sweep(t0 + 2 * GRACE_MS)).toEqual({ started: 1 });
      expect((await f.sweepLines()).map(row => row.payload.headSha).sort()).toEqual([unread, readable]);
    });
  });

  it("does nothing for a head that is already assessed", async () => {
    // A review of PR 418 assessed through the reviewer's own tools.
    const f = await reviews.toolReplyFixture("github:paperclipai/paperclip:418", true);
    const head = "b".repeat(40);
    const github = fakeGitHub(f, async input => {
      const url = String(input);
      if (url.includes("/pulls/418/files?")) return Response.json([{ filename: "src/math.ts", status: "modified", patch: "@@ -1 +1 @@\n-old\n+new" }]);
      if (url.includes("/pulls/418/comments?")) return Response.json([]);
      return undefined;
    });
    const { reviewsOf, checkActionsOf, sweepLines, sweep } = helpers(f);
    expect(await sweep(Date.now())).toEqual({ started: 0 });
    github.listReads.length = 0;
    github.setOpen([pull(418, head)]);
    const reviewer = githubChatReviewService(db, f.providerFetch);
    await reviewer.execute(f.session, "begin_review", { reviewedCommit: head });
    expect(await reviewer.execute(f.session, "submit_review", { reviewedCommit: head, score: 3, complete: true,
      summary: "Advisory review", rationale: "Reviewed the file", findings: [],
      coverage: { reviewedPaths: ["src/math.ts"], omittedPaths: [], limitations: [] } }, "submit-assessed"))
      .toMatchObject({ status: "processed" });
    // The reviewer's run has ended and nothing waits: only the assessment keeps the sweep away.
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.run.id));
    await db.update(agentWakeupRequests).set({ status: "completed", finishedAt: new Date() })
      .where(eq(agentWakeupRequests.companyId, f.companyId));
    const before = { reviews: (await reviewsOf(418, head)).length, checks: (await checkActionsOf(head)).length };
    expect(before.reviews).toBe(1);
    const t0 = Date.now();
    expect(await sweep(t0)).toEqual({ started: 0 });
    expect(await sweep(t0 + 4 * GRACE_MS)).toEqual({ started: 0 });
    expect(github.listReads).toHaveLength(2);
    expect({ reviews: (await reviewsOf(418, head)).length, checks: (await checkActionsOf(head)).length }).toEqual(before);
    expect(await sweepLines()).toHaveLength(0);
  });

  it("starts at most ten reviews per endpoint in any five minutes of database time, over two servers sharing the database", async () => {
    const f = await sweptFixture();
    // A second server: its own chat service on the same database.
    const other = h.createService(new FakeChatSdkRuntime(), f.providerFetch).service;
    const heads = Array.from({ length: 12 }, (_, i) => (i + 10).toString(16).repeat(40).slice(0, 40));
    f.setOpen(heads.map((head, i) => pull(100 + i, head)));
    const t0 = Date.now();
    expect(await f.sweep(t0)).toEqual({ started: 0 });
    expect(await other.processGitHubReviewSweep(t0)).toEqual({ started: 0 });

    const both = await Promise.all([f.sweep(t0 + GRACE_MS), other.processGitHubReviewSweep(t0 + GRACE_MS)]);
    expect(both[0].started + both[1].started).toBe(10);
    await expect.poll(async () => (await Promise.all(heads.map((head, i) => f.reviewsOf(100 + i, head))))
      .filter(rows => rows.length).length, { timeout: 20_000 }).toBe(10);
    expect(await f.sweepLines()).toHaveLength(10);

    // Five minutes on by the servers' clocks, but seconds by the database's: the ten
    // starts are still inside the last five minutes, so nothing more starts.
    const soon = await Promise.all([f.sweep(t0 + GRACE_MS + 5 * 60_000), other.processGitHubReviewSweep(t0 + GRACE_MS + 5 * 60_000)]);
    expect(soon[0].started + soon[1].started).toBe(0);
    // Five minutes of database time later the other two start, and no head gets a second review.
    await db.update(chatActions).set({ createdAt: sql`${chatActions.createdAt} - interval '5 minutes'` })
      .where(and(eq(chatActions.endpointId, f.endpoint.id), eq(chatActions.kind, "github_review_sweep")));
    const next = await Promise.all([f.sweep(t0 + GRACE_MS + 10 * 60_000), other.processGitHubReviewSweep(t0 + GRACE_MS + 10 * 60_000)]);
    expect(next[0].started + next[1].started).toBe(2);
    await expect.poll(async () => (await Promise.all(heads.map((head, i) => f.reviewsOf(100 + i, head))))
      .map(rows => rows.length), { timeout: 20_000 }).toEqual(heads.map(() => 1));
    expect(new Set((await f.sweepLines()).map(row => row.providerActionId)).size).toBe(12);
  }, 120_000);

  it("reaches an eligible pull request behind a thousand refused ones, over bounded ticks", async () => {
    const f = await sweptFixture();
    const head = "9".repeat(40);
    const drafts = Array.from({ length: 1000 }, (_, i) => pull(2000 + i, (i + 1).toString(16).padStart(40, "a"), { draft: true }));
    // GitHub lists the newest first: the eligible pull request is at position 1,001, on page 11.
    f.setOpen([...drafts, pull(1999, head)]);
    // Ticks at 0, 15 and 30 minutes: the second one first sees it, the third starts it.
    const t0 = Date.now();
    const started = [];
    for (let tick = 0; tick < 3; tick++) started.push((await f.sweep(t0 + tick * GRACE_MS)).started);
    expect(started).toEqual([0, 0, 1]);
    await expect.poll(async () => (await f.reviewsOf(1999, head)).length, { timeout: 10_000 }).toBe(1);
    expect((await f.checkActionsOf(head)).map(row => row.payload.admitted)).toEqual([true]);
    // Each tick read ten pages, and together they read all eleven.
    expect(f.listReads).toHaveLength(30);
    expect(new Set(f.listReads).size).toBe(11);
    expect(await f.sweepLines()).toHaveLength(1);
  }, 180_000);

  describe("while its connection's reviews are paused", () => {
    type Fixture = Awaited<ReturnType<typeof sweptFixture>>;
    const scope = (f: Fixture) => ({ companyId: f.companyId, endpointId: f.endpoint.id });
    const pause = (f: Fixture, paused: boolean) => f.service.githubReviewPause.set(scope(f), paused, "owner-user");
    const facts = (f: Fixture) => f.service.githubReviewPause.read(scope(f));
    /** As if a sweep had first passed over the connection three days ago. */
    const sweptForDays = (f: Fixture) => db.update(chatActions).set({ createdAt: sql`${chatActions.createdAt} - interval '72 hours'` })
      .where(and(eq(chatActions.endpointId, f.endpoint.id), sql`${chatActions.payload}->>'deliveryId' = 'review-sweep-first-on'`));
    /** A head's reviews after the delivery worker has run: a message can wait there behind an earlier one on its pull request. */
    const taken = async (f: Fixture, number: number, head: string) => {
      await f.service.processPendingDeliveries();
      return (await f.reviewsOf(number, head)).length;
    };
    /** Runs every check that is due now, as its worker does. */
    const publishChecks = async (f: Fixture) => {
      await db.update(chatActions).set({ result: sql`${chatActions.result} - 'retryAt'` }).where(and(
        eq(chatActions.endpointId, f.endpoint.id), eq(chatActions.kind, "github_review_check"), eq(chatActions.status, "received")));
      await githubReviewCheckService(db, f.providerFetch).processPending();
    };

    it("starts nothing from a delivery or the sweep, and afterwards starts each review pushed in the last 48 hours once", async () => {
      const f = await sweptFixture();
      await sweptForDays(f);
      const [opened, updated, undelivered, old, assessed] = ["41", "42", "43", "44", "45"].map(byte => byte.repeat(20));
      const pulls = [pull(401, opened!), pull(402, updated!), pull(403, undelivered!), pull(404, old!)];
      f.pushed.set(old!, ago(49 * HOUR_MS));
      expect(await facts(f)).toEqual({ endpointId: f.endpoint.id, paused: false, pausedAt: null, catchUpHours: 48, startAfterPause: null,
        reviews: [{ repositoryId: "97531", repository: REPOSITORY.full_name, checkName: "Paperclip Review",
          startsAfterPause: true, events: ["opened", "synchronize", "reopened", "ready_for_review"] }], mergesCanWaitFor: ["Paperclip Review"] });

      const paused = await pause(f, true);
      expect(paused).toMatchObject({ paused: true, pausedAt: expect.any(String) });
      // Pausing twice keeps the first moment.
      expect(await pause(f, true)).toEqual(paused);
      f.setOpen(pulls);
      await f.deliver("opened", pulls[0]!);
      await f.deliver("synchronize", pulls[1]!);
      await expect.poll(async () => (await Promise.all([opened!, updated!].map(f.checkActionsOf))).flat().map(row => row.payload.reason),
        { timeout: 10_000 }).toEqual(["reviews_paused", "reviews_paused"]);
      const t0 = Date.now();
      for (const visit of [0, 1, 2]) expect(await f.sweep(t0 + visit * GRACE_MS)).toEqual({ started: 0 });
      // The sweep does not even read GitHub for it.
      expect(f.listReads).toHaveLength(0);
      expect(await db.select().from(chatGitHubReviews).where(eq(chatGitHubReviews.endpointId, f.endpoint.id))).toHaveLength(0);
      expect(await f.sweepLines()).toHaveLength(0);
      // The people at the pull request and in the connection's activity read why.
      await expect.poll(async () => { await publishChecks(f); return f.checkWrites.length; }, { timeout: 10_000 }).toBe(2);
      for (const write of f.checkWrites) expect(write).toMatchObject({ status: "completed", conclusion: "action_required",
        output: { title: "Not reviewed: reviews were paused", summary: expect.stringContaining("in the last 48 hours") } });
      expect((await db.select().from(chatDeliveries).where(eq(chatDeliveries.endpointId, f.endpoint.id)))
        .filter(row => row.redactedError?.includes("Automatic reviews are paused for this connection"))).toHaveLength(2);

      // The open pull request with an assessment and the one pushed 49 hours ago are not among those that start.
      const reviewed = pull(405, assessed!);
      f.setOpen([...pulls, reviewed]);
      expect(await facts(f)).toMatchObject({ ...paused, startAfterPause: 4 });
      const [endpoint] = await db.select().from(chatEndpoints).where(eq(chatEndpoints.id, f.endpoint.id));
      const { configuration, revision } = await f.management.configuration(f.endpoint.id, "owner-user");
      const [task] = await db.insert(issues).values({ companyId: f.companyId, title: "Reviewed", status: "done", assigneeAgentId: endpoint!.assignedAgentId }).returning();
      await db.insert(chatGitHubReviews).values({ companyId: f.companyId, endpointId: f.endpoint.id, issueId: task!.id, repositoryId: "97531",
        repository: REPOSITORY.full_name, pullNumber: 405, headSha: assessed!, deliveryId: randomUUID(), configurationRevision: revision,
        policySnapshot: configuration.defaults, event: { deliveryId: "earlier" } as never, state: "completed", assessment: { score: 5 } as never });
      expect(await facts(f)).toMatchObject({ ...paused, startAfterPause: 3 });
      // GitHub cannot be read: the answer says so and still has the rest.
      f.setOpen([...pulls, reviewed, { ...pull(406, "46".repeat(20)), updated_at: ago(0) }]);
      f.pushed.set("46".repeat(20), "unreadable");
      expect(await facts(f)).toMatchObject({ ...paused, startAfterPause: null, mergesCanWaitFor: ["Paperclip Review"] });
      f.setOpen([...pulls, reviewed]);

      expect(await pause(f, false)).toEqual({ endpointId: f.endpoint.id, paused: false, pausedAt: null });
      expect(await facts(f)).toMatchObject({ paused: false, startAfterPause: null });
      // The two whose deliveries came during the pause have waited long enough; the third is first seen now.
      const started = [];
      for (const visit of [1, 2, 3]) started.push((await f.sweep(t0 + visit * GRACE_MS)).started);
      expect(started).toEqual([2, 1, 0]);
      // A delivery that comes late for a head the sweep has started asks for no second review.
      await f.queuedWake();
      await f.deliver("synchronize", pulls[2]!);
      const counts = () => Promise.all([[401, opened!], [402, updated!], [403, undelivered!], [404, old!], [405, assessed!]]
        .map(([number, head]) => taken(f, number as number, head as string)));
      await expect.poll(counts, { timeout: 10_000 }).toEqual([1, 1, 1, 0, 1]);
      expect((await f.sweepLines()).map(row => row.payload.headSha).sort()).toEqual([opened, updated, undelivered]);
      // A new push starts its review at once again.
      const next = pull(401, "47".repeat(20));
      await f.deliver("synchronize", next);
      await expect.poll(() => taken(f, 401, next.head.sha), { timeout: 10_000 }).toBe(1);
    }, 120_000);

    it("counts a pause that began before the first sweep as time the sweep was on", async () => {
      const f = await fixture();
      await pause(f, true);
      const t0 = Date.now();
      expect(await f.sweep(t0)).toEqual({ started: 0 });
      const head = "48".repeat(20);
      f.setOpen([pull(407, head)]);
      expect(await facts(f)).toMatchObject({ startAfterPause: 1 });
      await pause(f, false);
      expect(await f.sweep(t0 + GRACE_MS)).toEqual({ started: 0 });
      expect(await f.sweep(t0 + 2 * GRACE_MS)).toEqual({ started: 1 });
      await expect.poll(() => taken(f, 407, head), { timeout: 10_000 }).toBe(1);
    });

    it("promises no start after the pause where the rules start none for a pushed commit", async () => {
      const f = await sweptFixture({ events: ["opened"] });
      const head = "4b".repeat(20), value = pull(409, head);
      await pause(f, true);
      f.setOpen([value]);
      await f.deliver("opened", value);
      await expect.poll(async () => { await publishChecks(f); return f.checkWrites.length; }, { timeout: 10_000 }).toBe(1);
      const sentence = "Paperclip does not start this review by itself after the pause.";
      expect(f.checkWrites[0]).toMatchObject({ output: { title: "Not reviewed: reviews were paused", summary: expect.stringContaining(sentence) } });
      expect((await db.select().from(chatDeliveries).where(eq(chatDeliveries.endpointId, f.endpoint.id))).map(row => row.redactedError))
        .toContainEqual(expect.stringContaining(sentence));
      expect(await facts(f)).toMatchObject({ startAfterPause: 0, reviews: [{ events: ["opened"], startsAfterPause: false }] });
      await pause(f, false);
      for (const visit of [1, 2]) expect(await f.sweep(Date.now() + visit * GRACE_MS)).toEqual({ started: 0 });
      expect(await f.reviewsOf(409, head)).toHaveLength(0);
    });

    it("gives no number when there are more recent pull requests than it reads", async () => {
      const f = await sweptFixture();
      await pause(f, true);
      f.setOpen(Array.from({ length: 1001 }, (_, i) => pull(3000 + i, (i + 1).toString(16).padStart(40, "b"))));
      expect(await facts(f)).toMatchObject({ paused: true, startAfterPause: null, mergesCanWaitFor: ["Paperclip Review"] });
      expect(f.listReads).toHaveLength(10);
    });

    it("says that a review which had begun did not complete when its run fails during the pause", async () => {
      const f = await sweptFixture();
      const head = "4c".repeat(20), value = pull(410, head);
      f.setOpen([value]);
      await f.deliver("synchronize", value);
      await expect.poll(() => taken(f, 410, head), { timeout: 10_000 }).toBe(1);
      await f.queuedWake();
      const [review] = await f.reviewsOf(410, head);
      const [link] = await db.select().from(chatMessageLinks).where(eq(chatMessageLinks.deliveryId, review!.deliveryId));
      const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.assignedAgentId, status: "running",
        startedAt: new Date(), contextSnapshot: { issueId: review!.issueId, wakeCommentId: link!.commentId } }).returning();
      await pause(f, true);
      await db.update(heartbeatRuns).set({ status: "failed", errorCode: "adapter_failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run!.id));
      await expect.poll(async () => { await publishChecks(f); return (f.checkWrites.at(-1)?.output as { title: string } | undefined)?.title; },
        { timeout: 10_000 }).toBe("Review execution did not complete");
    });

    it("lets the review that is running finish and publish, and a person's mention start one", async () => {
      const f = await sweptFixture();
      const head = "49".repeat(20);
      const value = pull(418, head);
      f.setOpen([value]);
      await f.deliver("synchronize", value);
      await expect.poll(() => taken(f, 418, head), { timeout: 10_000 }).toBe(1);
      await f.queuedWake();
      const [review] = await f.reviewsOf(418, head);
      const [link] = await db.select().from(chatMessageLinks).where(eq(chatMessageLinks.deliveryId, review!.deliveryId));
      const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.assignedAgentId, status: "running", runtimeMode: "native",
        startedAt: new Date(), contextSnapshot: { issueId: review!.issueId, wakeCommentId: link!.commentId } }).returning();
      await pause(f, true);
      const github = fakeGitHub(f, async input => {
        const url = String(input);
        if (url.includes("/pulls/418/files?")) return Response.json([{ filename: "src/math.ts", status: "modified", patch: "@@ -1 +1 @@\n-old\n+new" }]);
        if (url.includes("/pulls/418/comments?")) return Response.json([]);
        return undefined;
      });
      github.setOpen([value]);
      const reviewer = githubChatReviewService(db, f.providerFetch);
      const session = { companyId: f.companyId, agentId: f.assignedAgentId, issueId: review!.issueId, runId: run!.id };
      await reviewer.execute(session, "begin_review", { reviewedCommit: head });
      await reviewer.execute(session, "submit_review", { reviewedCommit: head, score: 5, complete: true,
        summary: "Reviewed", rationale: "Reviewed the file", findings: [],
        coverage: { reviewedPaths: ["src/math.ts"], omittedPaths: [], limitations: [] } }, "submit-during-pause");
      expect((await f.reviewsOf(418, head))[0]).toMatchObject({ assessment: expect.objectContaining({ score: 5 }) });

      const mentioned = await f.service.handleWebhook(f.endpoint.publicId, "github", gh.signedGitHubWebhookRequest({
        event: "issue_comment", delivery: randomUUID(), webhookSecret: f.webhookSecret,
        payload: { action: "created", installation: { id: 2468 }, repository: REPOSITORY, sender: { id: 42, login: "octocat", type: "User" },
          issue: { number: 419, title: "Another change", body: "", user: { id: 42, login: "octocat", type: "User" }, pull_request: { url: "https://api.github.com/pulls/419" } },
          comment: { id: 41901, body: `@${f.endpoint.botUsername} please review`, user: { id: 42, login: "octocat", type: "User" },
            created_at: new Date().toISOString(), updated_at: new Date().toISOString(), html_url: "https://github.com/paperclipai/paperclip/pull/419#issuecomment-41901" } },
      }));
      expect(mentioned.status).toBeLessThan(300);
      await expect.poll(async () => (await h.readChatConversationsByEndpointId(f.endpoint.id)).map(row => row.externalThreadId), { timeout: 10_000 })
        .toContain("github:paperclipai/paperclip:419");
    });
  });

  describe("a head the policy refuses", () => {
    it.each([
      ["a draft, with draft reviews off", {}, { draft: true }],
      ["an excluded label", { excludedLabels: ["wip"] }, { labels: [{ name: "wip" }] }],
    ])("does nothing for %s", async (_name, defaults, overrides) => {
      const f = await sweptFixture(defaults);
      const head = "f".repeat(40);
      f.setOpen([pull(84, head, overrides)]);
      const deliveries = await f.deliveries();
      const t0 = Date.now();
      expect(await f.sweep(t0)).toEqual({ started: 0 });
      expect(await f.sweep(t0 + 4 * GRACE_MS)).toEqual({ started: 0 });
      expect(f.listReads).toHaveLength(2);
      expect(await f.reviewsOf(84, head)).toHaveLength(0);
      expect(await f.checkActionsOf(head)).toHaveLength(0);
      expect(await f.sweepLines()).toHaveLength(0);
      // No skip line either.
      expect(await f.deliveries()).toBe(deliveries);
    });
  });
});
