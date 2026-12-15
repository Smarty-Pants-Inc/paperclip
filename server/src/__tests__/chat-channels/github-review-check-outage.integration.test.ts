import { generateKeyPairSync, randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { and, eq, inArray } from "drizzle-orm";
import { beforeAll, expect, it } from "vitest";
import { chatActions, chatEndpointLeases, chatEndpoints, chatGitHubReviews, chatMessageLinks, heartbeatRuns } from "@paperclipai/db";
import { githubReviewCheckService } from "../../services/chat-github-checks.js";
import { completedGithubAction } from "../../services/chat-channels/github/idle-history-proof.js";
import { githubAutomaticReviewEvent } from "../../services/chat-github-events.js";
import { githubChatReviewService } from "../../services/chat-github-reviews.js";
import { type TestDb, describeEmbeddedPostgres } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

// An automatic review admitted just before GitHub refused the bot's App
// credential, as during an App key rotation: the run's GitHub calls are
// refused, so it never claims the review, and the review's check action is the
// only writer left. Real admission, check worker and Postgres; GitHub at fetch.
describeEmbeddedPostgres("chat channels: github review check through a GitHub outage", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });
  const gh = createGitHubHarness(h);
  const rev = createGitHubReviewHarness(h, gh);

  async function admittedReview() {
    const f = await rev.reviewBotFixture();
    const pull = { number: 418, title: "Review", body: "", state: "open", merged: false, draft: false,
      base: { sha: "a".repeat(40), ref: "master" }, head: { sha: "b".repeat(40) },
      user: { id: 42, login: "octocat", type: "User" }, labels: [] };
    let outage: number | null = null;
    const checks: Array<{ status: string; conclusion?: string; title: string }> = [];
    const calls: string[] = [];
    f.setSupplementalProviderFetch(async (input, init) => {
      const url = String(input);
      calls.push(url);
      if (outage) return Response.json({ message: "injected GitHub refusal" }, { status: outage });
      if (url.endsWith("/pulls/418")) return Response.json(pull);
      if (url.includes("/check-runs?")) return Response.json({ check_runs: [] });
      if (url.includes("/check-runs") && init?.method && init.method !== "GET") {
        const body = JSON.parse(String(init.body));
        checks.push({ status: body.status, conclusion: body.conclusion, title: body.output.title });
        return Response.json({ id: 419, html_url: "https://github.com/checks/419" });
      }
      return undefined;
    });
    const worker = githubReviewCheckService(db, f.providerFetch);
    // Admits one pull request event and waits until its review, wake comment and acknowledgement are settled.
    const admit = async (event: string, delivery: string = randomUUID()) => {
      const admitted = await f.service.handleWebhook(f.endpoint.publicId, "github", gh.signedGitHubWebhookRequest({
        event: "pull_request", delivery, webhookSecret: f.webhookSecret, payload: { action: event,
          installation: { id: 2468 }, sender: { id: 42, login: "octocat" }, pull_request: pull,
          repository: { id: 97531, full_name: "paperclipai/paperclip", name: "paperclip", owner: { id: 1357, login: "paperclipai" } } } }));
      expect(admitted.status).toBe(202);
      const own = async () => (await db.select().from(chatGitHubReviews).where(eq(chatGitHubReviews.endpointId, f.endpoint.id)))
        .find(row => row.event.deliveryId === delivery);
      await expect.poll(async () => !!(await own()), { timeout: 10_000 }).toBe(true);
      const review = (await own())!;
      expect(review).toMatchObject({ state: "queued", runId: null });
      // The run is found through the delivery's wake comment, linked once admission finishes.
      await expect.poll(async () => (await db.select({ commentId: chatMessageLinks.commentId }).from(chatMessageLinks)
        .where(eq(chatMessageLinks.deliveryId, review.deliveryId))).some(link => link.commentId), { timeout: 10_000 }).toBe(true);
      // Admission's own GitHub work (its acknowledgement) holds the endpoint's leases until it finishes.
      await expect.poll(async () => (await db.select({ id: chatEndpointLeases.id }).from(chatEndpointLeases)
        .where(eq(chatEndpointLeases.endpointId, f.endpoint.id))).length, { timeout: 10_000 }).toBe(0);
      const action = async () => (await db.select().from(chatActions).where(and(eq(chatActions.endpointId, f.endpoint.id),
        eq(chatActions.kind, "github_review_check"), eq(chatActions.providerActionId, `github-check:${delivery}`))))[0];
      // Stands in for the wait until the action's saved retry time.
      const due = async () => {
        const current = await action();
        await db.update(chatActions).set({ result: { ...current.result, retryAt: new Date(0).toISOString() } })
          .where(eq(chatActions.id, current.id));
      };
      const pass = async () => { await due(); await worker.processPending(); };
      const startRun = async (status: string) => (await db.insert(heartbeatRuns).values({ companyId: f.companyId,
        agentId: f.assignedAgentId, status, runtimeMode: "native", contextSnapshot: await h.chatWakeContext({
          endpointId: f.endpoint.id, issueId: review.issueId, provider: "github", providerMessageId: `pr-event:${delivery}` }) })
        .returning())[0];
      const read = async () => (await db.select().from(chatGitHubReviews).where(eq(chatGitHubReviews.id, review.id)))[0];
      return { review, action, due, pass, startRun, read };
    };
    const first = await admit("opened");
    // Before the run starts, the check says the review is waiting.
    await first.pass();
    expect(checks.at(-1)).toMatchObject({ status: "queued" });
    const { review, action, due, pass, startRun, read } = first;
    return { ...f, pull, review, worker, action, due, pass, startRun, read, checks, calls, admit,
      setOutage: (status: number | null) => { outage = status; } };
  }

  // Whether the idle history proof counts the check as finished work.
  const finishedInIdleHistory = async (id: string) => (await db.$client.unsafe(
    `select (${completedGithubAction("a")}) as done from chat_actions a where a.id = $1`, [id]))[0]?.done;

  async function reconnectWithNewKey(f: Awaited<ReturnType<typeof admittedReview>>) {
    const privateKey = generateKeyPairSync("rsa", { modulusLength: 2048 })
      .privateKey.export({ type: "pkcs8", format: "pem" }).toString();
    await f.service.configure(f.endpoint.id, { action: "reconnect",
      credentials: { appId: String(f.endpoint.botExternalId), privateKey } }, "owner-user");
  }

  it.each([401, 429])("settles a review whose run ended while every GitHub call got HTTP %s, once GitHub answers again", async status => {
    const f = await admittedReview();
    f.setOutage(status);
    // The run's review tools are refused, so it ends without claiming the review.
    await f.startRun("succeeded");
    for (let attempt = 0; attempt < 8; attempt++) await f.pass();
    const failedAt = Date.now();
    const waiting = await f.action();
    expect(waiting).toMatchObject({ status: "failed", result: { attempts: 8, retryable: true, code: "check_publication_failed" } });
    expect(Date.parse(String(waiting.result?.retryAt)) - failedAt).toBeGreaterThan(3_500_000);
    // Nothing reads it again before its retry time.
    const calls = f.calls.length;
    await f.worker.processPending();
    expect(f.calls).toHaveLength(calls);
    expect((await f.read()).state).toBe("queued");
    f.setOutage(null);
    await f.pass();
    expect(await f.read()).toMatchObject({ state: "incomplete", assessment: null });
    expect(f.checks.at(-1)).toMatchObject({ status: "completed", conclusion: "action_required",
      title: "Agent finished without a complete assessment" });
    expect(await f.action()).toMatchObject({ status: "processed" });
  });

  it("settles the review with the new key after the App is reconnected during the outage", async () => {
    const f = await admittedReview();
    f.setOutage(401);
    await f.startRun("succeeded");
    for (let attempt = 0; attempt < 8; attempt++) await f.pass();
    expect((await f.read()).state).toBe("queued");
    // The person replaces the App's private key through Reconnect, which starts a new connection generation.
    f.setOutage(null);
    await reconnectWithNewKey(f);
    await f.pass();
    expect(await f.read()).toMatchObject({ state: "incomplete", assessment: null });
    expect(f.checks.at(-1)).toMatchObject({ status: "completed", conclusion: "action_required",
      title: "Agent finished without a complete assessment" });
    expect(await f.action()).toMatchObject({ status: "processed" });
  });

  it("ends an older check instead of writing a newer review of the same head", async () => {
    const f = await admittedReview();
    f.setOutage(401);
    await f.startRun("succeeded");
    for (let attempt = 0; attempt < 8; attempt++) await f.pass();
    f.setOutage(null);
    await reconnectWithNewKey(f);
    // The pull request is reopened on the same head during the hourly wait: a newer review with its own check.
    const newer = await f.admit("reopened");
    await newer.pass();
    expect(f.checks.at(-1)).toMatchObject({ status: "queued" });
    // Then the older check's retry time arrives, before the newer review's run starts.
    await f.pass();
    expect(await f.action()).toMatchObject({ status: "cancelled", result: { code: "superseded" } });
    expect(await f.read()).toMatchObject({ state: "superseded", assessment: null });
    expect(await finishedInIdleHistory((await f.action()).id)).toBe(true);
    expect(await newer.read()).toMatchObject({ state: "queued", runId: null, assessment: null });
    expect(f.checks.at(-1)).toMatchObject({ status: "queued" });
    // The newer review's own check follows its own run.
    const run = await newer.startRun("running");
    await newer.pass();
    expect(await newer.read()).toMatchObject({ state: "running", runId: run.id });
    expect(f.checks.at(-1)).toMatchObject({ status: "in_progress" });
  });

  it("keeps a check that runs before its own review queued, then follows its own run", async () => {
    // The newer event's check is added at admission and can run before task
    // preparation adds its own review. It must not report the older review.
    const f = await admittedReview();
    const older = await f.startRun("succeeded");
    await db.update(chatGitHubReviews).set({ runId: older.id }).where(eq(chatGitHubReviews.id, f.review.id));
    f.setOutage(401);
    for (let attempt = 0; attempt < 7; attempt++) await f.pass();
    f.setOutage(null);
    const delivery = randomUUID();
    const [endpoint] = await db.select().from(chatEndpoints).where(eq(chatEndpoints.id, f.endpoint.id));
    await f.worker.enqueue(endpoint, { ...f.review.event, deliveryId: delivery }, true, "authorized");
    const newerAction = async () => (await db.select().from(chatActions).where(and(eq(chatActions.endpointId, f.endpoint.id),
      eq(chatActions.providerActionId, `github-check:${delivery}`))))[0];
    await f.worker.processPending();
    expect(await newerAction()).toMatchObject({ status: "received", result: { state: "queued" } });
    expect(f.checks.at(-1)).toMatchObject({ status: "queued" });
    expect(await f.read()).toMatchObject({ state: "queued", runId: older.id });
    // Its own review arrives, and its run starts.
    const newer = await f.admit("reopened", delivery);
    const run = await newer.startRun("running");
    await newer.pass();
    expect(await newer.read()).toMatchObject({ state: "running", runId: run.id });
    expect(f.checks.at(-1)).toMatchObject({ status: "in_progress" });
    // The older check's retry ends it without writing the newer review.
    await f.pass();
    expect(await f.action()).toMatchObject({ status: "cancelled", result: { code: "superseded" } });
    expect(await newer.read()).toMatchObject({ state: "running", runId: run.id });
    // The newer check follows its own run to the end.
    await db.update(heartbeatRuns).set({ status: "succeeded" }).where(eq(heartbeatRuns.id, run.id));
    await newer.pass();
    expect(await newer.read()).toMatchObject({ state: "incomplete", runId: run.id, assessment: null });
    expect(await newer.action()).toMatchObject({ status: "processed" });
    expect(f.checks.at(-1)).toMatchObject({ status: "completed", title: "Agent finished without a complete assessment" });
  });

  it("keeps a reopened head's check for its own review when an older review of the head is assessed", async () => {
    // An older review of the head has an assessment. A same-head reopen's
    // check runs before task preparation adds its own review.
    const f = await admittedReview();
    const older = await f.startRun("succeeded");
    await db.update(chatGitHubReviews).set({ runId: older.id, state: "completed", conclusion: "success",
      assessment: { reviewedCommit: f.review.headSha, score: 5, complete: true, summary: "Reviewed", rationale: "Reviewed",
        coverage: { reviewedPaths: [], omittedPaths: [], limitations: [] }, findings: [] } })
      .where(eq(chatGitHubReviews.id, f.review.id));
    const delivery = randomUUID();
    const [endpoint] = await db.select().from(chatEndpoints).where(eq(chatEndpoints.id, f.endpoint.id));
    await f.worker.enqueue(endpoint, { ...f.review.event, deliveryId: delivery }, true, "authorized");
    const newerAction = async () => (await db.select().from(chatActions).where(and(eq(chatActions.endpointId, f.endpoint.id),
      eq(chatActions.providerActionId, `github-check:${delivery}`))))[0];
    await f.worker.processPending();
    expect(await newerAction()).toMatchObject({ status: "received", result: { state: "queued" } });
    // Its own review arrives, and its run ends without an assessment.
    const newer = await f.admit("reopened", delivery);
    const run = await newer.startRun("succeeded");
    await newer.pass();
    expect(await newer.read()).toMatchObject({ state: "incomplete", runId: run.id, assessment: null });
    expect(await newerAction()).toMatchObject({ status: "processed", result: { state: "incomplete" } });
    expect(await f.read()).toMatchObject({ state: "completed", runId: older.id });
  });

  it("leaves an assessed head's check to its assessment when a refused event's check has no review", async () => {
    const f = await admittedReview();
    await db.update(chatGitHubReviews).set({ state: "completed", conclusion: "success",
      assessment: { reviewedCommit: f.review.headSha, score: 5, complete: true, summary: "Reviewed", rationale: "Reviewed",
        coverage: { reviewedPaths: [], omittedPaths: [], limitations: [] }, findings: [] } })
      .where(eq(chatGitHubReviews.id, f.review.id));
    const delivery = randomUUID();
    const [endpoint] = await db.select().from(chatEndpoints).where(eq(chatEndpoints.id, f.endpoint.id));
    await f.worker.enqueue(endpoint, { ...f.review.event, deliveryId: delivery }, false, "not_authorized");
    const writes = f.checks.length;
    await f.worker.processPending();
    expect((await db.select().from(chatActions).where(and(eq(chatActions.endpointId, f.endpoint.id),
      eq(chatActions.providerActionId, `github-check:${delivery}`))))[0])
      .toMatchObject({ status: "processed", result: { code: "assessment_owns_check", reviewId: f.review.id } });
    expect(f.checks).toHaveLength(writes);
  });

  it("never settles a manual review that started after a refused automatic check", async () => {
    // A refused automatic event gets a check but no review. An authorized
    // mention then starts a manual review of the same head.
    const f = await rev.toolReplyFixture("github:paperclipai/paperclip:418");
    const head = "b".repeat(40);
    let refuse = true;
    f.setSupplementalProviderFetch(async (input, init) => {
      const url = String(input);
      if (url.endsWith("/pulls/418")) return Response.json({ number: 418, title: "Review", body: "", state: "open", draft: false,
        head: { sha: head }, base: { sha: "a".repeat(40), ref: "master" }, user: { id: 42, login: "octocat", type: "User" }, labels: [] });
      if (url.includes("/check-runs?")) return Response.json({ check_runs: [] });
      if (url.includes("/check-runs") && init?.method && init.method !== "GET")
        return refuse ? Response.json({ message: "Validation Failed" }, { status: 422 })
          : Response.json({ id: 419, html_url: "https://github.com/checks/419" });
      return undefined;
    });
    const worker = githubReviewCheckService(db, f.providerFetch);
    const [endpoint] = await db.select().from(chatEndpoints).where(eq(chatEndpoints.id, f.endpoint.id));
    const event = githubAutomaticReviewEvent({ action: "opened", repository: { id: 97531, full_name: "paperclipai/paperclip" },
      sender: { id: 99, login: "outsider" }, pull_request: { number: 418, title: "Review", body: "", draft: false,
        base: { sha: "a".repeat(40), ref: "master" }, head: { sha: head }, user: { id: 99, login: "outsider" }, labels: [] } },
    randomUUID())!;
    await worker.enqueue(endpoint, event, false, "not_authorized");
    const refused = async () => (await db.select().from(chatActions).where(and(eq(chatActions.endpointId, f.endpoint.id),
      eq(chatActions.providerActionId, `github-check:${event.deliveryId}`))))[0];
    const passRefused = async () => {
      const current = await refused();
      await db.update(chatActions).set({ result: { ...current.result, retryAt: new Date(0).toISOString() } })
        .where(eq(chatActions.id, current.id));
      await worker.processPending();
    };
    for (let attempt = 0; attempt < 7; attempt++) await passRefused();
    expect(await refused()).toMatchObject({ status: "failed", result: { attempts: 7, retryable: true } });
    await githubChatReviewService(db, f.providerFetch).execute(f.session, "begin_review", { reviewedCommit: head });
    const [manual] = await db.select().from(chatGitHubReviews).where(eq(chatGitHubReviews.endpointId, f.endpoint.id));
    expect(manual).toMatchObject({ state: "running", runId: f.run.id });
    await passRefused();
    expect((await db.select().from(chatGitHubReviews).where(eq(chatGitHubReviews.id, manual.id)))[0])
      .toMatchObject({ state: "running", runId: f.run.id, conclusion: null });
  });

  it("settles its own ended review locally when the connection is paused during the outage", async () => {
    const f = await admittedReview();
    f.setOutage(401);
    await f.startRun("succeeded");
    for (let attempt = 0; attempt < 8; attempt++) await f.pass();
    f.setOutage(null);
    // The connection was live before the person paused it.
    await db.update(chatEndpoints).set({ status: "active" }).where(eq(chatEndpoints.id, f.endpoint.id));
    await f.service.configure(f.endpoint.id, { action: "pause" }, "owner-user");
    const calls = f.calls.length;
    await f.pass();
    expect(await f.action()).toMatchObject({ status: "cancelled", result: { code: "connection_changed" } });
    expect(await f.read()).toMatchObject({ state: "incomplete", conclusion: "action_required", assessment: null });
    expect(f.calls).toHaveLength(calls);
    // Reconnecting later does not reopen it.
    await reconnectWithNewKey(f);
    await f.pass();
    expect(await f.read()).toMatchObject({ state: "incomplete" });
  });

  it("still ends the check when the connection stops serving the repository", async () => {
    const f = await admittedReview();
    f.setOutage(401);
    await f.startRun("succeeded");
    for (let attempt = 0; attempt < 8; attempt++) await f.pass();
    f.setOutage(null);
    const saved = await f.management.configuration(f.endpoint.id, "owner-user");
    await f.management.saveConfiguration(f.endpoint.id, { expectedRevision: saved.revision,
      configuration: { ...saved.configuration, toolsEnabled: false } }, "owner-user");
    const calls = f.calls.length;
    await f.pass();
    expect(await f.action()).toMatchObject({ status: "cancelled", result: { code: "connection_changed" } });
    expect(f.calls).toHaveLength(calls);
  });

  it("retires a review whose head moved during the outage through the stale-head path", async () => {
    const f = await admittedReview();
    f.setOutage(401);
    await f.startRun("succeeded");
    for (let attempt = 0; attempt < 8; attempt++) await f.pass();
    f.pull.head = { sha: "c".repeat(40) };
    f.setOutage(null);
    await f.pass();
    expect(await f.read()).toMatchObject({ state: "superseded", assessment: null });
    expect(await f.action()).toMatchObject({ status: "cancelled", result: { code: "stale_head" } });
  });

  it("keeps a live review of the current head through the outage", async () => {
    const f = await admittedReview();
    f.setOutage(401);
    const run = await f.startRun("running");
    for (let attempt = 0; attempt < 8; attempt++) await f.pass();
    expect((await f.read()).state).toBe("queued");
    f.setOutage(null);
    await f.pass();
    expect(await f.read()).toMatchObject({ state: "running", runId: run.id, assessment: null });
    expect(f.checks.at(-1)).toMatchObject({ status: "in_progress", title: "Agent is reviewing this commit" });
    expect(await f.action()).toMatchObject({ status: "received" });
  });

  it.each([
    ["a credential GitHub refuses for a day", 401, 8 + 24],
    ["a permanent refusal", 422, 8],
  ])("stops retrying %s and settles the review", async (_name, status, attempts) => {
    const f = await admittedReview();
    f.setOutage(status);
    await f.startRun("succeeded");
    for (let attempt = 0; attempt < attempts - 1; attempt++) await f.pass();
    expect(await f.action()).toMatchObject({ status: "failed", result: { attempts: attempts - 1, retryable: true } });
    expect((await f.read()).state).toBe("queued");
    expect(await finishedInIdleHistory((await f.action()).id)).toBe(false);
    await f.pass();
    expect(await f.action()).toMatchObject({ status: "failed",
      result: { attempts, retryable: false, code: "check_publication_exhausted" } });
    expect(await finishedInIdleHistory((await f.action()).id)).toBe(true);
    expect(await f.read()).toMatchObject({ state: "incomplete", conclusion: "action_required", assessment: null });
    const calls = f.calls.length;
    f.setOutage(null);
    await f.pass();
    expect(f.calls).toHaveLength(calls);
  });
  it.each([
    ["was merged on the same head", { state: "closed", merged: true }, "incomplete", "processed"],
    ["moved to another head", { head: { sha: "c".repeat(40) } }, "superseded", "cancelled"],
  ] as const)("recovers a check that ran out of retries before the fix, once its pull request %s", async (_name, change, state, status) => {
    const f = await admittedReview();
    await f.startRun("succeeded");
    // Before the fix, 8 refused attempts left the check failed for good and its review queued.
    const exhausted = await f.action();
    const gaveUp = { attempts: 8, retryable: false, retryAt: new Date().toISOString(), code: "check_publication_failed" };
    await db.update(chatActions).set({ status: "failed", result: gaveUp }).where(eq(chatActions.id, exhausted.id));
    // Rows the recovery must leave alone: another head whose review was settled, a head with
    // no review, and another failure code.
    const otherHead = "d".repeat(40);
    await db.insert(chatGitHubReviews).values({ ...f.review, id: randomUUID(), headSha: otherHead,
      deliveryId: randomUUID(), state: "incomplete", runId: null });
    const untouched = await db.insert(chatActions).values([
      { payload: { ...exhausted.payload, event: { ...(exhausted.payload.event as object), headSha: otherHead } }, result: gaveUp },
      { payload: { ...exhausted.payload, event: { ...(exhausted.payload.event as object), headSha: "e".repeat(40) } }, result: gaveUp },
      { payload: exhausted.payload, result: { ...gaveUp, code: "another_failure" } },
    ].map(row => ({ ...row, companyId: exhausted.companyId, endpointId: exhausted.endpointId, kind: "github_review_check",
      providerActionId: `untouched:${randomUUID()}`, status: "failed" as const }))).returning();
    const calls = f.calls.length;
    await f.worker.processPending();
    expect(f.calls).toHaveLength(calls);
    expect((await f.read()).state).toBe("queued");
    const migration = await readFile(path.resolve(path.dirname(fileURLToPath(import.meta.url)),
      "../../../../packages/db/src/migrations/0539_recover_exhausted_github_review_checks.sql"), "utf8");
    await db.$client.unsafe(migration);
    const byId = (rows: typeof untouched) => [...rows].sort((a, b) => a.id.localeCompare(b.id))
      .map(row => [row.id, row.status, row.result]);
    expect(byId(await db.select().from(chatActions).where(inArray(chatActions.id, untouched.map(row => row.id)))))
      .toEqual(byId(untouched));
    await db.delete(chatActions).where(inArray(chatActions.id, untouched.map(row => row.id)));
    expect(await f.action()).toMatchObject({ status: "failed",
      result: { attempts: 0, retryable: true, code: "recovered_after_exhausted_retries" } });
    Object.assign(f.pull, change);
    const writes = f.checks.length;
    await f.worker.processPending();
    expect(await f.read()).toMatchObject({ state, assessment: null });
    expect((await f.action()).status).toBe(status);
    // A merged pull request gets no check text: its review is settled locally.
    if (status === "processed") {
      expect(await f.action()).toMatchObject({ result: { code: "pull_request_closed", state: "incomplete" } });
      expect(f.checks).toHaveLength(writes);
      expect(await finishedInIdleHistory((await f.action()).id)).toBe(true);
    }
  });

  it("keeps following a review whose pull request merged before its run claimed it, and settles it without a check", async () => {
    const f = await admittedReview();
    Object.assign(f.pull, { state: "closed", merged: true });
    const writes = f.checks.length;
    await f.pass();
    expect(await f.action()).toMatchObject({ status: "received", result: { state: "queued" } });
    expect((await f.read()).state).toBe("queued");
    // After the merge the review run starts and claims the review through the real review tool.
    const run = await f.startRun("running");
    await githubChatReviewService(db, f.providerFetch).execute({ companyId: f.companyId, agentId: f.assignedAgentId,
      issueId: f.review.issueId, runId: run.id }, "begin_review", { reviewedCommit: f.review.headSha });
    expect(await f.read()).toMatchObject({ state: "running", runId: run.id });
    await f.pass();
    expect(await f.action()).toMatchObject({ status: "received", result: { state: "running" } });
    // The run fails without an assessment: the check settles the review locally.
    await db.update(heartbeatRuns).set({ status: "failed" }).where(eq(heartbeatRuns.id, run.id));
    await f.pass();
    expect(await f.read()).toMatchObject({ state: "error", runId: run.id, assessment: null });
    expect(await f.action()).toMatchObject({ status: "processed", result: { code: "pull_request_closed", state: "error" } });
    expect(f.checks).toHaveLength(writes);
  });

  it.each([
    ["merged", { state: "closed", merged: true }],
    ["closed", { state: "closed", merged: false }],
  ] as const)("settles a review locally and posts no check when its pull request was %s during the outage", async (_name, change) => {
    const f = await admittedReview();
    f.setOutage(401);
    await f.startRun("succeeded");
    for (let attempt = 0; attempt < 8; attempt++) await f.pass();
    Object.assign(f.pull, change);
    f.setOutage(null);
    const writes = f.checks.length;
    await f.pass();
    expect(await f.read()).toMatchObject({ state: "incomplete", conclusion: "action_required", assessment: null });
    expect(await f.action()).toMatchObject({ status: "processed", result: { code: "pull_request_closed", state: "incomplete" } });
    expect(f.checks).toHaveLength(writes);
  });
});
