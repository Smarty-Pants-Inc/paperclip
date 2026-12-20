import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { beforeAll, expect, it } from "vitest";
import { chatActions, chatDeliveries, chatGitHubReviews, heartbeatRuns } from "@paperclipai/db";
import { githubChatReviewService } from "../../services/chat-github-reviews.js";
import { githubReviewCheckService } from "../../services/chat-github-checks.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { registerChatDeliveryWork } from "../../services/chat-delivery-work.js";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { registerGitHubReviewProjectionWork } from "../../services/chat-channels/github/review-projection-work.js";
import { type TestDb, describeEmbeddedPostgres } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

// Fork-only: a PR created through the API carries no labels, so the label that
// completes requiredLabels starts the review, and a head has one review.
describeEmbeddedPostgres("chat channels: github review started by a label", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });
  const gh = createGitHubHarness(h);
  const rev = createGitHubReviewHarness(h, gh);
  const headA = "d".repeat(40);
  const headB = "e".repeat(40);

  // A review bot whose repository requires the native-sample label, and one pull request on headA.
  async function labeledPull() {
    const f = await rev.reviewBotFixture();
    const saved = await f.management.configuration(f.endpoint.id, "owner-user");
    await f.management.saveConfiguration(f.endpoint.id, { expectedRevision: saved.revision, configuration: {
      ...saved.configuration, defaults: { ...saved.configuration.defaults, reviewDrafts: true,
        events: [...new Set([...saved.configuration.defaults.events, "opened" as const, "reopened" as const, "synchronize" as const])],
        requiredLabels: ["native-sample"] } } }, "owner-user");
    const pull = { number: 419, title: "Review", body: "", state: "open", draft: true,
      base: { sha: "a".repeat(40), ref: "master" }, head: { sha: headA },
      user: { id: 42, login: "octocat", type: "User" }, labels: [] as Array<{ name: string }> };
    f.setSupplementalProviderFetch(async (input, init) => {
      const url = String(input);
      if (url.endsWith("/pulls/419")) return Response.json(pull);
      if (url.includes("/pulls/419/files?"))
        return Response.json([{ filename: "src/math.ts", status: "modified", patch: "@@ -1 +1 @@\n-old\n+new" }]);
      if (url.includes("/check-runs?")) return Response.json({ check_runs: [] });
      if (url.includes("/check-runs") && init?.method) return Response.json({ id: 420, html_url: "https://github.com/checks/420" });
      return undefined;
    });
    const webhook = (action: string, delivery: string, label?: string) => f.service.handleWebhook(f.endpoint.publicId, "github",
      gh.signedGitHubWebhookRequest({ event: "pull_request", delivery, webhookSecret: f.webhookSecret, payload: {
        action, ...(label ? { label: { name: label } } : {}), installation: { id: 2468 },
        repository: { id: 97531, full_name: "paperclipai/paperclip", name: "paperclip", owner: { id: 1357, login: "paperclipai" } },
        sender: { id: 42, login: "octocat" }, pull_request: pull } }));
    const reviews = () => db.select().from(chatGitHubReviews).where(eq(chatGitHubReviews.endpointId, f.endpoint.id));
    const deliveries = () => db.select().from(chatDeliveries).where(eq(chatDeliveries.endpointId, f.endpoint.id));
    const filtered = async () => (await deliveries()).filter(row => row.state === "filtered")
      .map(row => (row.normalizedEvent as { filtering?: { reason?: string } }).filtering?.reason).sort();
    const admitted = async (delivery: string) => (await deliveries())
      .filter(row => (row.normalizedEvent.githubAutomatic as { context?: { deliveryId?: string } } | undefined)
        ?.context?.deliveryId === delivery);
    const actions = async (kind: string) => (await db.select().from(chatActions).where(eq(chatActions.endpointId, f.endpoint.id)))
      .filter(row => row.kind === kind);
    // Waits until an admitted delivery's wake has settled; a filtered delivery has nothing to wait for. A wake
    // that meets the webhook ingress holding the endpoint row does not wait for it: it is retried by the app's
    // delivery worker, so that worker runs while this waits.
    const handled = async (delivery: string) => {
      const errors: unknown[] = [];
      const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
      try {
        await registerChatDeliveryWork(coordinator, f.service, () => true).ready;
        await expect.poll(async () => {
          const wakes = await actions("inbound_wakeup");
          return (await admitted(delivery)).every(row => row.state === "filtered" || row.state === "failed" ||
            (row.state === "processed" && wakes.some(wake => wake.deliveryId === row.id && ["processed", "failed", "cancelled"].includes(wake.status))));
        }, { timeout: 10_000 }).toBe(true);
      } finally {
        await coordinator.stop();
      }
      expect(errors).toEqual([]);
    };
    const checks = async () => (await actions("github_review_check")).filter(row => (row.payload as { admitted?: boolean }).admitted);
    // The run a delivery's wake starts, once its reviewer has begun the review of the head.
    const begin = async (head: string, delivery: string) => {
      const receipt = (await reviews()).find(row => row.headSha === head)!;
      const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.assignedAgentId,
        status: "running", runtimeMode: "native", contextSnapshot: await h.chatWakeContext({ endpointId: f.endpoint.id,
          issueId: receipt.issueId, provider: "github", providerMessageId: `pr-event:${delivery}` }) }).returning();
      const session = { companyId: f.companyId, agentId: f.assignedAgentId, issueId: receipt.issueId, runId: run.id };
      const tools = githubChatReviewService(db, f.providerFetch);
      await tools.execute(session, "begin_review", { reviewedCommit: head });
      return { run, session, tools };
    };
    const assess = async (head: string, delivery: string) => {
      const { run, session, tools } = await begin(head, delivery);
      await tools.execute(session, "submit_review", { reviewedCommit: head, score: 5, complete: true,
        summary: "Ready", rationale: "Reviewed the file",
        coverage: { reviewedPaths: ["src/math.ts"], omittedPaths: [], limitations: [] }, findings: [] });
      await db.update(heartbeatRuns).set({ status: "succeeded" }).where(eq(heartbeatRuns.id, run.id));
    };
    // The check worker's pass: an assessed head's check is settled as owned by its assessment.
    const settleChecks = () => githubReviewCheckService(db, f.providerFetch).processPending();
    // What one delivery left behind for this pull request.
    const outcome = async (status: number, delivery: string) => {
      await handled(delivery);
      return { status, admitted: (await admitted(delivery)).length, reviews: (await reviews()).length,
        wakes: (await actions("inbound_wakeup")).length, checks: (await checks()).length, filtered: await filtered() };
    };
    // The context an admitted delivery carries into its review.
    const context = async (delivery: string) => (await admitted(delivery))
      .map(row => (row.normalizedEvent.githubAutomatic as { context: Record<string, unknown> }).context);
    // The server's check and review projection workers, run until `settled` holds. The check worker waits for the
    // pull's publication lane and publishes a changed state before the check's saved poll deadline.
    const serveChecks = async (settled: () => Promise<boolean>) => {
      const errors: unknown[] = [];
      const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
      try {
        await registerGitHubReviewProjectionWork(db, coordinator, () => true).ready;
        await githubReviewCheckService(db, f.providerFetch).registerCheckWork(coordinator, () => true).ready;
        await expect.poll(settled, { timeout: 15_000 }).toBe(true);
      } finally {
        await coordinator.stop();
      }
      expect(errors).toEqual([]);
    };
    return { f, pull, webhook, reviews, deliveries, filtered, admitted, handled, actions, checks, begin, assess, settleChecks,
      serveChecks, outcome, context };
  }

  it.each(["sequential", "concurrent"])("admits one review per head: %s label and reopen give one request and one wake", async timing => {
    const { f, pull, webhook, reviews, filtered, admitted, handled, actions, assess } = await labeledPull();

    // The create call carries no labels: the opened notice is filtered.
    expect((await webhook("opened", randomUUID())).status).toBe(200);
    expect(await reviews()).toEqual([]);
    expect(await filtered()).toEqual(["required_label_missing"]);

    // A label that is not required starts nothing.
    pull.labels = [{ name: "docs" }];
    const docs = randomUUID();
    expect((await webhook("labeled", docs, "docs")).status).toBe(200);
    expect(await admitted(docs)).toEqual([]);
    expect(await filtered()).toEqual(["label_not_required", "required_label_missing"]);

    // The required label on an unassessed head is admitted, as opened.
    pull.labels = [{ name: "native-sample" }];
    const labeled = randomUUID(), reopened = randomUUID();
    const label = () => webhook("labeled", labeled, "native-sample");
    const reopen = () => webhook("reopened", reopened);
    if (timing === "concurrent") {
      // Stop only the check insert, not the webhook ingress rows in the same table.
      // The reopen reaches either its own insert (the race) or the label's head lock.
      const gate = `check_gate_${randomUUID().replaceAll("-", "")}`;
      await db.execute(sql.raw(`create function ${gate}() returns trigger language plpgsql as $$ begin
        perform pg_advisory_xact_lock(hashtextextended('${gate}', 0)); return NEW; end $$`));
      try {
        await db.execute(sql.raw(`create trigger ${gate} before insert on chat_actions for each row
          when (NEW.kind = 'github_review_check' and NEW.endpoint_id = '${f.endpoint.id}') execute function ${gate}()`));
        const pair = await db.transaction(async tx => {
          await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${gate}, 0))`);
          const waiting = async () => (await tx.execute(sql`
            with writers as (select pid from pg_locks where locktype = 'advisory' and not granted
              and pg_backend_pid() = any(pg_blocking_pids(pid)))
            select distinct pid from pg_locks where not granted and
              (pid in (select pid from writers) or pg_blocking_pids(pid) && array(select pid from writers))`)).length;
          const first = label();
          await expect.poll(waiting, { timeout: 10_000 }).toBe(1);
          const second = reopen();
          await expect.poll(waiting, { timeout: 10_000 }).toBe(2);
          return { first, second };
        });
        const responses = await Promise.all([pair.first, pair.second]);
        expect(responses.map(response => response.status)).toEqual([202, 200]);
      } finally {
        await db.execute(sql.raw(`drop trigger if exists ${gate} on chat_actions`));
        await db.execute(sql.raw(`drop function ${gate}()`));
      }
    } else {
      expect((await label()).status).toBe(202);
    }
    expect(await admitted(labeled)).toEqual([expect.objectContaining({ normalizedEvent: expect.objectContaining({
      githubAutomatic: expect.objectContaining({ context: expect.objectContaining({ event: "opened", addedLabel: "native-sample" }) }) }) })]);
    await handled(labeled);
    await expect.poll(async () => (await reviews()).length, { timeout: 10_000 }).toBe(1);
    await expect.poll(async () => (await actions("inbound_wakeup")).length, { timeout: 10_000 }).toBe(1);

    // Reopened on the same head before any assessment: no second review, no second wake.
    if (timing === "sequential") expect((await reopen()).status).toBe(200);
    expect(await admitted(reopened)).toEqual([]);
    expect(await filtered()).toEqual(["label_not_required", "required_label_missing", "review_already_pending"]);
    expect(await reviews()).toEqual([expect.objectContaining({ headSha: headA })]);
    expect(await actions("inbound_wakeup")).toHaveLength(1);
    expect((await actions("github_review_check")).filter(row => (row.payload as { admitted?: boolean }).admitted)).toHaveLength(1);

    // An assessed head: the label again starts no review.
    await assess(headA, labeled);
    const again = randomUUID();
    expect((await webhook("labeled", again, "native-sample")).status).toBe(200);
    expect(await admitted(again)).toEqual([]);
    expect(await filtered()).toEqual(["head_already_assessed", "label_not_required", "required_label_missing", "review_already_pending"]);
    expect(await reviews()).toHaveLength(1);

    // A new head after that is admitted.
    pull.head.sha = headB;
    const synchronized = randomUUID();
    expect((await webhook("synchronize", synchronized)).status).toBe(202);
    expect(await admitted(synchronized)).toHaveLength(1);
    await handled(synchronized);
    await expect.poll(async () => (await reviews()).map(review => review.headSha).sort(), { timeout: 10_000 })
      .toEqual([headA, headB]);
    expect((await actions("github_review_check")).filter(row => (row.payload as { admitted?: boolean }).admitted)
      .map(row => (row.payload as { event: { headSha: string } }).event.headSha).sort()).toEqual([headA, headB]);
  });

  it("keeps the pending review and its check when a closed pull is reopened on the same head", async () => {
    const { f, pull, webhook, reviews, checks, assess, settleChecks, outcome } = await labeledPull();
    pull.labels = [{ name: "native-sample" }];
    const labeled = randomUUID();
    expect(await outcome((await webhook("labeled", labeled, "native-sample")).status, labeled))
      .toEqual({ status: 202, admitted: 1, reviews: 1, wakes: 1, checks: 1, filtered: [] });
    const [review] = await reviews();
    const [check] = await checks();

    pull.state = "closed";
    expect((await webhook("closed", randomUUID())).status).toBe(200);
    // Let the check worker see the closed pull after the publication lease expires.
    await db.execute(sql`update chat_endpoint_leases set expires_at = now() - interval '1 second'
      where endpoint_id = ${f.endpoint.id} and lease_key = ${`github-publication:${review.repositoryId}:${pull.number}`}`);
    await settleChecks();
    expect(await checks()).toMatchObject([{ id: check.id, status: "cancelled", result: { code: "pull_closed" } }]);
    expect(await reviews()).toMatchObject([{ id: review.id, headSha: headA, assessment: null, checkId: null }]);

    pull.state = "open";
    const reopened = randomUUID();
    expect(await outcome((await webhook("reopened", reopened)).status, reopened))
      .toEqual({ status: 200, admitted: 0, reviews: 1, wakes: 1, checks: 1, filtered: ["review_already_pending"] });

    await assess(headA, labeled);
    await settleChecks();
    expect(await checks()).toMatchObject([{ id: check.id, status: "processed",
      result: { code: "assessment_owns_check", reviewId: review.id } }]);
  });

  it("reviews the head again when its review run ended without an assessment while the pull was closed", async () => {
    const { pull, webhook, reviews, checks, begin, assess, serveChecks, outcome } = await labeledPull();
    pull.labels = [{ name: "native-sample" }];
    const labeled = randomUUID();
    expect(await outcome((await webhook("labeled", labeled, "native-sample")).status, labeled))
      .toEqual({ status: 202, admitted: 1, reviews: 1, wakes: 1, checks: 1, filtered: [] });
    // The reviewer's run begins the review: the review row is now its run's.
    const { run } = await begin(headA, labeled);
    const [review] = await reviews();
    expect(review).toMatchObject({ runId: run.id, state: "running", assessment: null });
    const [check] = await checks();
    const status = async (id: string) => (await checks()).find(row => row.id === id);

    // Closed: the check worker cancels the head's check.
    pull.state = "closed";
    expect((await webhook("closed", randomUUID())).status).toBe(200);
    await serveChecks(async () => (await status(check.id))?.status === "cancelled");
    expect(await checks()).toMatchObject([{ id: check.id, status: "cancelled", result: { code: "pull_closed" } }]);

    // The run ends while the pull is closed, with no assessment: the heartbeat's teardown writer ends it.
    // The review row is no longer followed by a check, so it still reads as running.
    expect(await heartbeatService(db).terminalizeRunOnLeaseRelease(run)).toMatchObject({ id: run.id, status: "interrupted" });
    expect(await reviews()).toMatchObject([{ id: review.id, runId: run.id, state: "running", assessment: null }]);

    // Reopened on the same head: no one is reviewing it, so the reopen is a new review with its own check.
    pull.state = "open";
    const reopened = randomUUID();
    expect(await outcome((await webhook("reopened", reopened)).status, reopened))
      .toEqual({ status: 202, admitted: 1, reviews: 2, wakes: 2, checks: 2, filtered: [] });
    const fresh = (await checks()).find(row => row.id !== check.id)!;
    // The ended review is superseded, and its cancelled check stays cancelled. The head's check waits for the new review.
    await serveChecks(async () => (await reviews()).find(row => row.id === review.id)?.state === "superseded" &&
      (await status(fresh.id))?.result?.state === "queued");
    expect((await reviews()).find(row => row.id === review.id)).toMatchObject({ assessment: null, conclusion: null });
    expect(await status(check.id)).toMatchObject({ status: "cancelled", result: { code: "pull_closed" } });
    expect(await status(fresh.id)).toMatchObject({ status: "received", result: { state: "queued" } });

    // The new review is assessed, and that assessment owns the head's check.
    await assess(headA, reopened);
    const assessed = (await reviews()).find(row => row.id !== review.id)!;
    expect(assessed).toMatchObject({ headSha: headA, assessment: expect.objectContaining({ score: 5 }) });
    await serveChecks(async () => (await status(fresh.id))?.status === "processed");
    expect(await checks()).toHaveLength(2);
    expect(await status(fresh.id)).toMatchObject({ result: { code: "assessment_owns_check", reviewId: assessed.id } });
    expect(await status(check.id)).toMatchObject({ status: "cancelled", result: { code: "pull_closed" } });
  });

  it("starts no second review when the pull request is closed and reopened on its settled head", async () => {
    const { pull, webhook, reviews, actions, checks, assess, settleChecks, outcome, context } = await labeledPull();
    pull.labels = [{ name: "native-sample" }];
    const labeled = randomUUID();
    expect(await outcome((await webhook("labeled", labeled, "native-sample")).status, labeled))
      .toEqual({ status: 202, admitted: 1, reviews: 1, wakes: 1, checks: 1, filtered: [] });
    // The label delivery stands in for the lost opened notice and names the label it added.
    expect(await context(labeled)).toEqual([expect.objectContaining({ event: "opened", addedLabel: "native-sample",
      labels: ["native-sample"], headSha: headA, draft: true })]);

    // The review is assessed, and the check worker settles the head's check.
    await assess(headA, labeled);
    await settleChecks();
    expect((await checks()).map(row => [row.status, (row.result as { code?: string } | null)?.code]))
      .toEqual([["processed", "assessment_owns_check"]]);

    // Closed and reopened on the same commit: the assessed head is not reviewed again.
    pull.state = "closed";
    expect((await webhook("closed", randomUUID())).status).toBe(200);
    pull.state = "open";
    const reopened = randomUUID();
    expect(await outcome((await webhook("reopened", reopened)).status, reopened))
      .toEqual({ status: 200, admitted: 0, reviews: 1, wakes: 1, checks: 1, filtered: ["head_already_assessed"] });
    expect(await reviews()).toEqual([expect.objectContaining({ headSha: headA, assessment: expect.objectContaining({ score: 5 }) })]);
    expect(await actions("inbound_wakeup")).toHaveLength(1);
  });

  it("queues nothing for a required label added after the pull request is closed", async () => {
    const { pull, webhook, reviews, deliveries, actions, outcome } = await labeledPull();
    const opened = randomUUID();
    expect(await outcome((await webhook("opened", opened)).status, opened))
      .toEqual({ status: 200, admitted: 0, reviews: 0, wakes: 0, checks: 0, filtered: ["required_label_missing"] });

    // Closed without its label, then labeled: a closed pull request gets no review.
    pull.state = "closed";
    expect((await webhook("closed", randomUUID())).status).toBe(200);
    pull.labels = [{ name: "native-sample" }];
    const labeled = randomUUID();
    expect(await outcome((await webhook("labeled", labeled, "native-sample")).status, labeled))
      .toEqual({ status: 200, admitted: 0, reviews: 0, wakes: 0, checks: 0, filtered: ["required_label_missing"] });
    expect(await actions("github_review_check")).toEqual([]);
    expect(await deliveries()).toHaveLength(1);

    // Reopened with the label it gained while closed: that reopen starts the review.
    pull.state = "open";
    const reopened = randomUUID();
    expect(await outcome((await webhook("reopened", reopened)).status, reopened))
      .toEqual({ status: 202, admitted: 1, reviews: 1, wakes: 1, checks: 1, filtered: ["required_label_missing"] });
    expect(await reviews()).toEqual([expect.objectContaining({ headSha: headA })]);
  });

  it.each(["opened", "synchronize", "reopened", "ready_for_review"])("admits %s on a labeled pull request as itself, with no added label", async action => {
    const { pull, webhook, outcome, context } = await labeledPull();
    pull.labels = [{ name: "native-sample" }];
    const delivery = randomUUID();
    expect(await outcome((await webhook(action, delivery)).status, delivery))
      .toEqual({ status: 202, admitted: 1, reviews: 1, wakes: 1, checks: 1, filtered: [] });
    const [admittedContext] = await context(delivery);
    expect(admittedContext).toMatchObject({ event: action, labels: ["native-sample"], headSha: headA });
    expect(admittedContext).not.toHaveProperty("addedLabel");
  });

  it.each([
    { action: "unlabeled", label: "docs", state: "open" },
    { action: "edited", label: undefined, state: "open" },
    { action: "closed", label: undefined, state: "closed" },
  ])("starts nothing for $action on a labeled pull request", async ({ action, label, state }) => {
    const { pull, webhook, deliveries, outcome } = await labeledPull();
    pull.labels = [{ name: "native-sample" }];
    pull.state = state;
    const delivery = randomUUID();
    expect(await outcome((await webhook(action, delivery, label)).status, delivery))
      .toEqual({ status: 200, admitted: 0, reviews: 0, wakes: 0, checks: 0, filtered: [] });
    expect(await deliveries()).toEqual([]);
  });
});
