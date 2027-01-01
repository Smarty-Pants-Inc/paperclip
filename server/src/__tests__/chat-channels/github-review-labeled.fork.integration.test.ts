import { createHash, randomUUID } from "node:crypto";
import { and, eq, inArray, sql } from "drizzle-orm";
import { beforeAll, describe, expect, it } from "vitest";
import { agentWakeupRequests, chatActions, chatDeliveries, chatEndpointLeases, chatGitHubReviews, chatIdentityLinks, heartbeatRuns, issues } from "@paperclipai/db";
import { githubChatReviewService } from "../../services/chat-github-reviews.js";
import { githubReviewCheckService } from "../../services/chat-github-checks.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { registerChatDeliveryWork } from "../../services/chat-delivery-work.js";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { registerGitHubReviewProjectionWork } from "../../services/chat-channels/github/review-projection-work.js";
import { type TestDb, describeEmbeddedPostgres } from "./providers.js";
import { chatHistoryActionBlocks } from "../helpers/chat-history-proof.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

// Fork-only: a PR created through the API carries no labels, so the label that
// completes requiredLabels starts the review, and a head has one review, whether
// a delivery or the review sweep asks for it.
const GRACE_MS = 15 * 60_000;
describeEmbeddedPostgres("chat channels: github review started by a label", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });
  const gh = createGitHubHarness(h);
  const rev = createGitHubReviewHarness(h, gh);
  const headA = "d".repeat(40);
  const headB = "e".repeat(40);

  // A review bot whose repository requires the native-sample label, and one pull request on headA.
  async function labeledPull(onCheckRequest?: (stage: "lookup" | "beforePull" | "pull" | "files" | "running") => Promise<void>) {
    const f = await rev.reviewBotFixture();
    const saved = await f.management.configuration(f.endpoint.id, "owner-user");
    await f.management.saveConfiguration(f.endpoint.id, { expectedRevision: saved.revision, configuration: {
      ...saved.configuration, defaults: { ...saved.configuration.defaults, reviewDrafts: true,
        events: [...new Set([...saved.configuration.defaults.events, "opened" as const, "reopened" as const, "synchronize" as const])],
        requiredLabels: ["native-sample"] } } }, "owner-user");
    const pull = { number: 419, title: "Review", body: "", state: "open", draft: true,
      base: { sha: "a".repeat(40), ref: "master" }, head: { sha: headA, ref: "change/419" }, updated_at: new Date().toISOString(),
      user: { id: 42, login: "octocat", type: "User" }, labels: [] as Array<{ name: string }> };
    const writes: Array<{ id: number; external_id: string; status: string; conclusion?: string; title: string }> = [];
    f.setSupplementalProviderFetch(async (input, init) => {
      const url = String(input);
      if (url.endsWith("/pulls/419")) {
        await onCheckRequest?.("beforePull");
        const read = Response.json(pull);
        await onCheckRequest?.("pull");
        return read;
      }
      // What the review sweep reads: the open pull requests, and when the head was pushed.
      if (url.includes("/pulls?state=open")) return Response.json(pull.state === "open" ? [pull] : []);
      if (url.includes("/activity?")) return Response.json([{ after: pull.head.sha, timestamp: pull.updated_at }]);
      if (url.includes("/pulls/419/files?")) {
        await onCheckRequest?.("files");
        return Response.json([{ filename: "src/math.ts", status: "modified", patch: "@@ -1 +1 @@\n-old\n+new" }]);
      }
      if (url.includes("/check-runs?")) {
        await onCheckRequest?.("lookup");
        const latest = writes.at(-1);
        return Response.json({ check_runs: latest ? [{ ...latest, app: { id: Number(f.endpoint.botExternalId) } }] : [] });
      }
      if (url.includes("/check-runs") && (init?.method === "POST" || init?.method === "PATCH")) {
        const id = init.method === "POST" ? 420 + writes.length : Number(url.split("/").at(-1));
        const body = JSON.parse(String(init.body));
        writes.push({ id, external_id: body.external_id, status: body.status, conclusion: body.conclusion, title: body.output.title });
        if (body.output.title === "Agent is reviewing this commit") await onCheckRequest?.("running");
        return Response.json({ id, html_url: `https://github.com/checks/${id}` });
      }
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
      const receipt = (await reviews()).find(row => row.headSha === head && row.event.deliveryId === delivery)!;
      const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.assignedAgentId,
        status: "running", runtimeMode: "native", contextSnapshot: await h.chatWakeContext({ endpointId: f.endpoint.id,
          issueId: receipt.issueId, provider: "github", providerMessageId: `pr-event:${delivery}` }) }).returning();
      // The harness queues the request. Bind it to the run we just started, as dispatch does,
      // so it is not mistaken for a request that dispatch handed back.
      const wake = (await actions("inbound_wakeup")).find(row => row.deliveryId === receipt.deliveryId)!;
      await db.update(agentWakeupRequests).set({ status: "claimed", runId: run.id }).where(eq(agentWakeupRequests.id, wake.id));
      const session = { companyId: f.companyId, agentId: f.assignedAgentId, issueId: receipt.issueId, runId: run.id };
      const tools = githubChatReviewService(db, f.providerFetch);
      await tools.execute(session, "begin_review", { reviewedCommit: head });
      return { run, session, tools };
    };
    const submit = async (head: string, { run, session, tools }: Awaited<ReturnType<typeof begin>>) => {
      const result = await tools.execute(session, "submit_review", { reviewedCommit: head, score: 5, complete: true,
        summary: "Ready", rationale: "Reviewed the file",
        coverage: { reviewedPaths: ["src/math.ts"], omittedPaths: [], limitations: [] }, findings: [] });
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run.id));
      await db.update(agentWakeupRequests).set({ status: "completed", finishedAt: new Date() }).where(eq(agentWakeupRequests.runId, run.id));
      return result;
    };
    const assess = async (head: string, delivery: string) => submit(head, await begin(head, delivery));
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
    const withCheckWorkers = async (exercise: () => Promise<void>) => {
      const errors: unknown[] = [];
      const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
      try {
        await registerGitHubReviewProjectionWork(db, coordinator, () => true).ready;
        await githubReviewCheckService(db, f.providerFetch).registerCheckWork(coordinator, () => true).ready;
        await exercise();
      } finally {
        await coordinator.stop();
      }
      expect(errors).toEqual([]);
    };
    // The review sweep's pass. Its first one, before the head is pushed, makes the endpoint one it looks after.
    const sweep = (now: number) => f.service.processGitHubReviewSweep(now);
    const startSweeping = async () => {
      expect(await sweep(Date.now())).toEqual({ started: 0 });
      pull.updated_at = new Date().toISOString();
      const t0 = Date.now();
      expect(await sweep(t0)).toEqual({ started: 0 });
      return t0;
    };
    const attempt = (n: number, head = headA) => `review-sweep:97531:${pull.number}:${head}:${n}`;
    const checkOf = async (delivery: string) => (await actions("github_review_check")).find(row => row.providerActionId === `github-check:${delivery}`);
    // The run that took a review request's wake, as the queue records it.
    const runOf = async (delivery: string, values: Partial<typeof heartbeatRuns.$inferInsert>) => {
      const review = (await reviews()).find(row => row.event.deliveryId === delivery)!;
      const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.assignedAgentId, runtimeMode: "native",
        nativeIssueId: review.issueId, status: "failed", startedAt: new Date(), finishedAt: new Date(), ...values,
        contextSnapshot: await h.chatWakeContext({ endpointId: f.endpoint.id, issueId: review.issueId, provider: "github",
          providerMessageId: `pr-event:${delivery}` }) }).returning();
      await db.update(agentWakeupRequests).set({ status: "completed", runId: run!.id, finishedAt: new Date() }).where(and(
        eq(agentWakeupRequests.companyId, f.companyId), inArray(agentWakeupRequests.status, ["queued", "deferred_issue_execution", "claimed"])));
      return run!;
    };
    // Holds every delivery of the pull request before it is processed, as a busy conversation does.
    const holdDeliveries = async () => {
      // A previous delivery may already have left a released lease for this thread.
      const hold = { token: randomUUID(), expiresAt: new Date(Date.now() + 90_000) };
      const [lease] = await db.insert(chatEndpointLeases).values({ companyId: f.companyId, endpointId: f.endpoint.id, ...hold,
        leaseKey: `inbound:${createHash("sha256").update(`github:paperclipai/paperclip:${pull.number}`).digest("hex")}`,
      }).onConflictDoUpdate({ target: [chatEndpointLeases.endpointId, chatEndpointLeases.leaseKey], set: hold }).returning();
      return () => db.delete(chatEndpointLeases).where(eq(chatEndpointLeases.id, lease!.id));
    };
    return { f, pull, webhook, reviews, sweep, startSweeping, attempt, checkOf, runOf, holdDeliveries, deliveries, filtered, admitted, handled, actions, checks, begin, assess, settleChecks,
      withCheckWorkers, writes, submit, outcome, context,
      serveChecks: (settled: () => Promise<boolean>) => withCheckWorkers(async () => {
        await expect.poll(settled, { timeout: 15_000 }).toBe(true);
      }) };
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
    expect(await filtered()).toEqual(["label_not_required", "required_label_missing", "review_in_progress"]);
    expect(await reviews()).toEqual([expect.objectContaining({ headSha: headA })]);
    expect(await actions("inbound_wakeup")).toHaveLength(1);
    expect((await actions("github_review_check")).filter(row => (row.payload as { admitted?: boolean }).admitted)).toHaveLength(1);

    // An assessed head: the label again starts no review.
    await assess(headA, labeled);
    const again = randomUUID();
    expect((await webhook("labeled", again, "native-sample")).status).toBe(200);
    expect(await admitted(again)).toEqual([]);
    expect(await filtered()).toEqual(["head_already_assessed", "label_not_required", "required_label_missing", "review_in_progress"]);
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
      .toEqual({ status: 200, admitted: 0, reviews: 1, wakes: 1, checks: 1, filtered: ["review_in_progress"] });

    await assess(headA, labeled);
    await settleChecks();
    expect(await checks()).toMatchObject([{ id: check.id, status: "processed",
      result: { code: "assessment_owns_check", reviewId: review.id } }]);
  });

  it("keeps the check when the pull is reopened while the worker still holds its read of the closed pull", async () => {
    const read = Promise.withResolvers<void>();
    // Hold the check worker's read, the one that follows its look at the check runs. Another reader's is not held.
    let looked = false, holding = false;
    const { pull, webhook, checks, settleChecks, outcome } = await labeledPull(async stage => {
      if (stage === "lookup") looked = true;
      if (stage !== "pull" || !looked || holding) return;
      holding = true;
      await read.promise;
    });
    pull.labels = [{ name: "native-sample" }];
    const labeled = randomUUID(), reopened = randomUUID();
    expect(await outcome((await webhook("labeled", labeled, "native-sample")).status, labeled))
      .toEqual({ status: 202, admitted: 1, reviews: 1, wakes: 1, checks: 1, filtered: [] });
    pull.state = "closed";
    let worker: Promise<void> | undefined;
    try {
      // The request's own answer can hold the pull's publication lease, and the worker then leaves: it comes again.
      await expect.poll(() => {
        if (!holding) worker ??= settleChecks().finally(() => { worker = undefined; });
        return holding;
      }, { timeout: 10_000 }).toBe(true);
      pull.state = "open";
      expect(await outcome((await webhook("reopened", reopened)).status, reopened))
        .toEqual({ status: 200, admitted: 0, reviews: 1, wakes: 1, checks: 1, filtered: ["review_in_progress"] });
    } finally {
      read.resolve();
      await worker;
    }
    // The worker dropped what it read, and shows the open pull's check on its next pass.
    expect(await checks()).toMatchObject([{ status: "received", result: null }]);
    await expect.poll(async () => { await settleChecks(); return (await checks()).map(row => [row.status, row.result?.state]); },
      { timeout: 10_000 }).toEqual([["received", "queued"]]);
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

  it.each(["succeeded", "interrupted"])("replaces the %s run on fast reopen before the worker cancels its check", async terminal => {
    // Hold the response that shows the run through closure, then the old worker's terminal
    // check lookup through reopen. It will read the *open* pull on its way out.
    const running = Promise.withResolvers<void>(), lookup = Promise.withResolvers<void>();
    let ending = false, lookingUp = false;
    const { f, pull, webhook, reviews, checks, actions, begin, submit, outcome, writes, withCheckWorkers } =
      await labeledPull(async stage => {
        if (stage === "running") await running.promise;
        if (ending && stage === "lookup") {
          lookingUp = true;
          await lookup.promise;
        }
      });
    await withCheckWorkers(async () => {
      pull.labels = [{ name: "native-sample" }];
      const labeled = randomUUID(), reopened = randomUUID();
      let response: Response;
      try {
        expect(await outcome((await webhook("labeled", labeled, "native-sample")).status, labeled))
          .toEqual({ status: 202, admitted: 1, reviews: 1, wakes: 1, checks: 1, filtered: [] });
        const { run, tools, session } = await begin(headA, labeled);
        // The check may be published as queued first.
        await expect.poll(() => writes.at(-1)?.title, { timeout: 10_000 }).toBe("Agent is reviewing this commit");
        pull.state = "closed";
        expect((await webhook("closed", randomUUID())).status).toBe(200);
        await expect(tools.execute(session, "read_pull_request", { section: "metadata" }))
          .rejects.toMatchObject({ details: { reasonCode: "github_review_superseded", pullRequestClosed: true } });

        // Teardown after the task is done succeeds; losing the lease before that interrupts the run.
        if (terminal === "succeeded") await db.update(issues).set({ status: "done" }).where(eq(issues.id, session.issueId));
        const heartbeat = heartbeatService(db);
        await heartbeat.terminalizeRunOnLeaseRelease(run);
        expect(await heartbeat.getRun(run.id)).toMatchObject({ status: terminal });
        ending = true;
        running.resolve();
        await expect.poll(() => lookingUp, { timeout: 10_000 }).toBe(true);
        expect(await checks()).toMatchObject([{ status: "received", result: { state: "running" } }]);
        expect(await reviews()).toMatchObject([{ runId: run.id, assessment: null }]);

        pull.state = "open";
        // Hold back only the new receipt: the replacement check must not inherit
        // the old run, even if dispatched before its delivery creates the review.
        const thread = `github:paperclipai/paperclip:${pull.number}`;
        const [inbound] = await db.insert(chatEndpointLeases).values({
          companyId: f.companyId, endpointId: f.endpoint.id, token: randomUUID(),
          leaseKey: `inbound:${createHash("sha256").update(thread).digest("hex")}`,
          expiresAt: new Date(Date.now() + 90_000),
        }).returning();
        try {
          response = await webhook("reopened", reopened);
          expect(response.status).toBe(202);
          lookup.resolve();
          await expect.poll(async () => (await checks()).find(row => row.providerActionId === `github-check:${reopened}`)?.result?.state,
            { timeout: 10_000 }).toBe("queued");
          expect(await reviews()).toHaveLength(1);
        } finally {
          await db.delete(chatEndpointLeases).where(eq(chatEndpointLeases.id, inbound.id));
        }
      } finally {
        running.resolve();
        lookup.resolve();
      }
      expect(await outcome(response.status, reopened)).toEqual({ status: 202, admitted: 1, reviews: 2, wakes: 2, checks: 2, filtered: [] });
      expect((await actions("inbound_wakeup")).map(wake => wake.status)).toEqual(["processed", "processed"]);
      const fresh = (await reviews()).find(row => row.event.deliveryId === reopened)!;
      await expect.poll(async () => (await reviews()).find(row => row.id !== fresh.id)?.state, { timeout: 10_000 })
        .toBe("superseded");
      const replacement = await begin(headA, reopened);
      await expect.poll(async () => (await reviews()).find(row => row.id === fresh.id), { timeout: 10_000 })
        .toMatchObject({ state: "running", runId: replacement.run.id, checkId: String(writes[0].id) });
      await submit(headA, replacement);
      await expect.poll(async () => (await checks()).find(row => row.providerActionId === `github-check:${reopened}`)?.result,
        { timeout: 15_000 }).toMatchObject({ code: "assessment_owns_check", reviewId: fresh.id });
      const old = (await checks()).find(row => row.providerActionId === `github-check:${labeled}`)!;
      expect(old.status).toBe("cancelled");
      expect(await chatHistoryActionBlocks(db, old.id)).toBe(false);
      expect(new Set(writes.map(write => write.external_id)).size).toBe(1);
      expect(writes.some(write => write.conclusion === "action_required")).toBe(false);
      expect(writes.at(-1)).toMatchObject({ id: writes[0].id, status: "completed", conclusion: "success" });
    });
  });

  it("keeps an assessment that finishes while the replacement delivery waits", async () => {
    const first = randomUUID(), next = randomUUID();
    let replacementStatus: number | undefined;
    const { pull, webhook, handled, begin, submit, holdDeliveries, checkOf, settleChecks, writes, reviews } =
      await labeledPull(async stage => {
        // The run ends with submit_review in flight, before the assessment has been saved.
        if (stage !== "files" || replacementStatus !== undefined) return;
        await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, review.run.id));
        replacementStatus = (await webhook("reopened", next)).status;
      });
    pull.labels = [{ name: "native-sample" }];
    expect((await webhook("labeled", first, "native-sample")).status).toBe(202);
    await handled(first);
    const review = await begin(headA, first);
    const release = await holdDeliveries();
    try {
      const [original] = await reviews();
      const result = await submit(headA, review);
      expect(replacementStatus).toBe(202);
      expect(result).toMatchObject({ status: "processed", reviewId: original!.id });
      expect(await checkOf(first)).toMatchObject({ result: { code: "review_replaced" } });
      await settleChecks();
      expect(await checkOf(next)).toMatchObject({ status: "processed", result: {
        code: "assessment_owns_check", reviewId: original!.id } });
      expect(writes).toHaveLength(1);
    } finally { await release(); }
    await handled(next);
  });

  it("replaces a retryable check on a later label only when the local wake's run has ended", async () => {
    const { pull, webhook, outcome, checks, runOf } = await labeledPull();
    pull.labels = [{ name: "native-sample" }];
    const label = (id: string) => webhook("labeled", id, "native-sample");
    const first = randomUUID(), second = randomUUID(), third = randomUUID();
    expect(await outcome((await label(first)).status, first))
      .toEqual({ status: 202, admitted: 1, reviews: 1, wakes: 1, checks: 1, filtered: [] });
    const [check] = await checks();
    await db.update(chatActions).set({ status: "failed", result: { code: "check_publication_failed", attempts: 1,
      retryable: true, retryAt: new Date(Date.now() + 60_000).toISOString() } }).where(eq(chatActions.id, check.id));
    expect(await outcome((await label(second)).status, second))
      .toEqual({ status: 200, admitted: 0, reviews: 1, wakes: 1, checks: 1, filtered: ["review_in_progress"] });
    // The run ended before begin_review, so only the delivery's comment identifies it.
    await runOf(first, { status: "failed" });
    expect(await outcome((await label(third)).status, third))
      .toEqual({ status: 202, admitted: 1, reviews: 2, wakes: 2, checks: 2, filtered: ["review_in_progress"] });
    expect((await checks()).find(row => row.id === check.id)).toMatchObject({ status: "cancelled" });
  });

  it.each(["succeeded", "running"])("ignores another company's %s run when deciding whether to resume a cancelled check", async status => {
    const { pull, webhook, reviews, checks, serveChecks, outcome, runOf } = await labeledPull();
    pull.labels = [{ name: "native-sample" }];
    const labeled = randomUUID(), reopened = randomUUID();
    expect(await outcome((await webhook("labeled", labeled, "native-sample")).status, labeled))
      .toEqual({ status: 202, admitted: 1, reviews: 1, wakes: 1, checks: 1, filtered: [] });
    pull.state = "closed";
    expect((await webhook("closed", randomUUID())).status).toBe(200);
    await serveChecks(async () => (await checks())[0]?.result?.code === "pull_closed");

    // The run FK is by id alone. A foreign terminal run must not retire a local wake;
    // a foreign live run must not hide a terminal run found via the local wake comment.
    const [review] = await reviews();
    const other = await h.seedCompany();
    const [foreign] = await db.insert(heartbeatRuns).values({ companyId: other.companyId, agentId: other.assignedAgentId,
      status }).returning();
    await db.update(chatGitHubReviews).set({ runId: foreign.id }).where(eq(chatGitHubReviews.id, review.id));
    if (status === "running") await runOf(labeled, { status: "succeeded" });
    pull.state = "open";
    expect(await outcome((await webhook("reopened", reopened)).status, reopened)).toEqual(status === "running"
      ? { status: 202, admitted: 1, reviews: 2, wakes: 2, checks: 2, filtered: [] }
      : { status: 200, admitted: 0, reviews: 1, wakes: 1, checks: 1, filtered: ["review_in_progress"] });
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

  it("starts the review with the label that completes two required ones, and posts no check for the first", async () => {
    const { f, pull, webhook, actions, outcome } = await labeledPull();
    const saved = await f.management.configuration(f.endpoint.id, "owner-user");
    await f.management.saveConfiguration(f.endpoint.id, { expectedRevision: saved.revision, configuration: {
      ...saved.configuration, defaults: { ...saved.configuration.defaults, reviewDrafts: true, requiredLabels: ["native-sample", "ready"] } } }, "owner-user");
    pull.labels = [{ name: "native-sample" }];
    const first = randomUUID(), second = randomUUID();
    expect(await outcome((await webhook("labeled", first, "native-sample")).status, first))
      .toEqual({ status: 200, admitted: 0, reviews: 0, wakes: 0, checks: 0, filtered: ["required_label_missing"] });
    expect(await actions("github_review_check")).toEqual([]);
    expect(await actions("github_review_request")).toEqual([]);
    pull.labels.push({ name: "ready" });
    expect(await outcome((await webhook("labeled", second, "ready")).status, second))
      .toEqual({ status: 202, admitted: 1, reviews: 1, wakes: 1, checks: 1, filtered: ["required_label_missing"] });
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

  describe("with the review sweep", () => {
    const label = [{ name: "native-sample" }];

    it("starts nothing while a label's review is pending, whatever event or pass comes next", async () => {
      const { pull, webhook, sweep, startSweeping, reviews, checks, actions, outcome, filtered } = await labeledPull();
      const t0 = await startSweeping();
      pull.labels = label;
      const labeled = randomUUID();
      expect(await outcome((await webhook("labeled", labeled, "native-sample")).status, labeled))
        .toEqual({ status: 202, admitted: 1, reviews: 1, wakes: 1, checks: 1, filtered: [] });
      expect(await sweep(t0 + GRACE_MS)).toEqual({ started: 0 });
      for (const action of ["opened", "reopened", "synchronize", "ready_for_review"])
        expect((await webhook(action, randomUUID())).status).toBe(200);
      expect((await webhook("labeled", randomUUID(), "native-sample")).status).toBe(200);
      expect(await sweep(t0 + 2 * GRACE_MS)).toEqual({ started: 0 });
      expect(await filtered()).toEqual(Array(5).fill("review_in_progress"));
      expect(await reviews()).toHaveLength(1);
      expect(await actions("inbound_wakeup")).toHaveLength(1);
      expect(await checks()).toMatchObject([{ status: "received", providerActionId: `github-check:${labeled}` }]);
    });

    it("lets a label start nothing while the sweep's review is pending, and replace it once its run has ended", async () => {
      const { f, pull, webhook, sweep, startSweeping, attempt, checkOf, runOf, handled, reviews, outcome, serveChecks } = await labeledPull();
      pull.labels = label;
      const t0 = await startSweeping();
      expect(await sweep(t0 + GRACE_MS)).toEqual({ started: 1 });
      await handled(attempt(1));
      const late = randomUUID();
      expect(await outcome((await webhook("labeled", late, "native-sample")).status, late))
        .toEqual({ status: 200, admitted: 0, reviews: 1, wakes: 1, checks: 1, filtered: ["review_in_progress"] });

      // The sweep's run ends with no assessment. A person's message is being answered on the same task: that is not the review.
      const ended = await runOf(attempt(1), { status: "failed" });
      await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.assignedAgentId, status: "running", runtimeMode: "native",
        nativeIssueId: ended.nativeIssueId, contextSnapshot: { issueId: ended.nativeIssueId, wakeCommentId: randomUUID() } });
      const again = randomUUID();
      expect(await outcome((await webhook("labeled", again, "native-sample")).status, again))
        .toEqual({ status: 202, admitted: 1, reviews: 2, wakes: 2, checks: 2, filtered: ["review_in_progress"] });
      const fresh = (await checkOf(again))!;
      expect(await checkOf(attempt(1))).toMatchObject({ status: "cancelled", result: { code: "review_replaced", replacedBy: fresh.id } });
      // The new check follows the new review: it is queued, and shows nothing of the run that ended.
      await serveChecks(async () => (await checkOf(again))?.result?.state === "queued");
      expect((await reviews()).find(row => row.event.deliveryId === again)).toMatchObject({ state: "queued", runId: null });
    });

    it.each(["label", "sweep"])("asks for one review when a label and the sweep reach the head at once, the %s first", async first => {
      const { f, pull, webhook, sweep, startSweeping, attempt, handled, reviews, checks, actions, filtered } = await labeledPull();
      pull.labels = label;
      const t0 = await startSweeping();
      const labeled = randomUUID();
      // Hold the first one while it records its request, until the second one waits for it.
      const gate = `request_gate_${randomUUID().replaceAll("-", "")}`;
      await db.execute(sql.raw(`create function ${gate}() returns trigger language plpgsql as $$ begin
        perform pg_advisory_xact_lock(hashtextextended('${gate}', 0)); return NEW; end $$`));
      try {
        await db.execute(sql.raw(`create trigger ${gate} before insert on chat_actions for each row
          when (NEW.kind = 'github_review_request' and NEW.endpoint_id = '${f.endpoint.id}') execute function ${gate}()`));
        const runs = { label: () => webhook("labeled", labeled, "native-sample"), sweep: () => sweep(t0 + GRACE_MS) };
        const pair = await db.transaction(async tx => {
          await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${gate}, 0))`);
          const waiting = async () => (await tx.execute(sql`
            with first as (select pid from pg_locks where locktype = 'advisory' and not granted and pg_backend_pid() = any(pg_blocking_pids(pid)))
            select pid from first union select pid from pg_locks where locktype = 'advisory' and not granted
              and pg_blocking_pids(pid) && array(select pid from first)`)).length;
          const one = first === "label" ? runs.label() : runs.sweep();
          await expect.poll(waiting, { timeout: 10_000 }).toBe(1);
          const two = first === "label" ? runs.sweep() : runs.label();
          await expect.poll(waiting, { timeout: 10_000 }).toBe(2);
          return first === "label" ? { label: one, sweep: two } : { label: two, sweep: one };
        });
        expect((await pair.label as Response).status).toBe(first === "label" ? 202 : 200);
        expect(await pair.sweep).toEqual({ started: first === "label" ? 0 : 1 });
      } finally {
        await db.execute(sql.raw(`drop trigger if exists ${gate} on chat_actions`));
        await db.execute(sql.raw(`drop function ${gate}()`));
      }
      await handled(first === "label" ? labeled : attempt(1));
      expect(await reviews()).toHaveLength(1);
      expect(await actions("inbound_wakeup")).toHaveLength(1);
      expect(await actions("github_review_request")).toHaveLength(2); // The sweep's first pass, and one request.
      expect(await checks()).toMatchObject([{ status: "received" }]);
      expect(await filtered()).toEqual(first === "label" ? [] : ["review_in_progress"]);
    });

    it.each([
      ["a live retry", "retry"], ["a retry still being decided", "deciding"],
      ["a continuation it is owed on another model", "owed"], ["a retry that someone asked for", "asked"],
      ["its own request waiting for a run again", "waiting"],
    ])("starts no second review on a reopen while the review has %s", async (_name, goesOn) => {
      const { f, pull, webhook, runOf, outcome } = await labeledPull();
      pull.labels = label;
      const labeled = randomUUID();
      expect(await outcome((await webhook("labeled", labeled, "native-sample")).status, labeled))
        .toEqual({ status: 202, admitted: 1, reviews: 1, wakes: 1, checks: 1, filtered: [] });
      const run = await runOf(labeled, { status: "failed", ...(goesOn === "deciding" ? { errorCode: "process_lost" } : {}) });
      const issueId = run.nativeIssueId!;
      const next = { companyId: f.companyId, agentId: f.assignedAgentId };
      if (goesOn === "retry") await db.insert(heartbeatRuns).values({ ...next, status: "scheduled_retry", runtimeMode: "native",
        nativeIssueId: issueId, retryOfRunId: run.id, contextSnapshot: { issueId, retryOfRunId: run.id } });
      if (goesOn === "owed") await db.insert(agentWakeupRequests).values({ ...next, source: "automation", status: "queued",
        requestedByActorType: "system", requestedByActorId: "native-status-committer", payload: { issueId, retryCause: "native_run_failed",
          _paperclipWakeContext: { nativeStatusRetry: { cause: "native_run_failed", sourceRunId: run.id } } } });
      if (goesOn === "asked") await db.insert(chatActions).values({ companyId: f.companyId, endpointId: f.endpoint.id, kind: "failed_run_retry",
        providerActionId: `failed-run-retry:${run.id}`, status: "issued", payload: { version: 1, issueId, failedRunId: run.id } });
      if (goesOn === "waiting") await db.update(agentWakeupRequests).set({ status: "queued", runId: null, finishedAt: null, updatedAt: new Date() })
        .where(eq(agentWakeupRequests.runId, run.id));
      const reopened = randomUUID();
      expect(await outcome((await webhook("reopened", reopened)).status, reopened))
        .toEqual({ status: 200, admitted: 0, reviews: 1, wakes: 1, checks: 1, filtered: ["review_in_progress"] });

      // Nothing goes on from the run any more: the next event for the commit starts the review again.
      await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.retryOfRunId, run.id));
      await db.update(heartbeatRuns).set({ finishedAt: new Date(Date.now() - 60_000) }).where(eq(heartbeatRuns.id, run.id));
      await db.update(agentWakeupRequests).set({ status: "cancelled" }).where(and(eq(agentWakeupRequests.companyId, f.companyId),
        eq(agentWakeupRequests.status, "queued")));
      await db.update(chatActions).set({ status: "failed" }).where(and(eq(chatActions.endpointId, f.endpoint.id), eq(chatActions.kind, "failed_run_retry")));
      const again = randomUUID();
      expect(await outcome((await webhook("reopened", again)).status, again))
        .toEqual({ status: 202, admitted: 1, reviews: 2, wakes: 2, checks: 2, filtered: ["review_in_progress"] });
    });

    it.each(["a review that was pending then", "the policy", "its author's access, withdrawn before it was processed"])(
      "leaves nothing behind when a label or reopen is refused for %s: the sweep then starts exactly one review", async refusedFor => {
        const { f, pull, webhook, sweep, startSweeping, attempt, runOf, holdDeliveries, handled, admitted, filtered, reviews, checks, actions, deliveries } =
          await labeledPull();
        const t0 = await startSweeping();
        pull.labels = label;
        const labeled = randomUUID();
        const access = (status: "linked" | "revoked") => db.update(chatIdentityLinks).set({ status, revokedAt: status === "revoked" ? new Date() : null })
          .where(eq(chatIdentityLinks.endpointId, f.endpoint.id));
        if (refusedFor === "the policy") {
          pull.draft = true;
          const saved = await f.management.configuration(f.endpoint.id, "owner-user");
          const drafts = async (reviewDrafts: boolean, expectedRevision: number) => f.management.saveConfiguration(f.endpoint.id, { expectedRevision,
            configuration: { ...saved.configuration, defaults: { ...saved.configuration.defaults, reviewDrafts } } }, "owner-user");
          await drafts(false, saved.revision);
          expect((await webhook("labeled", labeled, "native-sample")).status).toBe(200);
          await drafts(true, saved.revision + 1);
          expect(await filtered()).toEqual(["draft"]);
          expect(await reviews()).toEqual([]);
          // The sweep's first sight of a head that may be reviewed.
          expect(await sweep(t0 + GRACE_MS)).toEqual({ started: 0 });
        } else if (refusedFor === "a review that was pending then") {
          expect((await webhook("labeled", labeled, "native-sample")).status).toBe(202);
          await handled(labeled);
          expect((await webhook("reopened", randomUUID())).status).toBe(200);
          await runOf(labeled, { status: "failed" });
        } else {
          const release = await holdDeliveries();
          try {
            expect((await webhook("labeled", labeled, "native-sample")).status).toBe(202);
            await access("revoked");
          } finally { await release(); }
          await handled(labeled);
          await expect.poll(async () => (await deliveries()).map(row => row.state), { timeout: 10_000 }).toEqual(["filtered"]);
          // A refused delivery keeps none of its content.
          expect(await admitted(labeled)).toEqual([]);
          await access("linked");
        }
        const before = (await reviews()).length;
        expect(await sweep(t0 + 2 * GRACE_MS)).toEqual({ started: 1 });
        await handled(attempt(1));
        expect(await sweep(t0 + 4 * GRACE_MS)).toEqual({ started: 0 });
        expect((await reviews()).slice(before)).toEqual([expect.objectContaining({ event: expect.objectContaining({ deliveryId: attempt(1) }) })]);
        expect((await checks()).filter(row => row.status === "received").map(row => row.providerActionId)).toEqual([`github-check:${attempt(1)}`]);
        expect(await actions("github_review_sweep")).toMatchObject([{ result: { started: true } }]);
      });

    it("keeps the head for a label's request that still waits to be processed, past the grace period and over a close and reopen", async () => {
      const { pull, webhook, sweep, startSweeping, checkOf, holdDeliveries, handled, reviews, actions, filtered, serveChecks } = await labeledPull();
      const t0 = await startSweeping();
      pull.labels = label;
      const labeled = randomUUID();
      const release = await holdDeliveries();
      try {
        expect((await webhook("labeled", labeled, "native-sample")).status).toBe(202);
        await db.update(chatActions).set({ createdAt: sql`${chatActions.createdAt} - interval '20 minutes'` })
          .where(eq(chatActions.providerActionId, `github-review-request:${labeled}`));
        expect(await sweep(t0 + 2 * GRACE_MS)).toEqual({ started: 0 });
        // The check ends with the close, before the request has made its review. The reopen takes the check up again.
        pull.state = "closed";
        await serveChecks(async () => (await checkOf(labeled))?.result?.code === "pull_closed");
        pull.state = "open";
        expect((await webhook("reopened", randomUUID())).status).toBe(200);
        expect(await checkOf(labeled)).toMatchObject({ status: "received", result: null });
        expect(await reviews()).toEqual([]);
      } finally { await release(); }
      await handled(labeled);
      await expect.poll(async () => (await reviews()).map(row => row.event.deliveryId), { timeout: 10_000 }).toEqual([labeled]);
      expect(await actions("inbound_wakeup")).toHaveLength(1);
      expect(await filtered()).toEqual(["review_in_progress"]);
      expect(await sweep(t0 + 3 * GRACE_MS)).toEqual({ started: 0 });
    });

    it.each(["synchronize", "sweep"])("reviews a returning head through %s when its assessment never reached GitHub", async path => {
      let pushed = false;
      const { pull, webhook, startSweeping, sweep, attempt, handled, reviews, assess, actions, writes, filtered } =
        await labeledPull(async stage => {
          // The publisher reads the pull again after the assessment has committed, before its first write.
          if (stage === "beforePull" && !pushed && (await reviews())[0]?.assessment) {
            pull.head.sha = headB;
            pushed = true;
          }
        });
      pull.labels = label;
      const t0 = await startSweeping();
      const first = randomUUID();
      expect((await webhook("labeled", first, "native-sample")).status).toBe(202);
      await handled(first);
      expect(await assess(headA, first)).toMatchObject({ status: "cancelled", receipt: { code: "stale_head" } });
      expect(pull.head.sha).toBe(headB);
      expect(await reviews()).toMatchObject([{ state: "superseded", assessment: { reviewedCommit: headA } }]);
      expect(writes).toHaveLength(0);

      pull.head.sha = headA;
      const next = path === "sweep" ? attempt(1) : randomUUID();
      if (path === "sweep") expect(await sweep(t0 + GRACE_MS)).toEqual({ started: 1 });
      else expect((await webhook("synchronize", next)).status).toBe(202);
      await handled(next);
      expect(await actions("inbound_wakeup")).toHaveLength(2);
      const replacement = (await reviews()).find(row => row.event.deliveryId === next)!;
      expect(await assess(headA, next)).toMatchObject({ status: "processed", reviewId: replacement.id });
      expect(writes).toMatchObject([{ status: "completed", conclusion: "success" }]);
      expect((await webhook("reopened", randomUUID())).status).toBe(200);
      expect(await filtered()).toEqual(["head_already_assessed"]);
      expect(await reviews()).toHaveLength(2);
    });

    it("starts no second review of a commit that the sweep's review assessed, whatever event names it", async () => {
      const { pull, webhook, sweep, startSweeping, attempt, handled, assess, settleChecks, checkOf, reviews, actions, filtered } = await labeledPull();
      pull.labels = label;
      const t0 = await startSweeping();
      expect(await sweep(t0 + GRACE_MS)).toEqual({ started: 1 });
      await handled(attempt(1));
      await assess(headA, attempt(1));
      await settleChecks();
      for (const action of ["reopened", "ready_for_review", "synchronize", "opened"])
        expect((await webhook(action, randomUUID())).status).toBe(200);
      expect((await webhook("labeled", randomUUID(), "native-sample")).status).toBe(200);
      expect(await sweep(t0 + 3 * GRACE_MS)).toEqual({ started: 0 });
      expect(await filtered()).toEqual(Array(5).fill("head_already_assessed"));
      expect(await reviews()).toHaveLength(1);
      expect(await actions("inbound_wakeup")).toHaveLength(1);
      expect(await actions("github_review_check")).toHaveLength(1);
      expect(await checkOf(attempt(1))).toMatchObject({ status: "processed", result: { code: "assessment_owns_check" } });
    });

    it("neither reads nor changes another company's request, check, review and run for the same head", async () => {
      const other = await labeledPull(), own = await labeledPull();
      expect(other.f.companyId).not.toBe(own.f.companyId);
      other.pull.labels = own.pull.labels = label;
      const theirs = randomUUID(), labeled = randomUUID(), reopened = randomUUID();
      expect(await other.outcome((await other.webhook("labeled", theirs, "native-sample")).status, theirs))
        .toMatchObject({ status: 202, reviews: 1, checks: 1 });
      const live = await other.runOf(theirs, { status: "running", finishedAt: null });
      const rows = async () => ({ requests: await other.actions("github_review_request"), checks: await other.actions("github_review_check"),
        reviews: await other.reviews(), runs: await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, other.f.companyId)) });
      const before = await rows();

      // Their live request does not hold this company's head.
      expect(await own.outcome((await own.webhook("labeled", labeled, "native-sample")).status, labeled))
        .toEqual({ status: 202, admitted: 1, reviews: 1, wakes: 1, checks: 1, filtered: [] });
      // This company's run has ended. Neither their live run, even when this review names it, nor its retry keeps the review.
      const ended = await own.runOf(labeled, { status: "failed" });
      await db.update(chatGitHubReviews).set({ runId: live.id }).where(eq(chatGitHubReviews.endpointId, own.f.endpoint.id));
      const [retry] = await db.insert(heartbeatRuns).values({ companyId: other.f.companyId, agentId: other.f.assignedAgentId, status: "running",
        runtimeMode: "native", retryOfRunId: ended.id, contextSnapshot: { issueId: ended.nativeIssueId } }).returning();
      expect(await own.outcome((await own.webhook("reopened", reopened)).status, reopened))
        .toEqual({ status: 202, admitted: 1, reviews: 2, wakes: 2, checks: 2, filtered: [] });
      expect(await own.checkOf(labeled)).toMatchObject({ status: "cancelled", result: { code: "review_replaced" } });
      await db.delete(heartbeatRuns).where(eq(heartbeatRuns.id, retry!.id));
      expect(await rows()).toEqual(before);
    });
  });
});
