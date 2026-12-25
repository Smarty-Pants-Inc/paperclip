import { createHash, randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { beforeAll, expect, it, onTestFinished } from "vitest";
import { GITHUB_REVIEW_EVENTS } from "@paperclipai/shared";
import {
  agents, agentWakeupRequests, chatActions, chatDeliveries, chatEndpointLeases, chatEndpoints, chatGitHubReviews, companies, heartbeatRuns, issues,
} from "@paperclipai/db";
import { registerChatQueueWork } from "../../services/chat-delivery-work.js";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../../services/delivery-work-notifications.js";
import { githubReviewCheckService } from "../../services/chat-github-checks.js";
import { githubChatReviewService } from "../../services/chat-github-reviews.js";
import { extractWakeCommentIds, heartbeatService } from "../../services/heartbeat.js";
import { type TestDb, describeEmbeddedPostgres } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { fakeRepository } from "./github-review-repository.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

describeEmbeddedPostgres("GitHub review workflow: author requests on the same head", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });
  const gh = createGitHubHarness(h);
  const rev = createGitHubReviewHarness(h, gh);
  const { readHeartbeatRunsByCompanyId, createService } = h;

  async function reviewPull() {
    const f = await rev.reviewBotFixture();
    const repository = { id: 97531, full_name: "paperclipai/paperclip", name: "paperclip", owner: { id: 1357, login: "paperclipai" } };
    const pull = { number: 418, title: "Review", body: "", state: "open", draft: false,
      base: { sha: "a".repeat(40), ref: "master", repo: repository }, head: { sha: "d".repeat(40), repo: repository },
      user: { id: 42, login: "octocat", type: "User" }, labels: [] };
    const github = fakeRepository(Number(f.endpoint.botExternalId), f.endpoint.botUsername!);
    f.setSupplementalProviderFetch(github.fetch);
    // Establish the endpoint's cutoff on an empty repository, before the first push.
    await f.service.processGitHubReviewSweep();
    return { f, pull, repository, github, sweptAt: Date.now() };
  }

  const windowMs = 1200;
  async function sameHead(optIn = true, holdMs = windowMs) {
    const { f, pull, repository, github, sweptAt } = await reviewPull();
    const writes = github.runs;
    const saved = await f.management.configuration(f.endpoint.id, "owner-user");
    const defaults = saved.configuration.defaults;
    expect(defaults.events).not.toContain("edited");
    expect(defaults.events).not.toContain("reassess");
    // A policy saved before either new prompt existed still validates without a migration.
    const { edited: _edit, reassess: _marker, ...prompts } = defaults.prompts;
    await f.management.saveConfiguration(f.endpoint.id, { expectedRevision: saved.revision,
      configuration: { ...saved.configuration, defaults: { ...defaults, prompts, publishSummary: false,
        events: optIn ? [...GITHUB_REVIEW_EVENTS] : defaults.events } } }, "owner-user");
    const revision = (await f.management.configuration(f.endpoint.id, "owner-user")).revision;
    const remote = github.addPull(pull.number, pull.head.sha, []);
    remote.draft = false;
    // Let heartbeat admit real wakes and allocate runs. Occupy the only execution
    // slot so no external model is started; exercise the run's public tools below.
    await f.service.shutdown();
    await db.update(companies).set({ defaultResponsibleUserId: "owner-user" }).where(eq(companies.id, f.companyId));
    await db.update(agents).set({ adapterType: "paperclip_runner", status: "running",
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } }).where(and(eq(agents.companyId, f.companyId), eq(agents.id, f.assignedAgentId)));
    const [busy] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.assignedAgentId,
      status: "running", contextSnapshot: { issueId: randomUUID() } }).returning();
    const failures: unknown[] = [];
    const start = async (receiptOnly = false) => {
      const options = { wakeup: receiptOnly ? undefined : heartbeatService(db).wakeup, githubReassessmentWindowMs: holdMs };
      const service = createService(undefined, f.providerFetch, options).service;
      const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: err => failures.push(err) });
      const inbound = registerChatQueueWork(coordinator, { queue: DELIVERY_QUEUES.chatInbound,
        run: service.processQueuedDeliveries, next: service.nextInboundDeliveryAt }, () => true);
      await inbound.ready;
      await registerChatQueueWork(coordinator, { queue: DELIVERY_QUEUES.chatGitHubPublications,
        run: service.processPendingGitHubReviewPublications, next: service.nextGitHubReviewPublicationAt }, () => true).ready;
      return { service, coordinator, inbound };
    };
    let { service, coordinator, inbound } = await start();
    const stop = async () => { await coordinator.stop(); await service.shutdown(); };
    const restart = async (receiptOnly = false) => { await stop(); ({ service, coordinator, inbound } = await start(receiptOnly)); };
    onTestFinished(async () => { await coordinator.stop(); expect(failures).toEqual([]); });
    const rows = () => h.readChatGitHubReviewsByEndpointId(f.endpoint.id);
    const runs = async () => (await readHeartbeatRunsByCompanyId(f.companyId)).filter(run => run.id !== busy.id);
    const deliveries = () => h.readChatDeliveriesByEndpointId(f.endpoint.id);
    const checks = () => db.select().from(chatActions).where(and(eq(chatActions.companyId, f.companyId), eq(chatActions.endpointId, f.endpoint.id),
      eq(chatActions.kind, "github_review_check")));
    const send = async (action: string, sender = pull.user, sha = pull.head.sha) => {
      remote.head = pull.head.sha;
      const delivery = randomUUID();
      const marker = action === "reassess";
      const response = await service.handleWebhook(f.endpoint.publicId, "github", gh.signedGitHubWebhookRequest({
        event: marker ? "issue_comment" : "pull_request", delivery, webhookSecret: f.webhookSecret, payload: {
          installation: { id: 2468 }, repository, sender, action: marker ? "created" : action === "title" ? "edited" : action,
          ...(marker ? { issue: { number: pull.number, user: pull.user, pull_request: { url: "https://api.github.com/repos/paperclipai/paperclip/pulls/418" } },
            comment: { id: 123, user: sender, body: `Report from the author\n<!-- paperclip-review: reassess ${sha} -->` } }
            : { pull_request: pull, changes: action === "edited" ? { body: { from: "" } } : { title: { from: "Draft" } } }),
        },
      }));
      const row = async () => (await deliveries()).find(d =>
        (d.normalizedEvent.githubAutomatic as { context?: { deliveryId?: string } } | undefined)?.context?.deliveryId === delivery);
      return { delivery, status: response.status, row };
    };
    const waitRun = async (request: Awaited<ReturnType<typeof send>>) => {
      await expect.poll(async () => (await request.row())?.state, { timeout: 15_000 }).toBe("processed");
      const receipt = (await rows()).find(r => r.event.deliveryId === request.delivery)!;
      const context = await h.chatWakeContext({ endpointId: f.endpoint.id, issueId: receipt.issueId,
        provider: "github", providerMessageId: `pr-event:${request.delivery}` });
      const matching = async () => (await runs()).filter(run => extractWakeCommentIds(run.contextSnapshot).includes(context.wakeCommentId));
      await expect.poll(async () => (await matching()).length, { timeout: 15_000 }).toBe(1);
      const [run] = await matching();
      await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.id, run.id)));
      const session = { companyId: f.companyId, agentId: f.assignedAgentId, issueId: receipt.issueId, runId: run.id };
      const end = async (status: "failed" | "succeeded") => {
        await db.update(heartbeatRuns).set({ status, finishedAt: new Date() }).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.id, run.id)));
        await db.update(agentWakeupRequests).set({ status: "completed", finishedAt: new Date() })
          .where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.runId, run.id)));
        await db.update(issues).set({ executionRunId: null, executionLockedAt: null, executionAgentNameKey: null })
          .where(and(eq(issues.companyId, f.companyId), eq(issues.executionRunId, run.id)));
      };
      const begin = (runId = run.id) => githubChatReviewService(db, f.providerFetch)
        .execute({ ...session, runId }, "begin_review", { reviewedCommit: receipt.headSha });
      const submit = async (score = 5, finish = true, runId = run.id) => {
        await begin(runId);
        await githubChatReviewService(db, f.providerFetch).execute({ ...session, runId }, "submit_review", {
          reviewedCommit: receipt.headSha, score, complete: true, summary: "Ready", rationale: "Reviewed the file",
          coverage: { reviewedPaths: ["src/math.ts"], omittedPaths: [], limitations: [] }, findings: [] });
        await expect.poll(async () => (await rows()).find(row => row.runId === runId && row.assessment)?.conclusion,
          { timeout: 15_000 }).toBeTruthy();
        if (finish) await end("succeeded");
      };
      return { receipt, run, end, begin, submit };
    };
    const open = () => send("opened").then(waitRun);
    const assess = async () => { await (await open()).submit(); expect(writes.at(-1)).toMatchObject({ conclusion: "success" }); };
    const reasons = async () => (await deliveries()).flatMap(d => {
      const reason = (d.normalizedEvent.filtering as { reason?: string } | undefined)?.reason;
      return reason ? [reason] : [];
    });
    const wake = async (request: Awaited<ReturnType<typeof send>>) => {
      const delivery = (await request.row())!;
      const read = () => db.select({ wake: agentWakeupRequests, action: chatActions })
        .from(chatActions).innerJoin(agentWakeupRequests, and(eq(agentWakeupRequests.companyId, f.companyId),
          eq(agentWakeupRequests.id, chatActions.id))).where(and(eq(chatActions.companyId, f.companyId),
          eq(chatActions.deliveryId, delivery.id), eq(chatActions.kind, "inbound_wakeup"), eq(chatActions.status, "processed")));
      await expect.poll(async () => (await read()).length, { timeout: 15_000 }).toBe(1);
      return (await read())[0].wake;
    };
    const release = async (request: Awaited<ReturnType<typeof send>>) => {
      const held = (await request.row())!;
      const [released] = await db.update(chatDeliveries).set({ nextAttemptAt: sql`now()` })
        .where(and(eq(chatDeliveries.companyId, f.companyId), eq(chatDeliveries.id, held.id))).returning();
      inbound.wake();
      return released.nextAttemptAt!;
    };
    // Age only this head's requests, not the endpoint's first-pass record.
    const ageRequests = () => db.update(chatActions).set({ createdAt: sql`now() - interval '16 minutes'` })
      .where(and(eq(chatActions.companyId, f.companyId), eq(chatActions.endpointId, f.endpoint.id),
        eq(chatActions.kind, "github_review_request"), sql`${chatActions.payload}->>'headSha' = ${pull.head.sha}`));
    const sweep = (now = Date.now() + 3600_000) => {
      // A stale or absent push would make every zero-start assertion pass.
      const push = remote.activity[0]!;
      expect(push).toMatchObject({ activity_type: "push", ref: `refs/heads/${remote.ref}`, after: pull.head.sha });
      expect(Date.parse(push.timestamp)).toBeGreaterThan(Math.max(sweptAt, now - 48 * 3600_000));
      return service.processGitHubReviewSweep(now);
    };
    return { ...f, pull, remote, github, writes, revision, rows, runs, deliveries, checks, send, waitRun, wake, open, assess, restart, reasons,
      check: async (id: string) => (await checks()).find(a => a.providerActionId === `github-check:${id}`)!,
      startChecks: () => service.registerGitHubReviewCheckWork(coordinator, () => true).ready,
      release, drain: () => inbound.wake(), sweep, ageRequests };
  }

  it("reassesses a published head after a body edit without queuing a check", async () => {
    const f = await sameHead();
    await f.assess();
    const first = { ...f.writes[0] };
    f.pull.body = "Additional private report text";
    const edit = await f.send("edited");
    expect(edit.status).toBe(202);
    const held = (await edit.row())!;
    expect(held.nextAttemptAt?.getTime()).toBe(held.createdAt.getTime() + windowMs);
    expect(await f.checks()).toHaveLength(1);
    const next = await f.waitRun(edit);
    expect(next.receipt.event).toMatchObject({ event: "edited", body: "" });
    const [comment] = (await h.readIssueCommentsByIssueId(next.receipt.issueId))
      .filter(row => extractWakeCommentIds(next.run.contextSnapshot).includes(row.id));
    expect(comment.body).toContain("read_pull_request");
    expect(comment.body).not.toContain(f.pull.body);
    await next.submit(4);
    expect((await f.rows()).map(row => row.assessment?.score).sort()).toEqual([4, 5]);
    expect(f.github.writes().filter(w => w.url.includes("/check-runs")).map(w => w.method)).toEqual(["POST", "POST"]);
    expect(f.writes).toHaveLength(2);
    expect(f.writes[0]).toEqual(first);
    expect(f.writes[1].id).not.toBe(first.id);
    expect(f.writes[1]).toMatchObject({ head_sha: first.head_sha, status: "completed", conclusion: "failure" });
    expect(await f.checks()).toHaveLength(1);
  }, 40_000);

  it("restarts an ended first review only by marker and queues its check with the receipt", async () => {
    const f = await sameHead();
    await (await f.open()).end("failed");
    // The wake acknowledgement can still hold the PR publication lease.
    // Let the worker handle lease release and wait for its committed writes.
    await f.startChecks();
    await expect.poll(async () => (await f.checks())[0]?.status, { timeout: 15_000 }).toBe("processed");
    expect(f.writes.at(-1)).toMatchObject({ status: "completed", conclusion: "action_required" });
    expect((await f.send("edited")).status).toBe(200);
    const marker = await f.send("reassess");
    expect(marker.status).toBe(202);
    expect((await marker.row())?.state).toBe("received");
    expect(await f.reasons()).toEqual(["head_not_assessed"]);
    expect(await f.checks()).toHaveLength(1);
    const next = await f.waitRun(marker);
    expect((await f.rows()).filter(r => r.event.event === "reassess")).toHaveLength(1);
    expect(await f.checks()).toHaveLength(2);
    await expect.poll(async () => (await f.checks()).find(check =>
      check.providerActionId === `github-check:${marker.delivery}`)?.result?.checkId, { timeout: 15_000 }).toBeDefined();
    expect(f.writes.map(w => w.status)).toEqual(["completed", "in_progress"]);
    const [original, restart] = f.writes;
    const restartId = restart.id;
    expect(restartId).not.toBe(original.id);
    await next.submit();
    expect(f.writes.find(w => w.id === restartId)).toMatchObject({ status: "completed", conclusion: "success" });
    expect(f.writes).toHaveLength(2);
    expect(f.github.writes().filter(w => w.status === "completed" && w.url.endsWith(`/check-runs/${restartId}`)))
      .toEqual([expect.objectContaining({ method: "PATCH", conclusion: "success" })]);
    expect(original.conclusion).toBe("action_required");
    expect(f.writes.filter(w => w.name === restart.name && w.status !== "completed")).toEqual([]);
  }, 40_000);

  it.each(["second edit", "concurrent marker"])("holds one fixed window and starts only one run: %s", async mode => {
    const f = await sameHead();
    await f.assess();
    const requests = mode === "second edit" ? [await f.send("edited"), await f.send("edited")]
      : await Promise.all([f.send("edited"), f.send("reassess")]);
    const rows = () => Promise.all(requests.map(req => req.row()));
    const [first, second] = await rows();
    expect(first?.state).toBe("received");
    expect(second?.nextAttemptAt).toEqual(first?.nextAttemptAt);
    expect(await f.runs()).toHaveLength(1);
    await expect.poll(async () => (await rows()).map(d => d?.state).sort(), { timeout: 15_000 })
      .toEqual(["filtered", "processed"]);
    if (mode === "second edit") expect((await requests[1].row())?.state).toBe("filtered");
    expect(await f.reasons()).toEqual(["reassessment_pending"]);
    expect(await f.rows()).toHaveLength(2);
    await expect.poll(async () => (await f.runs()).length, { timeout: 15_000 }).toBe(2);
  }, 40_000);

  it("ignores title edits, refuses other senders and stale markers, and admits the author's marker", async () => {
    const f = await sameHead();
    await f.assess();
    const before = (await f.deliveries()).length;
    expect((await f.send("title")).status).toBe(200);
    expect(await f.deliveries()).toHaveLength(before);
    const own = { id: 44, login: f.endpoint.botUsername!, type: "Bot" };
    await f.send("edited", own);
    await f.send("reassess", own);
    expect(await f.deliveries()).toHaveLength(before);
    const other = { id: 43, login: "someone", type: "User" };
    await f.send("edited", { ...other, type: "Bot" });
    await f.send("reassess", other);
    await f.send("reassess", f.pull.user, "c".repeat(40));
    expect((await f.reasons()).sort()).toEqual(["reassess_head_mismatch", "reassess_not_author", "reassess_not_author"]);
    expect(await f.runs()).toHaveLength(1);
    const next = await f.waitRun(await f.send("reassess"));
    expect(next.receipt.event.event).toBe("reassess");
    expect(await f.rows()).toHaveLength(2);
    expect(await f.checks()).toHaveLength(1);
  }, 40_000);

  it("keeps both events disabled for an existing policy", async () => {
    const f = await sameHead(false);
    await f.assess();
    await f.send("edited");
    await f.send("reassess");
    expect(await f.reasons()).toEqual(["event_disabled", "event_disabled"]);
    expect(await f.checks()).toHaveLength(1);
    expect(await f.rows()).toHaveLength(1);
  }, 40_000);

  it("does not start the first review or duplicate a running first review", async () => {
    const f = await sameHead();
    await f.send("edited");
    await f.send("reassess");
    await f.open();
    await f.send("edited");
    await f.send("reassess");
    expect(await f.reasons()).toEqual(Array(4).fill("head_not_assessed"));
    expect(await f.rows()).toHaveLength(1);
    expect(await f.checks()).toHaveLength(1);
  }, 40_000);

  it("restores the held edit and policy revision through the durable queue", async () => {
    const f = await sameHead(true, 20_000);
    await f.assess();
    const edit = await f.send("edited");
    const held = (await edit.row())!;
    expect(held.state).toBe("received");
    await f.restart();
    const saved = await f.management.configuration(f.endpoint.id, "owner-user");
    await f.management.saveConfiguration(f.endpoint.id, { expectedRevision: saved.revision, configuration: saved.configuration }, "owner-user");
    expect((await f.management.configuration(f.endpoint.id, "owner-user")).revision).toBeGreaterThan(f.revision);
    expect((await edit.row())?.state).toBe("received");
    expect(await f.runs()).toHaveLength(1);
    // Advance only the persisted deadline in this database; there is no local timer after restart.
    await db.update(chatDeliveries).set({ nextAttemptAt: sql`now()` }).where(and(eq(chatDeliveries.companyId, f.companyId), eq(chatDeliveries.id, held.id)));
    await f.drain();
    const next = await f.waitRun(edit);
    expect(next.receipt).toMatchObject({ event: { event: "edited" }, configurationRevision: f.revision });
    expect(await f.runs()).toHaveLength(2);
  }, 40_000);

  it("preserves earlier pull failures through eight paused visits and resumes the same edit", async () => {
    const f = await sameHead(true, 120_000);
    await f.assess();
    const edit = await f.send("edited");
    f.github.failPullReads(f.pull.number, 429, 1);
    const first = await f.release(edit);
    await expect.poll(async () => (await edit.row())?.nextAttemptAt?.getTime(), { timeout: 10_000 })
      .toBeGreaterThan(first.getTime());
    expect((await edit.row())?.normalizedEvent.reassessmentReadAttempts).toBe(1);
    await db.update(companies).set({ status: "paused" }).where(eq(companies.id, f.companyId));
    for (let visit = 0; visit < 8; visit++) {
      const due = await f.release(edit);
      await expect.poll(async () => (await edit.row())?.nextAttemptAt?.getTime(), { timeout: 10_000 })
        .toBeGreaterThan(due.getTime());
      expect(await edit.row()).toMatchObject({ state: "retry", attempts: 0, normalizedEvent: { reassessmentReadAttempts: 1 } });
    }
    expect(await f.rows()).toHaveLength(1);
    await db.update(companies).set({ status: "active" }).where(eq(companies.id, f.companyId));
    await f.waitRun(edit);
    expect(await f.rows()).toHaveLength(2);
    expect(await edit.row()).toMatchObject({ attempts: 1, normalizedEvent: { reassessmentReadAttempts: 1 } });
  }, 40_000);

  it.each([
    { status: 422, failures: 1, recovers: false },
    { status: 429, failures: 8, recovers: false },
    { status: 429, failures: 4, recovers: true },
  ] as const)("resolves a held marker after $failures pull read failures ($status)", async ({ status, failures, recovers }) => {
    const f = await sameHead(true, 120_000);
    await (await f.open()).end("failed");
    const marker = await f.send("reassess");
    await f.restart();
    f.github.failPullReads(f.pull.number, status, failures);
    for (let attempt = 1; attempt <= failures; attempt++) {
      const due = await f.release(marker);
      const terminal = attempt === failures && !recovers;
      // The deadline write by the test does not prove a new read decision.
      await expect.poll(async () => {
        const row = (await marker.row())!;
        return { count: row.normalizedEvent.reassessmentReadAttempts, state: row.state,
          replaced: terminal ? row.nextAttemptAt === null : !!row.nextAttemptAt && row.nextAttemptAt > due };
      }, { timeout: 10_000 }).toEqual({ count: attempt, state: terminal ? "filtered" : "retry", replaced: true });
    }
    if (recovers) {
      await f.release(marker);
      await f.waitRun(marker);
      expect(await marker.row()).toMatchObject({ attempts: 1, normalizedEvent: { reassessmentReadAttempts: 4 } });
    } else {
      expect(await f.reasons()).toEqual(["reassess_pull_unavailable"]);
      expect(await f.rows()).toHaveLength(1);
      expect(await f.sweep()).toEqual({ started: 1 });
      await expect.poll(async () => (await f.runs()).length, { timeout: 15_000 }).toBe(2);
      expect(await f.rows()).toHaveLength(2);
      expect(await f.sweep()).toEqual({ started: 0 });
    }
  }, 40_000);

  it("checks a pushed head at once and filters the held edit before starting the new review", async () => {
    const f = await sameHead();
    await f.assess();
    const edit = await f.send("edited");
    f.pull.head.sha = "e".repeat(40);
    const push = await f.send("synchronize");
    expect((await edit.row())?.state).toBe("received");
    expect(await f.checks()).toHaveLength(2);
    expect((await f.checks()).find(a => a.providerActionId === `github-check:${push.delivery}`))
      .toMatchObject({ status: "received", payload: { event: { headSha: f.pull.head.sha } } });
    const next = await f.waitRun(push);
    expect(next.receipt.headSha).toBe(f.pull.head.sha);
    expect(await f.reasons()).toEqual(["reassess_head_superseded"]);
    expect((await f.rows()).map(r => r.event.event).sort()).toEqual(["opened", "synchronize"]);
    expect(await f.runs()).toHaveLength(2);
  }, 40_000);

  it.each(["failed", "succeeded"] as const)("counts a %s run without a submit but preserves the published check", async status => {
    const f = await sameHead();
    await f.assess();
    const attempt = await f.waitRun(await f.send("edited"));
    await attempt.end(status);
    expect((await f.rows()).find(row => row.id === attempt.receipt.id)?.runId).toBeNull();
    await f.startChecks();
    await expect.poll(async () => {
      const [{ status, result }] = await f.checks();
      return { status, result };
    }, { timeout: 15_000 }).toMatchObject({ status: "processed", result: { code: "assessment_owns_check" } });
    expect(f.writes.map(write => write.conclusion)).toEqual(["success"]);
    const expected = status === "succeeded" ? "incomplete" : "error";
    expect((await f.management.review(f.endpoint.id, attempt.receipt.id)).state).toBe(expected);
    expect((await f.management.reviews(f.endpoint.id)).find(row => row.id === attempt.receipt.id)?.state).toBe(expected);
    const retry = await f.waitRun(await f.send("reassess"));
    expect(await f.rows()).toHaveLength(3);
    await retry.end("failed");
    await (await f.waitRun(await f.send("edited"))).end("failed");
    const capped = await f.send("reassess");
    await expect.poll(async () => (await capped.row())?.state, { timeout: 15_000 }).toBe("filtered");
    expect(await f.reasons()).toEqual(["same_head_reassessment_limit"]);
    expect(await f.rows()).toHaveLength(4);
    expect(await f.runs()).toHaveLength(4);
    expect(await f.checks()).toHaveLength(1);
  }, 60_000);

  it("recovers the committed receipt before reconsidering the live head", async () => {
    const f = await sameHead();
    await f.assess();
    const edit = await f.send("edited");
    const delivery = (await edit.row())!;
    // Refuse the second transaction in this test database only. The receipt,
    // comment and preparing wake commit; the delivery cannot become processed.
    await db.execute(sql`alter table chat_deliveries add constraint interrupt_accept check
      (company_id <> ${sql.raw(`'${f.companyId}'`)} or id <> ${sql.raw(`'${delivery.id}'`)} or state <> 'processed') not valid`);
    try {
      await expect.poll(async () => (await edit.row())?.state, { timeout: 15_000 }).toBe("retry");
      expect(await f.rows()).toHaveLength(2);
      expect(await f.runs()).toHaveLength(1);
      await f.restart();
    } finally {
      await db.execute(sql`alter table chat_deliveries drop constraint interrupt_accept`);
    }
    // Restore the state of a worker stopped before its catch could write retry.
    await db.update(chatDeliveries).set({ state: "processing", updatedAt: new Date(Date.now() - 120_000) })
      .where(and(eq(chatDeliveries.companyId, f.companyId), eq(chatDeliveries.id, delivery.id)));
    f.remote.head = f.pull.head.sha = "e".repeat(40);
    await f.drain();
    await f.waitRun(edit);
    expect(await f.rows()).toHaveLength(2);
    expect(await f.runs()).toHaveLength(2);
    expect(await f.reasons()).toEqual([]);
  }, 40_000);

  it("never starts a sweep over a held or running marker, or a marker over a live sweep", async () => {
    const f = await sameHead();
    await (await f.open()).end("failed");
    const marker = await f.send("reassess");
    expect(await f.sweep()).toEqual({ started: 0 });
    const next = await f.waitRun(marker);
    expect(await f.sweep()).toEqual({ started: 0 });
    await next.end("failed");
    expect(await f.sweep()).toEqual({ started: 1 });
    await f.send("reassess");
    expect(await f.reasons()).toEqual(["review_in_progress"]);
    await expect.poll(async () => (await f.runs()).length, { timeout: 15_000 }).toBe(3);
    expect(await f.rows()).toHaveLength(3);
  }, 40_000);

  // Exercise the saved state after the native turn accepted an update. This
  // is not evidence of a running provider consuming a steer.
  async function steered(withMarker: boolean) {
    const f = await sameHead();
    const initial = await f.open();
    await initial.submit(5, false);
    await f.restart(true);
    const edit = await f.send("edited");
    const marker = withMarker ? await f.send("reassess") : null;
    const second = await marker?.row();
    if (second) {
      // Pause the second drain until the first acknowledgement is durable.
      await db.update(chatDeliveries).set({ nextAttemptAt: new Date(Date.now() + 120_000) })
        .where(and(eq(chatDeliveries.companyId, f.companyId), eq(chatDeliveries.id, second.id)));
    }
    const wake = await f.wake(edit);
    const delivery = (await edit.row())!;
    await db.transaction(async tx => {
      await tx.update(agentWakeupRequests).set({ status: "coalesced", runId: initial.run.id, finishedAt: new Date() })
        .where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.id, wake.id)));
      await tx.update(chatGitHubReviews).set({ runId: initial.run.id, state: "running" })
        .where(and(eq(chatGitHubReviews.companyId, f.companyId), eq(chatGitHubReviews.deliveryId, delivery.id)));
      if (second) await tx.update(chatDeliveries).set({ nextAttemptAt: second.nextAttemptAt })
        .where(and(eq(chatDeliveries.companyId, f.companyId), eq(chatDeliveries.id, second.id)));
    });
    return { f, marker, initial };
  }

  it("keeps a steered review's publication when the original check arrives late", async () => {
    const { f } = await steered(false);
    await f.startChecks();
    await expect.poll(async () => (await f.checks())[0]?.result, { timeout: 10_000 })
      .toMatchObject({ code: "assessment_owns_check" });
    expect(f.writes.map(w => w.conclusion)).toEqual(["success"]);
    expect(f.github.writes().filter(w => w.url.includes("/check-runs"))).toHaveLength(1);
  }, 40_000);

  it("coalesces a marker and edit steered into an older run", async () => {
    const { f, marker } = await steered(true);
    await f.drain();
    await expect.poll(async () => (await marker!.row())?.state, { timeout: 10_000 }).toBe("filtered");
    expect(await f.reasons()).toEqual(["reassessment_pending"]);
    expect((await f.rows()).map(r => r.event.event).sort()).toEqual(["edited", "opened"]);
  }, 40_000);

  it.each(["replayed", "still pending"])("admits an edit after the steered turn ended with its acknowledgement %s at drain", async order => {
    const f = await sameHead();
    const initial = await f.open();
    await initial.submit(5, false);
    await f.restart(true);
    const first = await f.send("edited");
    const wake = await f.wake(first);
    const receipt = (await first.row())!;
    // The steer reached the old turn. Its saved acknowledgement can be
    // reconciled after both the end of the turn and the arrival of new proof.
    await db.update(agentWakeupRequests).set({ status: "deferred_issue_execution",
      payload: { ...wake.payload, githubSteering: { runId: initial.run.id, identityId: randomUUID(),
        commentUpdatedAt: receipt.createdAt.toISOString(), commentDigest: "a".repeat(64) } } })
      .where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.id, wake.id)));
    await initial.end("succeeded");
    await f.restart();
    const edit = await f.send("edited");
    if (order === "replayed") {
      await db.transaction(async tx => {
        await tx.update(agentWakeupRequests).set({ status: "coalesced", runId: initial.run.id, finishedAt: new Date() })
          .where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.id, wake.id)));
        await tx.update(chatGitHubReviews).set({ runId: initial.run.id, state: "incomplete" })
          .where(and(eq(chatGitHubReviews.companyId, f.companyId), eq(chatGitHubReviews.deliveryId, receipt.id)));
      });
    }
    await expect.poll(async () => ["processed", "filtered"].includes((await edit.row())!.state), { timeout: 15_000 }).toBe(true);
    expect((await edit.row())?.state).toBe("processed");
    expect((await f.rows()).filter(row => row.event.event === "edited")).toHaveLength(2);
  }, 40_000);

  it("counts both requests in one window when the first wake ends without a run", async () => {
    const f = await sameHead();
    await f.assess();
    await f.restart(true);
    const first = await f.send("edited");
    const second = await f.send("reassess");
    const held = (await second.row())!;
    expect(held.nextAttemptAt).toEqual((await first.row())!.nextAttemptAt);
    await db.update(chatDeliveries).set({ nextAttemptAt: new Date(Date.now() + 120_000) })
      .where(and(eq(chatDeliveries.companyId, f.companyId), eq(chatDeliveries.id, held.id)));
    const wake = await f.wake(first);
    await db.update(agentWakeupRequests).set({ status: "skipped", error: "retry_exhausted:resume_failed", finishedAt: new Date() })
      .where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.id, wake.id)));
    await f.restart();
    await db.update(chatDeliveries).set({ nextAttemptAt: held.nextAttemptAt })
      .where(and(eq(chatDeliveries.companyId, f.companyId), eq(chatDeliveries.id, held.id)));
    await f.drain();
    await (await f.waitRun(second)).end("failed");
    await (await f.waitRun(await f.send("edited"))).end("failed");
    const fourth = await f.send("reassess");
    await expect.poll(async () => (await fourth.row())?.state, { timeout: 15_000 }).toBe("filtered");
    expect(await f.reasons()).toEqual(["same_head_reassessment_limit"]);
    expect(await f.rows()).toHaveLength(4);
  }, 40_000);

  it.each(["retry exhausted", "coalesced rider"])("admits the next marker after a terminal wake: %s", async ending => {
    const f = await sameHead();
    await f.restart(true);
    const opening = await f.send("opened");
    const wake = await f.wake(opening);
    expect(wake.runId).toBeNull();
    if (ending === "retry exhausted") {
      await db.update(agentWakeupRequests).set({ status: "skipped", error: "retry_exhausted:resume_failed", finishedAt: new Date() })
        .where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.id, wake.id)));
    } else {
      // Only the primary comment is singular. The rider's durable receipt
      // records which run carried it even when no review tool was called.
      const [receipt] = await f.rows();
      const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.assignedAgentId,
        issueId: receipt.issueId, status: "failed", finishedAt: new Date(),
        contextSnapshot: { issueId: receipt.issueId, wakeCommentId: randomUUID(), wakeCommentIds: [wake.payload!.commentId] },
      }).returning();
      await db.update(agentWakeupRequests).set({ status: "coalesced", runId: run.id, finishedAt: new Date() })
        .where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.id, wake.id)));
    }
    await f.restart();
    const marker = await f.send("reassess");
    expect(marker.status).toBe(202);
    const next = await f.waitRun(marker);
    expect(next.receipt.event.event).toBe("reassess");
    expect(await f.rows()).toHaveLength(2);
  }, 40_000);

  it("keeps the sweep out while an aged marker still has a durable delivery", async () => {
    const f = await sameHead();
    await (await f.open()).end("failed");
    const marker = await f.send("reassess");
    const held = (await marker.row())!;
    await db.update(chatDeliveries).set({ nextAttemptAt: new Date(Date.now() + 120_000) }).where(and(eq(chatDeliveries.companyId, f.companyId), eq(chatDeliveries.id, held.id)));
    await f.ageRequests();
    expect(await f.sweep()).toEqual({ started: 0 });
    expect(await f.checks()).toHaveLength(1);
  }, 40_000);

  it.each(["closed marker", "reopened pull"])("takes late check state from the owning delivery: %s", async mode => {
    const f = await sameHead();
    const first = await f.open();
    await first.end("failed");
    const markerFirst = mode === "reopened pull";
    if (markerFirst) {
      // Only the marker is late in this order. Finish the opening action
      // before the marker, rather than racing two ordinary check actions.
      await f.startChecks();
      await expect.poll(async () => (await f.check(first.receipt.event.deliveryId)).status,
        { timeout: 15_000 }).toBe("processed");
      await f.restart();
    } else await f.restart(true);
    const marker = await f.send("reassess");
    if (markerFirst) {
      const restarted = await f.waitRun(marker);
      await restarted.end("failed");
      await f.restart(true);
    }
    const owner = markerFirst ? await f.send("reopened") : marker;
    const wake = await f.wake(owner);
    expect(wake.runId).toBeNull();
    if (!markerFirst) await db.update(agentWakeupRequests)
      .set({ status: "skipped", error: "task_closed", finishedAt: new Date() }).where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.id, wake.id)));
    const earlier = markerFirst ? marker.delivery : first.receipt.event.deliveryId;
    await f.startChecks();
    await expect.poll(async () => (await f.check(earlier))?.status, { timeout: 10_000 }).toBe("processed");
    expect((await f.check(earlier)).result?.code).toBe("superseded");
    await expect.poll(async () => (await f.check(owner.delivery))?.result?.state, { timeout: 10_000 })
      .toBe(markerFirst ? "queued" : "error");
    const current = (await f.rows()).find(r => r.event.deliveryId === owner.delivery)!;
    expect(current.runId).toBeNull();
    expect(f.writes.at(-1)?.status).toBe(markerFirst ? "in_progress" : "completed");
  }, 50_000);

  it("keeps the reopen during a marker hold alive across the intervening check dispatch", async () => {
    const f = await sameHead(true, 120_000);
    const first = await f.open();
    await first.end("failed");
    await f.startChecks();
    await expect.poll(async () => (await f.check(first.receipt.event.deliveryId)).status,
      { timeout: 15_000 }).toBe("processed");
    await f.restart();
    const marker = await f.send("reassess");
    expect(marker.status).toBe(202);
    f.remote.state = f.pull.state = "closed";
    await f.send("closed");
    f.remote.state = f.pull.state = "open";
    const reopen = await f.send("reopened");
    expect(reopen.status).toBe(202);
    // Keep the later delivery behind the marker until both actions have been visited.
    const held = (await reopen.row())!;
    // The grace period only limits a missing delivery, never an open one.
    await db.update(chatActions).set({ createdAt: sql`clock_timestamp() - interval '16 minutes'` })
      .where(and(eq(chatActions.companyId, f.companyId), eq(chatActions.id, (await f.check(reopen.delivery)).id)));
    await db.update(chatDeliveries).set({ nextAttemptAt: sql`now() + interval '2 minutes'` })
      .where(and(eq(chatDeliveries.companyId, f.companyId), eq(chatDeliveries.id, held.id)));
    expect(await f.rows()).toHaveLength(1);
    await f.release(marker);
    const restart = await f.waitRun(marker);
    await f.startChecks();
    const owner = () => f.check(reopen.delivery);
    await expect.poll(async () => (await f.check(marker.delivery)).result?.checkId, { timeout: 15_000 }).toBeTruthy();
    await expect.poll(async () => (await owner()).result, { timeout: 15_000 }).toBeTruthy();
    const waiting = await owner();
    expect((await reopen.row())?.state).toBe("received");
    expect(await f.rows()).toHaveLength(2);
    const [original, pending] = f.writes;
    expect(original.conclusion).toBe("action_required");
    expect(pending.status).toBe("in_progress");
    const id = pending.id;
    expect(id).not.toBe(original.id);
    await f.restart();
    await restart.end("failed");
    await f.release(reopen);
    await (await f.waitRun(reopen)).end("failed");
    await f.startChecks();
    await expect.poll(async () => (await f.check(marker.delivery)).result?.code, { timeout: 15_000 }).toBe("superseded");
    await expect.poll(async () => (await owner()).status, { timeout: 15_000 }).toBe("processed");
    expect.soft(waiting.status).toBe("received");
    expect.soft((await owner()).result).toMatchObject({ checkId: String(id), state: "error" });
    expect.soft(pending).toMatchObject({ id, status: "completed", conclusion: "action_required" });
    expect(f.github.writes().filter(w => w.url.includes("/check-runs") && w.status === "completed").slice(1))
      .toEqual([expect.objectContaining({ method: "PATCH", url: expect.stringMatching(`/check-runs/${id}$`) })]);
    expect(f.writes).toHaveLength(2);
  }, 60_000);

  async function restartRequest(receiptOnly: boolean) {
    const f = await sameHead();
    const first = await f.open();
    await first.end("failed");
    await f.startChecks();
    await expect.poll(async () => (await f.check(first.receipt.event.deliveryId))?.status,
      { timeout: 15_000 }).toBe("processed");
    const original = f.writes[0];
    expect(original.conclusion).toBe("action_required");
    await f.restart(receiptOnly);
    const marker = await f.send("reassess");
    const wake = await f.wake(marker);
    const action = () => f.check(marker.delivery);
    const completions = () => f.github.writes().filter(w => w.url.includes("/check-runs") && w.status === "completed").slice(1);
    return { f, marker, wake, action, original, completions, issueId: first.receipt.issueId };
  }

  it("expires a reopen whose delivery was never saved without taking the marker's check", async () => {
    const { f, wake, action, completions } = await restartRequest(true);
    const first = (await f.rows()).find(r => r.event.event === "opened")!;
    const deliveryId = randomUUID();
    const [endpoint] = await db.select().from(chatEndpoints)
      .where(and(eq(chatEndpoints.companyId, f.companyId), eq(chatEndpoints.id, f.endpoint.id)));
    // Stop at the first save in startGitHubAutomaticReview, before processMessage.
    await githubReviewCheckService(db, f.providerFetch).enqueue(endpoint,
      { ...first.event, event: "reopened", deliveryId }, true, "authorized");
    await f.startChecks();
    await expect.poll(async () => (await f.check(deliveryId)).result?.code, { timeout: 15_000 }).toBe("awaiting_receipt");
    await expect.poll(async () => (await action()).result?.state, { timeout: 15_000 }).toBe("queued");
    const pending = (await action()).result!.checkId;
    await f.restart(true);
    const waiting = await f.check(deliveryId);
    expect(waiting.status).toBe("received");
    await db.update(chatActions).set({ createdAt: sql`clock_timestamp() - interval '15 minutes'` })
      .where(and(eq(chatActions.companyId, f.companyId), eq(chatActions.id, waiting.id)));
    await db.update(agentWakeupRequests).set({ status: "skipped", error: "task_closed", finishedAt: new Date() })
      .where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.id, wake.id)));
    await f.startChecks();
    await expect.poll(async () => (await action()).status, { timeout: 15_000 }).toBe("processed");
    await expect.poll(async () => (await f.check(deliveryId)).result?.retryAt, { timeout: 15_000 }).not.toBe(waiting.result!.retryAt);
    expect(await f.check(deliveryId)).toMatchObject({ status: "processed", result: { code: "superseded" } });
    expect((await action()).result).toMatchObject({ checkId: pending, state: "error" });
    expect(completions()).toEqual([expect.objectContaining({ method: "PATCH", url: expect.stringMatching(`/check-runs/${pending}$`) })]);
    expect(f.writes).toHaveLength(2);
  }, 50_000);

  it.each(["task_closed", "retry_exhausted:resume_failed"])("ends a restart without waiting for unrelated work: %s", async error => {
    const { f, wake, action, issueId, completions } = await restartRequest(true);
    await f.startChecks();
    await expect.poll(async () => (await action()).result?.state, { timeout: 15_000 }).toBe("queued");
    const checkId = (await action()).result!.checkId;
    await f.restart(true);
    await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.assignedAgentId, issueId, status: "running",
      contextSnapshot: { issueId, wakeCommentId: randomUUID() } });
    await db.update(agentWakeupRequests).set({ status: "skipped", error, finishedAt: new Date() })
      .where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.id, wake.id)));
    await f.startChecks();
    await expect.poll(async () => (await action()).status, { timeout: 10_000 }).toBe("processed");
    expect(await action()).toMatchObject({ result: { state: "error", checkId } });
    expect(f.writes.find(w => String(w.id) === checkId)).toMatchObject({ status: "completed", conclusion: "action_required",
      output: { title: "Review execution did not complete" } });
    expect(completions()).toEqual([expect.objectContaining({ method: "PATCH", url: expect.stringMatching(`/check-runs/${checkId}$`) })]);
  }, 40_000);

  it("does not reopen a completed restart on a refused reopen", async () => {
    const { f, wake, action, completions } = await restartRequest(true);
    await db.update(agentWakeupRequests).set({ status: "skipped", error: "retry_exhausted:resume_failed", finishedAt: new Date() })
      .where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.id, wake.id)));
    await f.startChecks();
    await expect.poll(async () => (await action()).status, { timeout: 10_000 }).toBe("processed");
    const saved = await f.management.configuration(f.endpoint.id, "owner-user");
    const defaults = saved.configuration.defaults;
    await f.management.saveConfiguration(f.endpoint.id, { expectedRevision: saved.revision,
      configuration: { ...saved.configuration, defaults: { ...defaults, events: defaults.events.filter(e => e !== "reopened") } } }, "owner-user");
    const refused = await f.send("reopened");
    expect(refused.status).toBe(200);
    await expect.poll(async () => (await f.check(refused.delivery))?.status, { timeout: 10_000 }).toBe("processed");
    expect((await f.check(refused.delivery)).result?.code).toBe("superseded");
    expect(completions()).toHaveLength(1);
    expect(f.writes.every(w => w.status === "completed")).toBe(true);
  }, 40_000);

  it("keeps a joined request open between a failed parent and release, then follows its own rider run", async () => {
    const { f, wake, action, issueId, completions } = await restartRequest(true);
    const [retry] = await db.insert(chatActions).values({ companyId: f.companyId, endpointId: f.endpoint.id,
      kind: "failed_run_retry", status: "failed", providerActionId: randomUUID(),
      payload: { issueId, taskRetryIntentId: randomUUID() } }).returning();
    const child = and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.id, wake.id));
    await db.update(agentWakeupRequests).set({ status: "coalesced",
      payload: { ...wake.payload, coalescedIntoWakeupRequestId: retry.id } }).where(child);
    await f.startChecks();
    await expect.poll(async () => (await action()).result?.state, { timeout: 15_000 }).toBeDefined();
    expect((await action()).result?.state).toBe("queued");
    const checkId = (await action()).result!.checkId;
    await f.restart(true);
    await db.update(agentWakeupRequests).set({ status: "deferred_issue_execution", payload: wake.payload }).where(child);
    const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.assignedAgentId,
      issueId, status: "running", contextSnapshot: { issueId, wakeCommentId: randomUUID(), wakeCommentIds: [wake.payload!.commentId] } }).returning();
    await db.update(agentWakeupRequests).set({ status: "coalesced", runId: run.id, finishedAt: new Date() }).where(child);
    await f.startChecks();
    await expect.poll(async () => (await action()).result?.state, { timeout: 10_000 }).toBe("running");
    expect(await action()).toMatchObject({ status: "received", result: { checkId } });
    expect(completions()).toHaveLength(0);
  }, 40_000);

  it.each(["retry verdict", "no retry"] as const)("follows a lost restart through recovery: %s", async outcome => {
    const { f, marker, wake, action, completions, original } = await restartRequest(false);
    const attempt = await f.waitRun(marker);
    const heartbeat = heartbeatService(db);
    if (outcome === "retry verdict") await attempt.begin();
    await db.update(heartbeatRuns).set({ runtimeMode: "legacy", controllerBootId: randomUUID(),
      controllerLeaseExpiresAt: new Date(0), executionStage: "preparing", startedAt: new Date(), wakeupRequestId: wake.id })
      .where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.id, attempt.run.id)));
    // Stop settlement at the wake write, after process_lost commits and before enqueue.
    let recovery: ReturnType<typeof heartbeat.reapOrphanedRuns> | undefined;
    try {
      await db.transaction(async tx => {
        await tx.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
          eq(agentWakeupRequests.id, wake.id))).for("no key update");
        // Recover the expired controller, not other live test slots.
        recovery = heartbeat.reapOrphanedRuns({ staleThresholdMs: 86_400_000 });
        await expect.poll(async () => (await heartbeat.getRun(attempt.run.id))?.errorCode, { timeout: 15_000 }).toBe("process_lost");
        const lost = (await heartbeat.getRun(attempt.run.id))!;
        await f.startChecks();
        await expect.poll(async () => (await action()).result?.state, { timeout: 15_000 }).toBeDefined();
        expect((await action()).result).toMatchObject({ state: "queued", retryDecisionPending: true });
        if (outcome === "retry verdict") {
          await expect.poll(async () => (await action()).updatedAt.getTime(), { timeout: 45_000 })
            .toBeGreaterThanOrEqual(lost.finishedAt!.getTime() + 10_000);
          expect((await action()).result).toMatchObject({ state: "queued", retryDecisionPending: true });
          expect((await f.send("reassess")).status).toBe(200);
          expect(await f.sweep()).toEqual({ started: 0 });
        } else {
          await f.restart();
          await tx.update(agents).set({ status: "paused" }).where(and(eq(agents.companyId, f.companyId), eq(agents.id, f.assignedAgentId)));
        }
        expect(completions()).toEqual([]);
      });
    } finally {
      await recovery;
    }
    const checkId = (await action()).result!.checkId;
    expect(checkId).not.toBe(String(original.id));
    const retries = (await f.runs()).filter(run => run.retryOfRunId === attempt.run.id);
    if (outcome === "retry verdict") {
      expect(retries).toMatchObject([{ status: "scheduled_retry" }]);
      expect((await f.rows()).find(row => row.id === attempt.receipt.id)?.runId).toBe(attempt.run.id);
      await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() })
        .where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.id, retries[0].id)));
      await attempt.submit(5, false, retries[0].id);
    } else {
      expect(retries).toHaveLength(0);
      await f.startChecks();
    }
    await expect.poll(async () => (await action()).status, { timeout: 60_000 }).toBe("processed");
    expect(completions()).toEqual([expect.objectContaining({ method: "PATCH", url: expect.stringMatching(`/check-runs/${checkId}$`),
      conclusion: outcome === "retry verdict" ? "success" : "action_required" })]);
    expect(original.conclusion).toBe("action_required");
    expect(f.writes.every(w => w.status === "completed")).toBe(true);
  }, 90_000);

  it("preserves ordinary admission after a sweep claim expires with an open delivery", async () => {
    const f = await sameHead(false);
    // A different worker owns the conversation. Neither delivery can drain.
    const thread = `github:${f.pull.head.repo.full_name}:${f.pull.number}`;
    await db.insert(chatEndpointLeases).values({ companyId: f.companyId, endpointId: f.endpoint.id,
      leaseKey: `inbound:${createHash("sha256").update(thread).digest("hex")}`, token: randomUUID(),
      expiresAt: sql`now() + interval '2 minutes'` });
    const now = Date.now();
    expect(await f.sweep(now)).toEqual({ started: 0 });
    expect(await f.sweep(now + 16 * 60_000)).toEqual({ started: 1 });
    await f.ageRequests();
    expect((await f.deliveries()).map(row => row.state)).toEqual(["received"]);
    expect(await f.rows()).toEqual([]);
    f.remote.state = f.pull.state = "closed";
    await f.send("closed");
    f.remote.state = f.pull.state = "open";
    const reopen = await f.send("reopened");
    expect(reopen.status).toBe(202);
    expect((await f.check(reopen.delivery)).payload.admitted).toBe(true);
    expect((await reopen.row())?.state).toBe("received");
  }, 40_000);

  it("preserves ordinary sweep hold for an unbound push carried by an earlier run", async () => {
    const f = await sameHead(false);
    const initial = await f.send("opened");
    const queued = await f.wake(initial);
    const [run] = await f.runs();
    expect(run).toMatchObject({ id: queued.runId, status: "queued" });
    await db.update(heartbeatRuns).set({ runtimeMode: "legacy" })
      .where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.id, run.id)));
    // The first follow-up finds the legacy run and restores the task lock.
    f.pull.head.sha = "c".repeat(40);
    const deferred = await f.wake(await f.send("synchronize"));
    expect(deferred.status).toBe("deferred_issue_execution");
    f.pull.head.sha = "e".repeat(40);
    const push = await f.send("synchronize");
    const joined = await f.wake(push);
    expect(joined).toMatchObject({ status: "coalesced", runId: run.id });
    const receipt = (await f.rows()).find(row => row.event.deliveryId === push.delivery)!;
    expect(receipt.runId).toBeNull();
    expect(receipt.createdAt.getTime()).toBeGreaterThan(run.createdAt.getTime());
    await db.update(agentWakeupRequests).set({ status: "skipped", error: "task_closed", finishedAt: new Date() })
      .where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.id, deferred.id)));
    await (await f.waitRun(initial)).end("failed");
    expect(await f.sweep()).toEqual({ started: 0 });
  }, 40_000);

  it("preserves ordinary sweep after grace during a failed retry handoff", async () => {
    const f = await sameHead(false);
    const opening = await f.open();
    await opening.end("failed");
    await f.restart(true);
    f.pull.head.sha = "e".repeat(40);
    const push = await f.send("synchronize");
    const child = await f.wake(push);
    expect(child.runId).toBeNull();
    // The parent failure has committed but has not released this push.
    const [parent] = await db.insert(chatActions).values({ companyId: f.companyId, endpointId: f.endpoint.id,
      kind: "failed_run_retry", status: "failed", providerActionId: randomUUID(),
      payload: { issueId: opening.receipt.issueId, taskRetryIntentId: randomUUID() } }).returning();
    await db.update(agentWakeupRequests).set({ status: "coalesced",
      payload: { ...child.payload, coalescedIntoWakeupRequestId: parent.id } })
      .where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.id, child.id)));
    expect(await f.sweep()).toEqual({ started: 1 });
  }, 40_000);

  it("preserves ordinary sweep during first-review loss grace", async () => {
    const f = await sameHead(false);
    const opening = await f.open();
    await opening.end("failed");
    await db.update(heartbeatRuns).set({ errorCode: "server_shutdown_interrupted" })
      .where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.id, opening.run.id)));
    expect(await f.sweep(Date.now())).toEqual({ started: 1 });
    expect(await f.checks()).toHaveLength(2);
  }, 40_000);

  it("refuses a marker during first-review loss grace", async () => {
    const f = await sameHead();
    const opening = await f.open();
    await opening.end("failed");
    await db.update(heartbeatRuns).set({ errorCode: "server_shutdown_interrupted" })
      .where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.id, opening.run.id)));
    expect((await f.send("reassess")).status).toBe(200);
    expect(await f.reasons()).toEqual(["head_not_assessed"]);
    expect(await f.checks()).toHaveLength(1);
  }, 40_000);

  it("follows only the joined restart's descendants through a failed intermediate retry", async () => {
    const { f, wake, issueId, action, completions } = await restartRequest(true);
    const values = { companyId: f.companyId, agentId: f.assignedAgentId, issueId,
      contextSnapshot: { issueId, wakeCommentId: randomUUID(), wakeCommentIds: [wake.payload!.commentId] } };
    const [lost] = await db.insert(heartbeatRuns).values({ ...values, status: "failed", errorCode: "server_shutdown_interrupted",
      finishedAt: new Date(0) }).returning();
    await db.update(agentWakeupRequests).set({ status: "coalesced", runId: lost.id, finishedAt: new Date() })
      .where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.id, wake.id)));
    const [middle] = await db.insert(heartbeatRuns).values({ ...values, status: "failed", finishedAt: new Date(),
      retryOfRunId: lost.id }).returning();
    const [last] = await db.insert(heartbeatRuns).values({ ...values, status: "running", retryOfRunId: middle.id }).returning();
    await f.startChecks();
    await expect.poll(async () => (await action()).result?.state, { timeout: 15_000 }).toBeDefined();
    expect((await action()).result?.state).toBe("running");
    expect(completions()).toEqual([]);
    await f.restart(true);
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() })
      .where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.id, last.id)));
    const [other] = await db.insert(heartbeatRuns).values({ ...values, status: "failed", finishedAt: new Date(),
      contextSnapshot: { issueId, wakeCommentId: randomUUID() } }).returning();
    await db.insert(heartbeatRuns).values({ ...values, status: "running", retryOfRunId: other.id, contextSnapshot: other.contextSnapshot });
    await f.startChecks();
    await expect.poll(async () => (await action()).status, { timeout: 10_000 }).toBe("processed");
    expect(completions()).toMatchObject([{ conclusion: "action_required" }]);
  }, 40_000);

  it("follows a newer retry of the same comment before it binds to the marker", async () => {
    const f = await sameHead();
    await (await f.open()).end("failed");
    const marker = await f.send("reassess");
    const attempt = await f.waitRun(marker);
    await attempt.end("failed");
    const [retry] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.assignedAgentId,
      issueId: attempt.receipt.issueId, status: "running", contextSnapshot: attempt.run.contextSnapshot }).returning();
    await f.startChecks();
    const action = async () => (await f.checks()).find(a => a.providerActionId === `github-check:${marker.delivery}`)!;
    await expect.poll(async () => (await action()).result?.state, { timeout: 10_000 }).toBeDefined();
    expect((await action()).result?.state).toBe("running");
    expect((await f.rows()).find(r => r.id === attempt.receipt.id)?.runId).toBe(retry.id);
    expect(f.writes.at(-1)?.status).toBe("in_progress");
  }, 40_000);

  it("does not bind an ended run when its late check sees the marker's queued receipt", async () => {
    const f = await sameHead();
    const first = await f.open();
    await first.end("failed");
    const marker = await f.send("reassess");
    await expect.poll(async () => (await marker.row())?.state, { timeout: 15_000 }).toBe("processed");
    await f.startChecks();
    await expect.poll(async () => (await f.check(first.receipt.event.deliveryId))?.result, { timeout: 15_000 })
      .toMatchObject({ code: "superseded" });
    await expect.poll(async () => (await f.check(marker.delivery))?.result?.state, { timeout: 15_000 }).toBe("queued");
    const receipt = (await f.rows()).find(row => row.event.deliveryId === marker.delivery)!;
    expect(receipt.state).toBe("queued");
    expect(receipt.runId).not.toBe(first.run.id);
    expect(f.writes.length).toBeGreaterThan(0);
    expect(f.writes.every(write => write.status === "in_progress")).toBe(true);
  }, 40_000);
});
