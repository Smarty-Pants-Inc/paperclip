import { createHash, randomUUID } from "node:crypto";
import { and, asc, eq, sql } from "drizzle-orm";
import { expect, it } from "vitest";
import {
  agentWakeupRequests, chatActions, chatEndpointLeases, chatEndpointResources, chatEndpoints, chatGitHubReleaseEdges,
  chatGitHubReleases, chatGitHubReviews, chatIdentityLinks, chatMessageLinks, heartbeatRuns,
} from "@paperclipai/db";
import { githubReviewCheckService } from "../../services/chat-github-checks.js";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { githubChatReviewService } from "../../services/chat-github-reviews.js";
import { githubReleaseService } from "../../services/chat-channels/github/release-service.js";
import { stageGitHubReleaseWork } from "../../services/chat-channels/github/release-ledger.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";
import { describeEmbeddedPostgres, makeMessage, makeThread } from "./providers.js";

describeEmbeddedPostgres("GitHub review checks on an unchanged pull request head", () => {
  const h = createChatChannelHarness();
  const gh = createGitHubHarness(h);
  const rev = createGitHubReviewHarness(h, gh);

  // Inbound processing can still hold the publication lease after linking the comment.
  const waitForIdle = (companyId: string, endpointId: string) => expect.poll(async () =>
    (await h.db.select({ id: chatEndpointLeases.id }).from(chatEndpointLeases).where(and(
      eq(chatEndpointLeases.companyId, companyId), eq(chatEndpointLeases.endpointId, endpointId)))).length,
  { timeout: 10_000 }).toBe(0);

  async function fixture() {
    const db = h.db;
    const f = await rev.reviewBotFixture();
    const endpointId = f.endpoint.id;
    const [resource] = await db.select().from(chatEndpointResources).where(eq(chatEndpointResources.endpointId, endpointId));
    const repository = resource.providerResourceId;
    const [owner, name] = repository.split("/");
    const sender = { id: 42, login: f.principal.handle };
    const pull = {
      number: 418, title: "Review", body: "", state: "open", merged: false, draft: false,
      base: { sha: "a".repeat(40), ref: "master" }, head: { sha: "b".repeat(40) },
      user: { ...sender, type: "User" }, labels: [],
    };
    const checks = new Map<number, Record<string, unknown>>();
    const writes: string[] = [];
    const calls: string[] = [];
    let unavailable = false;
    let lost = false;
    f.setSupplementalProviderFetch(async (input, init) => {
      const url = String(input);
      calls.push(url);
      if (url.endsWith("/pulls/418")) return Response.json(pull);
      if (url.includes("/pulls/418/files?")) {
        return Response.json([{ filename: "src/math.ts", status: "modified", patch: "@@ -1 +1 @@\n-old\n+new" }]);
      }
      if (url.includes("/check-runs?")) return Response.json({ check_runs: [...checks.values()].reverse() });
      if (url.includes("/check-runs") && (init?.method === "POST" || init?.method === "PATCH")) {
        if (unavailable) return Response.json({ message: "Service unavailable" }, { status: 503 });
        const id = init.method === "POST" ? checks.size + 1 : Number(url.split("/").at(-1));
        const body = JSON.parse(String(init.body));
        writes.push(`${init.method} ${id} ${body.status} ${body.output.title}`);
        checks.set(id, { ...checks.get(id), ...body, id, html_url: `https://github.com/checks/${id}`,
          app: { id: Number(f.endpoint.botExternalId) } });
        // The write landed, but its reply never arrives.
        if (lost) {
          lost = false;
          throw new TypeError("fetch failed");
        }
        return Response.json(checks.get(id));
      }
      return undefined;
    });
    const worker = githubReviewCheckService(db, f.providerFetch);
    const webhook = (action: string, delivery: string) => f.service.handleWebhook(f.endpoint.publicId, "github",
      gh.signedGitHubWebhookRequest({ event: "pull_request", delivery, webhookSecret: f.webhookSecret, payload: {
        action, installation: { id: 2468 }, sender, pull_request: pull,
        repository: { id: 97531, full_name: repository, name, owner: { id: 1357, login: owner } },
      } }));
    const idle = () => waitForIdle(f.companyId, endpointId);
    const action = async (delivery: string) => (await db.select().from(chatActions).where(and(
      eq(chatActions.endpointId, endpointId), eq(chatActions.providerActionId, `github-check:${delivery}`))))[0];
    const reviews = () => db.select().from(chatGitHubReviews).where(eq(chatGitHubReviews.endpointId, endpointId));
    const review = async (delivery: string) => (await reviews()).find(row => row.event.deliveryId === delivery)!;
    const admitted = async (delivery: string) => {
      await expect.poll(async () => (await review(delivery))?.state, { timeout: 10_000 }).toBe("queued");
      const row = await review(delivery);
      await expect.poll(async () => (await db.select().from(chatMessageLinks)
        .where(eq(chatMessageLinks.deliveryId, row.deliveryId))).some(link => link.commentId), { timeout: 10_000 }).toBe(true);
      await idle();
      return row;
    };
    // Advance only the selected durable deadline, not the worker's clock.
    const schedule = async (delivery: string, due: boolean) => {
      const row = await action(delivery);
      await db.update(chatActions).set({ result: { ...row.result,
        retryAt: new Date(due ? 0 : Date.now() + 3600_000).toISOString() } }).where(eq(chatActions.id, row.id));
    };
    const pass = async (delivery: string) => {
      await schedule(delivery, true);
      await worker.processPending();
      await schedule(delivery, false);
    };
    const loseReply = async (delivery: string) => {
      lost = true;
      await pass(delivery);
      lost = false;
    };
    const first = randomUUID();
    expect((await webhook("opened", first)).status).toBe(202);
    const { issueId } = await admitted(first);
    const start = async (providerMessageId: string, status: string) => (await db.insert(heartbeatRuns).values({
      companyId: f.companyId, agentId: f.assignedAgentId, status, runtimeMode: "native",
      contextSnapshot: await h.chatWakeContext({ endpointId, issueId, provider: "github", providerMessageId }),
    }).returning())[0];
    const claim = async (runId: string) => githubChatReviewService(db, f.providerFetch).execute({
      companyId: f.companyId, agentId: f.assignedAgentId, issueId, runId,
    }, "begin_review", { reviewedCommit: pull.head.sha });
    const submit = async (runId: string, loseResponse = false) => {
      lost = loseResponse;
      const result = await githubChatReviewService(db, f.providerFetch).execute({
        companyId: f.companyId, agentId: f.assignedAgentId, issueId, runId,
      }, "submit_review", {
        reviewedCommit: pull.head.sha, score: 5, complete: true, summary: "Ready", rationale: "Reviewed the change",
        coverage: { reviewedPaths: ["src/math.ts"], omittedPaths: [], limitations: [] }, findings: [],
      });
      expect(result).toMatchObject({ status: "processed", score: 5 });
    };
    const outagePass = async (delivery: string) => {
      unavailable = true;
      await pass(delivery);
      unavailable = false;
      expect(await action(delivery)).toMatchObject({ status: "failed", result: { retryable: true } });
    };
    const fail = async (runId: string) => {
      await db.update(heartbeatRuns).set({ status: "failed" }).where(eq(heartbeatRuns.id, runId));
    };
    const manual = async () => {
      const thread = makeThread({ channelId: repository, id: `github:${repository}:418` }).thread;
      await h.deliverMessage({ callbacks: f.callbacks, endpointId, provider: "github", thread, trigger: "mention",
        message: makeMessage({ id: "41801", text: `@${f.endpoint.botUsername} review again`,
          userId: "42", userName: sender.login!, mentioned: true }) });
      await idle();
      const run = await start("41801", "running");
      await claim(run.id);
      const row = (await reviews()).find(item => item.runId === run.id)!;
      await schedule(row.event.deliveryId, false);
      return { delivery: row.event.deliveryId, runId: run.id };
    };
    await pass(first);
    expect(writes).toEqual(["POST 1 in_progress Queued for agent"]);
    const endAutomatic = async (outage: boolean) => {
      await start(`pr-event:${first}`, "succeeded");
      if (outage) await outagePass(first);
      else {
        await pass(first);
        expect(await action(first)).toMatchObject({ status: "processed", result: { state: "incomplete" } });
      }
      writes.length = 0;
    };
    return { first, action, review, webhook, admitted, start, claim, submit, fail, manual, endAutomatic, pass, outagePass, loseReply, schedule,
      pull, writes, calls, providerFetch: f.providerFetch };
  }

  /**
   * Pull request 418 in a repository whose review release step is on, with
   * GitHub held in memory. A check run keeps what was sent to it, as GitHub does.
   */
  async function releaseFixture() {
    const db = h.db;
    const sha = (seed: string) => createHash("sha1").update(seed).digest("hex");
    const f = await rev.toolReplyFixture("github:paperclipai/paperclip:418");
    await db.update(chatEndpoints).set({ status: "active" }).where(eq(chatEndpoints.id, f.endpoint.id));
    const [endpoint] = await db.select().from(chatEndpoints).where(eq(chatEndpoints.id, f.endpoint.id));
    const appId = Number(endpoint.botExternalId);
    const botUserId = 7_000_001;
    const repo = "https://api.github.com/repos/paperclipai/paperclip";
    const head = sha("head-1");
    const policy = { file: ".github/review-release-policy.json", tip: sha("tip-1"), blob: sha("policy-a") };
    const projection = {
      format: "review-release-policy/1",
      source: { path: ".mergify.yml", blobSha: policy.blob },
      releasers: [{ name: "paperclip", appId, botUserId }],
      bases: { master: { hold: { labels: ["hold"] },
        excludedPaths: [{ name: "reviewed-elsewhere", files: ["docs/**"], portable: true }], release: { path: "native-review", label: "native-review",
        required: ["Paperclip Review"], releaser: { appId, botUserId }, portable: true } } },
    };
    const pull = { state: "open", draft: true, labels: ["Native-Review"] };
    const pullJson = () => ({ number: 418, state: pull.state, draft: pull.draft, node_id: "PR_418", changed_files: 1,
      head: { sha: head, repo: { full_name: "paperclipai/paperclip" } },
      base: { ref: "master", sha: sha("base"), repo: { id: 97531, private: false, visibility: "public" } },
      labels: pull.labels.map(name => ({ name })), user: { id: 42, login: "octocat", type: "User" }, title: "Change", body: "" });
    type Run = { id: number; name: string; head_sha: string; status: string; [field: string]: unknown };
    const runs: Run[] = [];
    const writes: string[] = [];
    // A lost reply and a 503 with Retry-After can follow a write that landed; a 502 or a plain 503 one that did not.
    let fault: { method: string; reply: "lost" | "502" | "503" | "landed 503" } | null = null;
    const busy = () => Response.json({ message: "Service unavailable" }, { status: 503, headers: { "retry-after": "60" } });
    let clock = Date.parse("2026-01-01T00:00:00Z");
    f.setSupplementalProviderFetch(async (input, init) => {
      const url = String(input);
      const method = init?.method ?? "GET";
      const body = init?.body ? JSON.parse(String(init.body)) : undefined;
      if (url === `https://api.github.com/users/${encodeURIComponent(endpoint.botUsername!)}`)
        return Response.json({ id: botUserId, type: "Bot", login: endpoint.botUsername });
      if (!url.startsWith(repo)) return undefined;
      const path = url.slice(repo.length);
      let match: RegExpExecArray | null;
      if (path === "") return Response.json({ default_branch: "master" });
      if (path === "/branches/master") return Response.json({ commit: { sha: policy.tip } });
      if (path === `/contents/${policy.file}?ref=${policy.tip}`)
        return Response.json({ encoding: "base64", content: Buffer.from(JSON.stringify(projection)).toString("base64") });
      if (path === `/contents/.mergify.yml?ref=${policy.tip}`) return Response.json({ sha: policy.blob });
      if (path === "/commits?sha=master&path=.mergify.yml&per_page=100") return Response.json([{ sha: policy.tip }]);
      if (/^\/commits\/[0-9a-f]{40}\/check-suites/.test(path)) return Response.json({ total_count: 3 });
      if ((match = /^\/commits\/([0-9a-f]{40})\/check-runs\?(?:check_name=([^&]+))?/.exec(path))) {
        const [, ref, name] = match;
        return Response.json({ check_runs: runs.filter(run => run.head_sha === ref &&
          (name === undefined || run.name === decodeURIComponent(name))).reverse() });
      }
      if ((path === "/check-runs" && method === "POST") || ((match = /^\/check-runs\/([0-9]+)$/.exec(path)) && method === "PATCH")) {
        if (fault?.reply === "502" && fault.method === method && body.name === "Paperclip Review") {
          fault = null;
          return Response.json({ message: "Bad gateway" }, { status: 502 });
        }
        if (fault?.reply === "503" && fault.method === method && body.name === "Paperclip Review") {
          fault = null;
          return busy();
        }
        clock += 1000;
        const run: Run = method === "POST"
          ? { id: 5001 + runs.length, name: body.name, head_sha: body.head_sha, status: body.status, app: { id: appId },
            html_url: `https://github.com/checks/${5001 + runs.length}` }
          : runs.find(item => item.id === Number(match![1]))!;
        Object.assign(run, body, { conclusion: body.conclusion ?? null,
          completed_at: body.status === "completed" ? new Date(clock).toISOString() : null });
        if (method === "POST") runs.push(run);
        if (run.name !== "Paperclip Review") return Response.json(run, { status: method === "POST" ? 201 : 200 });
        writes.push(`${method} ${run.id} ${run.status}`);
        // The write landed, but its reply never arrives.
        if (fault?.reply === "lost" && fault.method === method) {
          fault = null;
          throw new TypeError("fetch failed");
        }
        if (fault?.reply === "landed 503" && fault.method === method) {
          fault = null;
          return busy();
        }
        return Response.json(run, { status: method === "POST" ? 201 : 200 });
      }
      if (path.startsWith("/pulls?state=open")) return Response.json(pull.state === "open" ? [pullJson()] : []);
      if (path === "/pulls/418") return Response.json(pullJson());
      if (path.startsWith("/pulls/418/files?"))
        return Response.json([{ filename: "src/math.ts", status: "modified", patch: "@@ -1 +1 @@\n-old\n+new" }]);
      if (path.startsWith("/issues/418/events?")) return Response.json([]);
      if (path === "/issues/418/labels" && method === "POST") {
        for (const name of body.labels as string[]) if (!pull.labels.includes(name)) pull.labels.push(name);
        return Response.json(pull.labels.map(name => ({ name })));
      }
      if ((match = /^\/issues\/418\/labels\/(.+)$/.exec(path)) && method === "DELETE") {
        pull.labels = pull.labels.filter(name => name !== decodeURIComponent(match![1]));
        return Response.json(pull.labels.map(name => ({ name })));
      }
      return undefined;
    });
    const config = await f.management.configuration(f.endpoint.id, "owner-user");
    await f.management.saveConfiguration(f.endpoint.id, { expectedRevision: config.revision, configuration: {
      ...config.configuration,
      repositories: { "97531": {
        reviewDrafts: true, ratingThreshold: 3, events: ["opened", "synchronize", "reopened", "mention", "comment"],
        release: { mode: "release", policyFile: policy.file, paths: [{ base: "master", path: "native-review" }], readyMarks: false },
      } },
    } }, "owner-user");
    const reviews = githubChatReviewService(db, f.providerFetch);
    const releases = githubReleaseService(db, f.providerFetch);
    const checks = githubReviewCheckService(db, f.providerFetch);
    /** Runs every due release work item until none is due. */
    const drain = async () => {
      for (let i = 0; i < 60; i++) if (!(await releases.processPending())) return;
      throw new Error("release work did not settle");
    };
    /** A delivery-like wake of the PR's reconcile. */
    const wake = () => db.transaction(tx => stageGitHubReleaseWork(tx, { companyId: f.companyId, endpointId: f.endpoint.id,
      repositoryId: "97531", repository: "paperclipai/paperclip", pullNumber: 418 }, `wh:97531:${randomUUID()}`));
    const pcrEdges = () => db.select().from(chatGitHubReleaseEdges).where(and(
      eq(chatGitHubReleaseEdges.endpointId, f.endpoint.id), eq(chatGitHubReleaseEdges.source, "pcr")))
      .orderBy(asc(chatGitHubReleaseEdges.position));
    /** Each PCR edge's kind and the last part of its source key. */
    const edges = async () => (await pcrEdges()).map(edge => `${edge.kind} ${edge.sourceKey.split(":").at(-1)}`);
    /** The owner's audited resolution of the write whose outcome was unknown, as the release service takes it. */
    const resolveUnknown = async (companyId = f.companyId) => {
      const unknown = (await pcrEdges()).find(edge => edge.kind === "pcr_unknown")!;
      const attemptKey = unknown.sourceKey.replace(/:outcome$/, "");
      return { attemptKey, resolved: await releases.resolvePcrWrite({ companyId, endpointId: f.endpoint.id,
        repositoryId: "97531", pullNumber: 418, attemptKey, landed: true, actorUserId: "owner-user",
        note: "the check run shows the write" }) };
    };
    const live = async () => (await db.select().from(chatGitHubReleases).where(eq(chatGitHubReleases.endpointId, f.endpoint.id)))
      .map(row => row.state);
    const idle = () => waitForIdle(f.companyId, endpoint.id);
    // Advance only the check worker's durable deadlines, not its clock.
    const dispatchChecks = async () => {
      await idle();
      for (const row of await db.select().from(chatActions).where(and(eq(chatActions.endpointId, f.endpoint.id),
        eq(chatActions.kind, "github_review_check"))))
        await db.update(chatActions).set({ result: { ...row.result, retryAt: new Date(0).toISOString() } })
          .where(eq(chatActions.id, row.id));
      await checks.processPending();
    };
    const endRun = (session = f.session) => db.update(heartbeatRuns).set({ status: "failed" })
      .where(eq(heartbeatRuns.id, session.runId));
    const begin = (session = f.session) => reviews.execute(session, "begin_review", { reviewedCommit: head });
    // A publication that GitHub asked to retry later becomes due, as the outbox finds it then.
    const retryPublications = async () => {
      for (const row of await db.select().from(chatActions).where(and(eq(chatActions.endpointId, f.endpoint.id),
        eq(chatActions.kind, "github_review_publication"), eq(chatActions.status, "failed"))))
        await db.update(chatActions).set({ result: { ...row.result, retryAt: new Date(0).toISOString() } })
          .where(eq(chatActions.id, row.id));
      await reviews.processPending();
    };
    /** The status of each assessment publication, oldest first. */
    const publications = async () => (await db.select().from(chatActions).where(and(eq(chatActions.endpointId, f.endpoint.id),
      eq(chatActions.kind, "github_review_publication"))).orderBy(asc(chatActions.createdAt)))
      .filter(row => row.payload.operation === "assessment").map(row => row.status);
    const submit = (score = 5, session = f.session, invocation = score === 5 ? "pass" : "fail") => reviews.execute(session,
      "submit_review", { reviewedCommit: head, score, complete: true, summary: "Reviewed the change",
        rationale: "The change is small and covered", coverage: { reviewedPaths: ["src/math.ts"], omittedPaths: [], limitations: [] },
        findings: [] }, invocation);
    const publishLowScore = async () => {
      await begin();
      await expect(submit(2)).resolves.toMatchObject({ status: "processed", score: 2 });
      await db.update(heartbeatRuns).set({ status: "succeeded" }).where(eq(heartbeatRuns.id, f.run.id));
      await dispatchChecks();
      await drain();
    };
    const reopen = (delivery: string) => f.service.handleWebhook(endpoint.publicId, "github",
      gh.signedGitHubWebhookRequest({ event: "pull_request", delivery, webhookSecret: f.webhookSecret, payload: {
        action: "reopened", installation: { id: 2468 }, sender: pullJson().user, pull_request: pullJson(),
        repository: { id: 97531, full_name: "paperclipai/paperclip", name: "paperclip", owner: { id: 1357, login: "paperclipai" } },
      } }));
    const newRun = async (providerMessageId: string) => {
      const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.assignedAgentId,
        status: "running", runtimeMode: "native", contextSnapshot: await h.chatWakeContext({ endpointId: endpoint.id,
          issueId: f.session.issueId, provider: "github", providerMessageId }) }).returning();
      return { ...f.session, runId: run.id };
    };
    const queueReopen = async (delivery: string) => {
      expect((await reopen(delivery)).status).toBe(202);
      const providerMessageId = `pr-event:${delivery}`;
      await expect.poll(async () => (await db.select().from(chatMessageLinks).where(and(
        eq(chatMessageLinks.companyId, f.companyId), eq(chatMessageLinks.endpointId, endpoint.id),
        eq(chatMessageLinks.providerMessageId, providerMessageId)))).some(link => link.commentId),
      { timeout: 10_000 }).toBe(true);
      await idle();
      return providerMessageId;
    };
    const failReopen = async () => {
      const providerMessageId = await queueReopen(randomUUID());
      await dispatchChecks();
      expect(writes.at(-1)).toBe("POST 5002 in_progress");
      const run = await newRun(providerMessageId);
      await db.update(heartbeatRuns).set({ status: "failed" }).where(eq(heartbeatRuns.id, run.runId));
      await dispatchChecks();
      expect(runs.at(-1)).toMatchObject({ id: 5002, status: "completed", conclusion: "action_required" });
    };
    /** A person asks the bot, on the PR, to correct the published score. */
    const mention = async () => {
      const thread = makeThread({ channelId: "paperclipai/paperclip", id: "github:paperclipai/paperclip:418" }).thread;
      await h.deliverMessage({ callbacks: f.callbacks, endpointId: endpoint.id, provider: "github", thread, trigger: "mention",
        message: makeMessage({ id: "41802", text: `@${endpoint.botUsername} please correct the score`,
          userId: "42", userName: "octocat", mentioned: true }) });
      await idle();
      return newRun("41802");
    };
    const correct = async () => {
      const session = await mention();
      await expect(submit(5, session)).resolves.toMatchObject({ status: "processed", score: 5 });
      await drain();
      await wake();
      await drain();
      const [row] = await db.select().from(chatGitHubReviews).where(and(eq(chatGitHubReviews.companyId, f.companyId),
        eq(chatGitHubReviews.runId, session.runId)));
      return row;
    };
    return { begin, submit, dispatchChecks, endRun, drain, wake, edges, live, runs, writes, resolveUnknown,
      companyId: f.companyId, endpointId: endpoint.id, pull, publishLowScore, reopen, queueReopen, failReopen, correct,
      mention, newRun, retryPublications, publications,
      /** Each run as GitHub shows it: id, status and conclusion. */
      shown: () => runs.filter(run => run.name === "Paperclip Review").map(run => `${run.id} ${run.status} ${run.conclusion}`),
      failNext: (method: "POST" | "PATCH", reply: "lost" | "502" | "503" | "landed 503") => { fault = { method, reply }; } };
  }

  it.each([
    { write: "POST", reply: "lost", writes: ["POST 5001 completed"],
      edges: ["pcr_intent intent", "pcr_unknown outcome", "pcr_pass resolved"] },
    { write: "PATCH", reply: "lost", writes: ["POST 5001 in_progress", "PATCH 5001 completed"],
      edges: ["pcr_intent intent", "pcr_non_pass outcome", "pcr_intent intent", "pcr_unknown outcome", "pcr_pass resolved"] },
    // Nothing on GitHub shows the first write: it stays unknown, and only the retry's own write is recorded.
    { write: "POST", reply: "502", writes: ["POST 5001 completed"],
      edges: ["pcr_intent intent", "pcr_unknown outcome", "pcr_intent intent", "pcr_pass outcome"] },
  ] as const)("issues the release check after Paperclip Review's $write gets a $reply reply", async scenario => {
    const f = await releaseFixture();
    await f.begin();
    // PATCH: the review's own check run is in progress when its assessment arrives.
    if (scenario.write === "PATCH") await f.dispatchChecks();
    f.failNext(scenario.write, scenario.reply);
    await expect(f.submit()).resolves.toMatchObject({ status: "processed" });
    await f.drain();
    await f.wake();
    await f.drain();
    expect({
      writes: f.writes,
      edges: await f.edges(),
      released: f.runs.filter(run => run.name === "review/released").map(run => run.conclusion),
      live: await f.live(),
    }).toEqual({ writes: scenario.writes, edges: scenario.edges, released: ["success"], live: ["standing"] });
    // A write read back has its one resolution; one with no proof is still the owner's to resolve.
    const { attemptKey, resolved } = await f.resolveUnknown();
    expect(resolved).toBe(scenario.reply === "lost" ? null : attemptKey);
  });

  it.each(["received", "lost"])("releases a manual correction after a failed same-head reopen (reply %s)", async reply => {
    const f = await releaseFixture();
    await f.publishLowScore();
    await f.failReopen();
    if (reply === "lost") f.failNext("POST", "lost");
    const corrected = await f.correct();
    expect({
      writes: f.writes, corrected: corrected.checkId, conclusions: f.runs.map(run => run.conclusion),
      released: f.runs.at(-1)?.name,
      lastEdge: (await f.edges()).at(-1), live: await f.live(),
    }).toEqual({
      writes: ["POST 5001 completed", "POST 5002 in_progress", "PATCH 5002 completed", "POST 5003 completed"],
      corrected: "5003", conclusions: ["failure", "action_required", "success", "success"], released: "review/released",
      lastEdge: reply === "lost" ? "pcr_pass resolved" : "pcr_pass outcome", live: ["standing"],
    });
  }, 90_000);

  it("isolates corrections, refused reopens and lost replies for the same repository and head in two companies", async () => {
    const other = await releaseFixture();
    other.failNext("POST", "502");
    await other.publishLowScore();
    // The same delivery is admitted here. Keep its check pending but not due
    // while the other endpoint processes a refusal and repairs projections.
    const delivery = randomUUID();
    await other.queueReopen(delivery);
    await h.db.update(chatActions).set({ result: { retryAt: new Date(Date.now() + 3600_000).toISOString() } })
      .where(and(eq(chatActions.companyId, other.companyId), eq(chatActions.providerActionId, `github-check:${delivery}`)));
    await other.drain();
    const f = await releaseFixture();
    expect(f.companyId).not.toBe(other.companyId);
    const control = async () => ({
      reviews: await h.db.select().from(chatGitHubReviews).where(eq(chatGitHubReviews.companyId, other.companyId))
        .orderBy(asc(chatGitHubReviews.id)),
      actions: await h.db.select().from(chatActions).where(and(eq(chatActions.companyId, other.companyId),
        eq(chatActions.providerActionId, `github-check:${delivery}`))),
      edges: await other.edges(), live: await other.live(), writes: [...other.writes],
    });
    const before = await control();
    expect(before.edges).toContain("pcr_unknown outcome");
    expect(before.actions).toMatchObject([{ status: "received", payload: { admitted: true } }]);
    expect(before.reviews.find(row => row.event.deliveryId === delivery)?.state).toBe("queued");
    expect((await other.resolveUnknown(f.companyId)).resolved).toBeNull();

    await f.publishLowScore();
    f.failNext("PATCH", "lost");
    const corrected = await f.correct();
    expect(corrected.checkId).toBe("5001");
    expect(await f.live()).toEqual(["standing"]);
    expect((await f.edges()).at(-1)).toBe("pcr_pass resolved");
    await h.db.update(chatIdentityLinks).set({ status: "revoked", revokedAt: new Date() })
      .where(and(eq(chatIdentityLinks.companyId, f.companyId), eq(chatIdentityLinks.endpointId, f.endpointId)));
    // Refused drafts do not enqueue a check.
    f.pull.draft = false;
    expect((await f.reopen(delivery)).status).toBe(200);
    await f.dispatchChecks();
    const [action] = await h.db.select().from(chatActions).where(and(eq(chatActions.companyId, f.companyId),
      eq(chatActions.providerActionId, `github-check:${delivery}`)));
    expect(action).toMatchObject({ status: "processed", payload: { admitted: false },
      result: { code: "assessment_owns_check", reviewId: corrected.id } });
    expect(f.writes).toEqual(["POST 5001 completed", "PATCH 5001 completed"]);
    expect(await control()).toEqual(before);
    const { attemptKey, resolved } = await other.resolveUnknown();
    expect(resolved).toBe(attemptKey);
  }, 90_000);

  it("records the outcome of the check worker's completed write once its lost reply is read back", async () => {
    const f = await releaseFixture();
    await f.begin();
    await f.dispatchChecks();
    await f.endRun();
    f.failNext("PATCH", "lost");
    await f.dispatchChecks();
    await f.dispatchChecks();
    await f.drain();
    expect({ writes: f.writes, edges: await f.edges(), live: await f.live() }).toEqual({
      writes: ["POST 5001 in_progress", "PATCH 5001 completed"],
      edges: ["pcr_intent intent", "pcr_non_pass outcome", "pcr_intent intent", "pcr_unknown outcome", "pcr_non_pass resolved"],
      live: [],
    });
    expect((await f.resolveUnknown()).resolved).toBeNull();
  });

  it.each(["before", "after"])("runs a signed reopen's check %s its review insert", async order => {
    const f = await fixture();
    await f.endAutomatic(false);
    const delivery = randomUUID();
    if (order === "before") {
      // Hold inbound delivery insertion (and thus task preparation) after admission
      // enqueues the check. Leave both review reads and check writes unblocked.
      let response!: Promise<Response>;
      await h.db.$client.begin(async tx => {
        await tx.unsafe("lock table chat_deliveries in share mode");
        response = f.webhook("reopened", delivery);
        await expect.poll(async () => (await f.action(delivery))?.status, { timeout: 10_000 }).toBe("received");
        expect(await f.review(delivery)).toBeUndefined();
        await f.pass(delivery);
      });
      expect((await response).status).toBe(202);
      await f.admitted(delivery);
    } else {
      expect((await f.webhook("reopened", delivery)).status).toBe(202);
      await f.admitted(delivery);
      await f.pass(delivery);
    }
    const row = await f.action(delivery);
    expect({ action: row.status, state: row.result?.state, review: (await f.review(delivery)).state, writes: f.writes })
      .toEqual({ action: "received", state: "queued", review: "queued",
        writes: order === "before" ? [] : ["POST 2 in_progress Queued for agent"] });
    if (order === "before") {
      await f.pass(delivery);
      expect(f.writes).toEqual(["POST 2 in_progress Queued for agent"]);
    }
    await f.start(`pr-event:${delivery}`, "running");
    await f.pass(delivery);
    expect((await f.review(delivery)).state).toBe("running");
  });

  it("gives a signed reopen that finishes before its first dispatch a new check run", async () => {
    const f = await fixture();
    await f.endAutomatic(false);
    const delivery = randomUUID();
    expect((await f.webhook("reopened", delivery)).status).toBe(202);
    await f.admitted(delivery);
    await f.schedule(delivery, false);
    // The reopen's run ends without an assessment before its check action runs.
    await f.start(`pr-event:${delivery}`, "succeeded");
    expect((await f.action(delivery)).result?.state).toBeUndefined();
    await f.pass(delivery);
    expect({ writes: f.writes, review: await f.review(delivery) }).toMatchObject({
      writes: ["POST 2 completed Agent finished without a complete assessment"],
      review: { state: "incomplete", checkId: "2" },
    });
  });

  it("gives a reopen whose saved wake was settled as closed its own completed check run", async () => {
    const f = await fixture();
    await f.endAutomatic(false);
    const delivery = randomUUID();
    expect((await f.webhook("reopened", delivery)).status).toBe(202);
    const row = await f.admitted(delivery);
    await f.schedule(delivery, false);
    // The reopen's wake was saved behind a hold, and the recovery sweep settled
    // it without a run once the task was cancelled. Seed that settled receipt.
    const [wake] = await h.db.select().from(chatActions).where(and(
      eq(chatActions.deliveryId, row.deliveryId), eq(chatActions.kind, "inbound_wakeup")));
    const settled = await h.db.update(agentWakeupRequests).set({ status: "skipped", error: "task_closed", finishedAt: new Date() })
      .where(eq(agentWakeupRequests.id, wake.id)).returning();
    expect(settled).toHaveLength(1);
    await f.pass(delivery);
    expect({ writes: f.writes, first: (await f.review(f.first)).checkId, review: await f.review(delivery),
      action: await f.action(delivery) }).toMatchObject({
      writes: ["POST 2 completed Review execution did not complete"], first: "1",
      review: { state: "error", checkId: "2" }, action: { status: "processed", result: { state: "error" } },
    });
  });

  it.each(["before dispatch", "after a 503", "lost POST reply", "lost PATCH reply"])(
    "publishes a scored reopen on its own check: %s", async scenario => {
      const f = await fixture();
      await f.endAutomatic(false);
      expect(await f.review(f.first)).toMatchObject({ checkId: "1", state: "incomplete" });
      const delivery = randomUUID();
      expect((await f.webhook("reopened", delivery)).status).toBe(202);
      await f.admitted(delivery);
      await f.schedule(delivery, false);
      if (scenario === "after a 503") await f.outagePass(delivery);
      if (scenario === "lost PATCH reply") await f.pass(delivery);
      const run = await f.start(`pr-event:${delivery}`, "running");
      await f.claim(run.id);
      await f.submit(run.id, scenario.startsWith("lost"));
      await f.pass(delivery);
      const review = await f.review(delivery);
      expect(await f.action(delivery)).toMatchObject({
        status: "processed", result: { code: "assessment_owns_check", reviewId: review.id },
      });
      expect({ first: (await f.review(f.first)).checkId, second: review.checkId, writes: f.writes }).toEqual({
        first: "1", second: "2", writes: scenario === "lost PATCH reply"
          ? ["POST 2 in_progress Queued for agent", "PATCH 2 completed 5/5"]
          : ["POST 2 completed 5/5"],
      });
    },
  );

  it.each(["new", "adopted"])("keeps one %s check run when the reply to its completed write is lost", async target => {
    const f = await fixture();
    const adopted = target === "adopted";
    // Adopted: the automatic review's completing write failed, so check 1 is still in progress.
    await f.endAutomatic(adopted);
    let delivery: string = randomUUID();
    if (adopted) {
      const manual = await f.manual();
      await f.fail(manual.runId);
      delivery = manual.delivery;
    } else {
      expect((await f.webhook("reopened", delivery)).status).toBe(202);
      await f.admitted(delivery);
      await f.schedule(delivery, false);
      await f.start(`pr-event:${delivery}`, "succeeded");
    }
    await f.loseReply(delivery);
    expect(await f.action(delivery)).toMatchObject({ status: "failed", result: { retryable: true } });
    await f.pass(delivery);
    expect({ writes: f.writes, action: (await f.action(delivery)).status, review: (await f.review(delivery)).checkId })
      .toEqual({ action: "processed", review: adopted ? "1" : "2", writes: [adopted
        ? "PATCH 1 completed Review execution did not complete"
        : "POST 2 completed Agent finished without a complete assessment"] });
  });

  it.each(["automatic first", "already settled", "manual first"])("publishes each manual state once: %s", async order => {
    const f = await fixture();
    const pending = order !== "already settled";
    await f.endAutomatic(pending);
    const manual = await f.manual();
    const dispatch = async () => {
      if (order === "automatic first") await f.pass(f.first);
      await f.pass(manual.delivery);
      if (order === "manual first") await f.pass(f.first);
    };
    await dispatch();
    await f.fail(manual.runId);
    await dispatch();
    expect(f.writes).toEqual([
      pending ? "PATCH 1 in_progress Agent is reviewing this commit" : "POST 2 in_progress Agent is reviewing this commit",
      `PATCH ${pending ? 1 : 2} completed Review execution did not complete`,
    ]);
    if (pending) expect(await f.action(f.first)).toMatchObject({ status: "processed", result: { code: "superseded" } });
  });

  it("retires a retry without provider access when new work arrives after manual completion", async () => {
    const f = await fixture();
    await f.endAutomatic(true);
    const manual = await f.manual();
    await f.pass(manual.delivery);
    await f.fail(manual.runId);
    await f.pass(manual.delivery);
    const next = randomUUID();
    expect((await f.webhook("reopened", next)).status).toBe(202);
    await f.admitted(next);
    await f.schedule(next, false);
    const calls = f.calls.length;
    await f.pass(f.first);
    expect(f.calls).toHaveLength(calls);
    expect(await f.action(f.first)).toMatchObject({ status: "processed", result: { code: "superseded" } });
    await f.pass(next);
    expect(f.writes.at(-1)).toBe("POST 2 in_progress Queued for agent");
  });

  it("uses admission order when the earlier delivery inserts last, reusing unchanged queued output", async () => {
    const f = await fixture();
    const next = randomUUID();
    expect((await f.webhook("reopened", next)).status).toBe(202);
    await f.admitted(next);
    await f.schedule(next, false);
    // Reproduce an earlier request finishing task preparation after the later one.
    await h.db.update(chatGitHubReviews).set({ createdAt: new Date(Date.now() + 60_000) })
      .where(eq(chatGitHubReviews.id, (await f.review(f.first)).id));
    const calls = f.calls.length;
    await f.pass(f.first);
    expect(f.calls).toHaveLength(calls);
    expect((await f.review(next)).state).toBe("queued");
    await f.pass(next);
    expect(f.writes).toEqual(["POST 1 in_progress Queued for agent"]);
    expect(await f.review(next)).toMatchObject({ state: "queued", checkId: "1" });
    await f.start(`pr-event:${next}`, "running");
    await f.pass(next);
    expect(f.writes.at(-1)).toBe("PATCH 1 in_progress Agent is reviewing this commit");
  });

  it("polls a claimed review's run without reading chat_deliveries", async () => {
    const f = await fixture();
    const run = await f.start(`pr-event:${f.first}`, "running");
    await f.claim(run.id);
    await f.pass(f.first);
    expect(await f.review(f.first)).toMatchObject({ runId: run.id, state: "running" });

    // Restart the check worker with the next dispatch still in the future.
    // PostgreSQL retains the poll's table locks until the transaction ends.
    await h.db.transaction(async tx => {
      const errors: unknown[] = [];
      const coordinator = createDeliveryWorkCoordinator({ owner: tx, canRun: () => true, onError: error => errors.push(error) });
      try {
        const checks = githubReviewCheckService(tx as unknown as typeof h.db, f.providerFetch);
        await checks.registerCheckWork(coordinator, () => true).ready;
        expect(errors).toEqual([]);
        const reads = await tx.execute(sql`select relation::regclass::text as name from pg_locks
          where pid = pg_backend_pid() and mode = 'AccessShareLock'
            and relation in ('heartbeat_runs'::regclass, 'chat_deliveries'::regclass)`);
        expect(reads).toEqual([{ name: "heartbeat_runs" }]);
      } finally { await coordinator.stop(); }
    });
  });

  it("continues following the delivery when the run claims it after merge", async () => {
    const f = await fixture();
    Object.assign(f.pull, { state: "closed", merged: true });
    await f.pass(f.first);
    expect(await f.action(f.first)).toMatchObject({ status: "received", result: { state: "queued" } });
    const run = await f.start(`pr-event:${f.first}`, "running");
    await f.claim(run.id);
    await f.pass(f.first);
    expect(await f.action(f.first)).toMatchObject({ status: "received", result: { state: "running" } });
    await f.fail(run.id);
    await f.pass(f.first);
    expect(await f.review(f.first)).toMatchObject({ state: "error", runId: run.id, assessment: null });
    expect(await f.action(f.first)).toMatchObject({ status: "processed", result: { state: "error" } });
  });

  // The release reads every run of the check and follows only the newest. A run left unfinished below a newer one
  // holds the release for ever; a completed run carries one review's verdict.
  it.each(["its completing write failed", "its run is still live"])(
    "lets a correction finish the newest reopen's unfinished run when %s", async scenario => {
      const f = await releaseFixture();
      await f.publishLowScore();
      const providerMessageId = await f.queueReopen(randomUUID());
      await f.dispatchChecks();
      const reopen = await f.newRun(providerMessageId);
      if (scenario === "its completing write failed") {
        await f.endRun(reopen);
        f.failNext("PATCH", "502");
      }
      await f.dispatchChecks();
      expect(f.shown().at(-1)).toBe("5002 in_progress null");
      const corrected = await f.correct();
      await f.dispatchChecks();
      expect({ shown: f.shown(), corrected: corrected.checkId, live: await f.live() }).toEqual({
        shown: ["5001 completed failure", "5002 completed success"], corrected: "5002", live: ["standing"],
      });
    }, 90_000);

  it("lets a correction finish a reopen's run while the reopen's own publication waits to retry", async () => {
    const f = await releaseFixture();
    await f.publishLowScore();
    const reopen = await f.newRun(await f.queueReopen(randomUUID()));
    await f.dispatchChecks();
    await f.begin(reopen);
    f.failNext("PATCH", "503");
    await expect(f.submit(5, reopen, "reopen")).resolves.toMatchObject({ status: "failed" });
    const corrected = await f.correct();
    // The reopen's publication retries after the newer assessment and steps aside.
    await f.retryPublications();
    expect({ shown: f.shown(), corrected: corrected.checkId, publications: await f.publications(),
      live: await f.live() }).toEqual({
      shown: ["5001 completed failure", "5002 completed success"], corrected: "5002",
      publications: ["processed", "cancelled", "processed"], live: ["standing"],
    });
  }, 90_000);

  it("leaves a newer reopen's run to it when a correction retries after its first write landed", async () => {
    const f = await releaseFixture();
    await f.publishLowScore();
    await f.failReopen();
    const correction = await f.mention();
    f.failNext("POST", "landed 503");
    await expect(f.submit(5, correction)).resolves.toMatchObject({ status: "failed" });
    await f.queueReopen(randomUUID());
    await f.dispatchChecks();
    await f.retryPublications();
    // The landed write is read back, and the reopen keeps its run.
    expect({ shown: f.shown(), edges: (await f.edges()).slice(-3), publications: await f.publications() }).toEqual({
      shown: ["5001 completed failure", "5002 completed action_required", "5003 completed success", "5004 in_progress null"],
      edges: ["pcr_intent intent", "pcr_non_pass outcome", "pcr_pass resolved"],
      publications: ["processed", "cancelled"],
    });
  }, 90_000);

  it.each(["POST", "PATCH"] as const)(
    "leaves a newer reopen's run to it when an assessment retries after its %s landed", async method => {
      const f = await releaseFixture();
      await f.begin();
      // PATCH: the review's own check run is in progress when its assessment arrives.
      if (method === "PATCH") await f.dispatchChecks();
      f.failNext(method, "landed 503");
      await expect(f.submit()).resolves.toMatchObject({ status: "failed" });
      await f.queueReopen(randomUUID());
      await f.dispatchChecks();
      await f.retryPublications();
      expect({ shown: f.shown(), edges: (await f.edges()).slice(-5), publications: await f.publications() }).toEqual({
        shown: ["5001 completed success", "5002 in_progress null"],
        edges: ["pcr_intent intent", "pcr_unknown outcome", "pcr_intent intent", "pcr_non_pass outcome", "pcr_pass resolved"],
        publications: ["cancelled"],
      });
    });

  it.each(["adopted", "failed to complete"])("keeps a run a newer reopen %s from an older review's assessment", async scenario => {
    const f = await releaseFixture();
    await f.begin();
    await f.dispatchChecks();
    const providerMessageId = await f.queueReopen(randomUUID());
    // The reopen's run ends before its check action first runs, and that completing write fails.
    if (scenario === "failed to complete") {
      await f.endRun(await f.newRun(providerMessageId));
      f.failNext("PATCH", "502");
    }
    await f.dispatchChecks();
    const submitted = await f.submit();
    if (scenario === "adopted") await f.endRun(await f.newRun(providerMessageId));
    await f.dispatchChecks();
    // The older review's publication steps aside; the reopen finishes the run it claimed.
    expect({ publication: submitted.status, writes: f.writes, shown: f.shown() }).toEqual({
      publication: "cancelled",
      writes: scenario === "adopted"
        ? ["POST 5001 in_progress", "PATCH 5001 in_progress", "PATCH 5001 completed"]
        : ["POST 5001 in_progress", "PATCH 5001 completed"],
      shown: ["5001 completed action_required"],
    });
  });

  it.each(["refusal's completed", "review's in-progress"])(
    "settles the release ledger once a %s write is read back after a lost reply", async kind => {
      const f = await releaseFixture();
      if (kind === "refusal's completed") {
        await h.db.update(chatIdentityLinks).set({ status: "revoked", revokedAt: new Date() })
          .where(and(eq(chatIdentityLinks.companyId, f.companyId), eq(chatIdentityLinks.endpointId, f.endpointId)));
        f.pull.draft = false;
        expect((await f.reopen(randomUUID())).status).toBe(200);
      } else await f.begin();
      f.failNext("POST", "lost");
      await f.dispatchChecks();
      await f.dispatchChecks();
      expect({ writes: f.writes, edges: await f.edges() }).toEqual({
        writes: [kind === "refusal's completed" ? "POST 5001 completed" : "POST 5001 in_progress"],
        edges: ["pcr_intent intent", "pcr_unknown outcome", "pcr_non_pass resolved"],
      });
      expect((await f.resolveUnknown()).resolved).toBeNull();
    });

  it("adopts its unfinished run when the repository turns private mid-review", async () => {
    const f = await fixture();
    Object.assign(f.pull.base, { repo: { id: 97531, private: true, visibility: "private" } });
    await f.start(`pr-event:${f.first}`, "running");
    await f.pass(f.first);
    expect(f.writes).toEqual(["POST 1 in_progress Queued for agent", "PATCH 1 in_progress Agent is reviewing this commit"]);
  });
});
