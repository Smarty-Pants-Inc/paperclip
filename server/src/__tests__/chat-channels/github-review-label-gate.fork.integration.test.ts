import { createHash, randomUUID } from "node:crypto";
import { createServer, type RequestListener } from "node:http";
import type { AddressInfo } from "node:net";
import { and, eq } from "drizzle-orm";
import express from "express";
import { expect, it, onTestFinished } from "vitest";
import { chatActions, chatDeliveries, chatGitHubReviews } from "@paperclipai/db";
import { chatWebhookBodyParser } from "../../middleware/chat-webhook-body.js";
import { chatWebhookRoutes } from "../../routes/chat-channels.js";
import { githubReviewCheckService } from "../../services/chat-github-checks.js";
import { describeEmbeddedPostgres } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

// A bot with a required or an excluded label reviews only some pull requests. A
// ready one outside that rule must get no check, which GitHub would show as not
// passing, whichever reason the refusal gives. Signed deliveries go through the real webhook route over HTTP, on
// real PostgreSQL; the check calls go to a GitHub HTTP server of the test's own.
const REPOSITORY = { id: 97531, full_name: "paperclipai/paperclip", name: "paperclip", owner: { id: 1357, login: "paperclipai" } };
const LABEL = "review-me";

type Pull = { number: number; title: string; body: string; draft: boolean; base: { sha: string; ref: string };
  head: { sha: string; repo: { full_name: string } }; user: { id: number; login: string; type: string };
  labels: Array<{ name: string }> };

const pull = (number: number, head: string, overrides: Partial<Pull> = {}): Pull => ({
  number, title: `Change ${number}`, body: "", draft: false, base: { sha: "a".repeat(40), ref: "master" },
  head: { sha: head, repo: { full_name: REPOSITORY.full_name } }, user: { id: 42, login: "octocat", type: "User" },
  labels: [], ...overrides,
});

/** Refusals that are decided before the labels, each on a pull request of head `e…e`. */
const RULES = { requiredLabels: [LABEL], excludedLabels: ["wip"], excludedBranches: ["release"] };
const stranger: Partial<Pull> = { user: { id: 99, login: "stranger", type: "User" } };
const releaseBase: Partial<Pull> = { base: { sha: "a".repeat(40), ref: "release" } };
const forkHead: Partial<Pull> = { head: { sha: "e".repeat(40), repo: { full_name: "stranger/paperclip" } } };

async function listen(handler: RequestListener) {
  const server = createServer(handler);
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  onTestFinished(() => new Promise<void>(resolve => { server.closeAllConnections(); server.close(() => resolve()); }));
  return `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
}

/** GitHub's side of the review check: the pull request, its head's check runs, and every check write. */
async function fakeGitHub(appId: string) {
  const pulls = new Map<number, Pull>();
  const checks: Array<Record<string, unknown> & { id: number; head_sha: string }> = [];
  const writes: Array<{ method: string; body: Record<string, unknown> }> = [];
  const origin = await listen((req, res) => {
    const url = new URL(req.url!, "http://github.invalid");
    const chunks: Buffer[] = [];
    req.on("data", chunk => chunks.push(chunk));
    req.on("end", () => {
      const reply = (status: number, value: unknown) => {
        res.writeHead(status, { "content-type": "application/json" });
        res.end(JSON.stringify(value));
      };
      const path = url.pathname.replace("/repos/paperclipai/paperclip", "");
      const one = /^\/pulls\/([0-9]+)$/.exec(path);
      const runs = /^\/commits\/([0-9a-f]{40})\/check-runs$/.exec(path);
      const write = /^\/check-runs(?:\/([0-9]+))?$/.exec(path);
      if (one && req.method === "GET" && pulls.has(Number(one[1])))
        return reply(200, { ...pulls.get(Number(one[1])), state: "open" });
      if (runs && req.method === "GET")
        return reply(200, { check_runs: checks.filter(check => check.head_sha === runs[1]) });
      if (write && (req.method === "POST" || req.method === "PATCH")) {
        const body = JSON.parse(Buffer.concat(chunks).toString()) as Record<string, unknown> & { head_sha: string };
        writes.push({ method: req.method, body });
        let check = checks.find(row => row.id === Number(write[1]));
        if (check) Object.assign(check, body);
        else checks.push(check = { ...body, id: 7000 + checks.length, app: { id: Number(appId) } });
        return reply(200, { id: check.id, html_url: `https://github.com/checks/${check.id}` });
      }
      return reply(404, { message: "Not Found" });
    });
  });
  return { origin, writes, setPull: (value: Pull) => { pulls.set(value.number, value); } };
}

describeEmbeddedPostgres("chat channels: github review label gate", () => {
  const h = createChatChannelHarness();
  const gh = createGitHubHarness(h);
  const reviews = createGitHubReviewHarness(h, gh);

  async function fixture(defaults: Record<string, unknown> = { requiredLabels: [LABEL] }) {
    const f = await reviews.reviewBotFixture();
    const config = await f.management.configuration(f.endpoint.id, "owner-user");
    await f.management.saveConfiguration(f.endpoint.id, { expectedRevision: config.revision,
      configuration: { ...config.configuration, defaults: { ...config.configuration.defaults, ...defaults } } }, "owner-user");

    const github = await fakeGitHub(f.endpoint.botExternalId!);
    f.setSupplementalProviderFetch(async (input, init) => {
      const url = new URL(String(input));
      if (url.origin !== "https://api.github.com" ||
        !/^\/repos\/paperclipai\/paperclip\/(pulls\/[0-9]+$|commits\/|check-runs)/.test(url.pathname)) return undefined;
      return fetch(`${github.origin}${url.pathname}${url.search}`, init);
    });

    const app = express();
    app.use("/api/chat-webhooks", chatWebhookBodyParser);
    app.use(chatWebhookRoutes(f.service));
    const paperclip = await listen(app);

    /** Sends one signed `pull_request` delivery to the webhook route, as GitHub does. */
    const deliver = async (action: string, value: Pull) => {
      github.setPull(value);
      const delivery = randomUUID();
      const signed = gh.signedGitHubWebhookRequest({ event: "pull_request", delivery, webhookSecret: f.webhookSecret,
        payload: { action, installation: { id: 2468 }, repository: REPOSITORY, sender: { id: value.user.id, login: value.user.login },
          pull_request: value } });
      const response = await fetch(`${paperclip}/api/chat-webhooks/${f.endpoint.publicId}/github`,
        { method: "POST", headers: signed.headers, body: await signed.text() });
      expect(response.status).toBeLessThan(300);
      return delivery;
    };
    /** Why a delivery was refused. The line is written after the delivery's check was decided. */
    const refusal = async (delivery: string) => {
      const providerEventId = `github:policy_ingress:${createHash("sha256").update(delivery).digest("hex")}`;
      const [line] = await h.db.select().from(chatDeliveries).where(and(
        eq(chatDeliveries.endpointId, f.endpoint.id), eq(chatDeliveries.providerEventId, providerEventId)));
      return (line?.normalizedEvent.filtering as { reason?: string } | undefined)?.reason;
    };
    const refused = (delivery: string, reason: string) =>
      expect.poll(() => refusal(delivery), { timeout: 10_000 }).toBe(reason);
    const checkWorker = githubReviewCheckService(h.db, f.providerFetch);
    const checkActionsOf = async (head: string) => (await h.db.select().from(chatActions).where(and(
      eq(chatActions.endpointId, f.endpoint.id), eq(chatActions.kind, "github_review_check"))))
      .filter(row => (row.payload.event as { headSha: string }).headSha === head);
    const reviewsOf = (head: string) => h.db.select().from(chatGitHubReviews).where(and(
      eq(chatGitHubReviews.endpointId, f.endpoint.id), eq(chatGitHubReviews.headSha, head)));
    /** The check of an admitted delivery. The worker can find the pull request's lease held, so it runs again. */
    const written = (count: number) => expect.poll(async () => {
      await checkWorker.processPending();
      return github.writes.length;
    }, { timeout: 10_000 }).toBe(count);
    return { ...f, ...github, deliver, refused, checkWorker, checkActionsOf, reviewsOf, written };
  }

  it.each([
    ["required_label_missing", { requiredLabels: [LABEL] }, []],
    ["label_excluded", { excludedLabels: ["wip"] }, [{ name: "wip" }]],
  ])("posts no check on a ready pull request refused for %s", async (reason, defaults, labels) => {
    const f = await fixture(defaults);
    const head = "c".repeat(40);
    for (const action of ["opened", "synchronize", "reopened", "ready_for_review"]) {
      await f.refused(await f.deliver(action, pull(71, head, { labels })), reason);
      await f.checkWorker.processPending();
    }
    expect(f.writes).toEqual([]);
    expect(await f.checkActionsOf(head)).toEqual([]);
    expect(await f.reviewsOf(head)).toEqual([]);
  });

  it("reviews a pull request that has the label, and posts its check", async () => {
    const f = await fixture();
    const head = "d".repeat(40);
    await f.deliver("opened", pull(72, head, { labels: [{ name: LABEL }] }));
    await expect.poll(async () => (await f.reviewsOf(head)).length, { timeout: 10_000 }).toBe(1);
    await f.written(1);
    expect(f.writes).toEqual([{ method: "POST", body: expect.objectContaining({ name: "Paperclip Review",
      head_sha: head, status: "in_progress", output: expect.objectContaining({ title: "Queued for agent" }) }) }]);
  });

  it.each([
    ["person_not_authorized", "without the required label", stranger, []],
    ["branch_excluded", "without the required label", releaseBase, []],
    ["fork_head", "without the required label", forkHead, []],
    ["person_not_authorized", "with an excluded label", stranger, [{ name: LABEL }, { name: "wip" }]],
  ])("posts no check on a refusal for %s of a pull request %s", async (reason, _labels, overrides, labels) => {
    const f = await fixture(RULES);
    const head = "e".repeat(40);
    await f.refused(await f.deliver("opened", pull(73, head, { ...overrides, labels })), reason);
    await f.checkWorker.processPending();
    expect(f.writes).toEqual([]);
    expect(await f.checkActionsOf(head)).toEqual([]);
  });

  it.each([
    ["person_not_authorized", stranger, "Authorized manual review required"],
    ["branch_excluded", releaseBase, "Authorized manual review required"],
    ["fork_head", forkHead, "Not reviewed: the head is in another repository"],
  ])("still posts the check of a refusal for %s when the labels let the bot in", async (reason, overrides, title) => {
    const f = await fixture(RULES);
    const value = pull(73, "e".repeat(40), { ...overrides, labels: [{ name: LABEL }] });
    await f.refused(await f.deliver("opened", value), reason);
    await f.written(1);
    expect(f.writes).toEqual([{ method: "POST", body: expect.objectContaining({ head_sha: value.head.sha,
      status: "completed", conclusion: "action_required", output: expect.objectContaining({ title }) }) }]);
  });

  it("posts no check on a refused draft that has the label", async () => {
    const f = await fixture();
    const head = "f".repeat(40);
    const value = pull(74, head, { draft: true, labels: [{ name: LABEL }],
      head: { sha: head, repo: { full_name: "stranger/paperclip" } } });
    await f.refused(await f.deliver("opened", value), "fork_head");
    await f.checkWorker.processPending();
    expect(f.writes).toEqual([]);
    expect(await f.checkActionsOf(head)).toEqual([]);
  });

  it("leaves the head's check as it is when the label is removed, and posts none on the next push", async () => {
    const f = await fixture();
    const head = "1".repeat(40);
    await f.deliver("opened", pull(75, head, { labels: [{ name: LABEL }] }));
    await expect.poll(async () => (await f.reviewsOf(head)).length, { timeout: 10_000 }).toBe(1);
    await f.written(1);

    // The label is removed. GitHub's `unlabeled` event starts nothing; a later event for the same head is refused.
    await f.deliver("unlabeled", pull(75, head));
    await f.refused(await f.deliver("reopened", pull(75, head)), "required_label_missing");
    await f.checkWorker.processPending();
    expect(f.writes).toHaveLength(1);
    expect(await f.checkActionsOf(head)).toHaveLength(1);

    const next = "2".repeat(40);
    await f.refused(await f.deliver("synchronize", pull(75, next)), "required_label_missing");
    // The old head's check is polled once more, finds the head moved, and stops without a write.
    await expect.poll(async () => {
      await f.checkWorker.processPending();
      return (await f.checkActionsOf(head)).map(row => [row.status, row.result?.code]);
    }, { timeout: 30_000, interval: 500 }).toEqual([["cancelled", "stale_head"]]);
    expect((await f.reviewsOf(head)).map(row => row.state)).toEqual(["superseded"]);
    expect(await f.checkActionsOf(next)).toEqual([]);
    expect(f.writes).toHaveLength(1);
  }, 60_000);
});
