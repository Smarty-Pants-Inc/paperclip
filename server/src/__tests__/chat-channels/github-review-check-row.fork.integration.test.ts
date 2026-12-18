import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { expect, it } from "vitest";
import {
  chatActions, chatEndpointLeases, chatEndpointResources, chatGitHubReviews, chatMessageLinks, heartbeatRuns,
} from "@paperclipai/db";
import { githubReviewCheckService } from "../../services/chat-github-checks.js";
import { githubChatReviewService } from "../../services/chat-github-reviews.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";
import { describeEmbeddedPostgres, makeMessage, makeThread } from "./providers.js";

describeEmbeddedPostgres("GitHub review checks on an unchanged pull request head", () => {
  const h = createChatChannelHarness();
  const gh = createGitHubHarness(h);
  const rev = createGitHubReviewHarness(h, gh);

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
    const idle = async () => {
      await expect.poll(async () => (await db.select().from(chatEndpointLeases)
        .where(eq(chatEndpointLeases.endpointId, endpointId))).length, { timeout: 10_000 }).toBe(0);
    };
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
      pull, writes, calls };
  }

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
    if (pending) expect(await f.action(f.first)).toMatchObject({ status: "cancelled", result: { code: "superseded" } });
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
    expect(await f.action(f.first)).toMatchObject({ status: "cancelled", result: { code: "superseded" } });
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
});
