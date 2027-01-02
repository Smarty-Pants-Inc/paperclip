// Fork: somebody writes on a review's task while the review still waits in the line. The review keeps the rights it was
// asked for with, and the comment gets a turn of its own, with the rights of whoever wrote it.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, it, onTestFinished, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, heartbeatRuns, issues } from "@paperclipai/db";
import { registerServerAdapter, unregisterServerAdapter } from "../../adapters/index.js";
import { chatWebhookBodyParser } from "../../middleware/chat-webhook-body.js";
import { errorHandler } from "../../middleware/error-handler.js";
import { chatWebhookRoutes } from "../../routes/chat-channels.js";
import { issueRoutes } from "../../routes/issues.js";
import { chatChannelService } from "../../services/chat-channels.js";
import { githubChatReviewService } from "../../services/chat-github-reviews.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { boardActor, describeEmbeddedPostgres } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

// The signed webhook, the comment route, the queue, the claim and the review tools are the real ones. GitHub answers
// from the fixture. The reviewer is a stand-in for the agent program: in its turn it asks the review tools to begin.
describeEmbeddedPostgres("a comment on the task of a review that still waits in the line", () => {
  const h = createChatChannelHarness();
  const github = createGitHubHarness(h);
  const reviews = createGitHubReviewHarness(h, github);

  type Author = "owner" | "member" | "other member" | "agent";
  type Turn = { comments: string[]; by: string; review: string; closed?: number };

  async function line() {
    const db = h.db;
    vi.stubEnv("GITHUB_BOT_USER_ID", "800001");
    vi.stubEnv("PAPERCLIP_API_URL", "https://paperclip.example.test");
    onTestFinished(() => { vi.unstubAllEnvs(); });
    const f = await reviews.reviewBotFixture();
    const { companyId, assignedAgentId: agentId } = f;
    await Promise.all([...h.fixtureServices].map(service => service.shutdown()));
    await db.update(companies).set({ defaultResponsibleUserId: "owner-user" }).where(eq(companies.id, companyId));
    await db.update(agents).set({ adapterType: "waiting_reviewer", adapterConfig: {},
      runtimeConfig: { heartbeat: { chatDelivery: "queue", wakeOnDemand: true, maxConcurrentRuns: 1 } } }).where(eq(agents.id, agentId));
    await db.insert(authUsers).values(["second-user", "third-user"].map(id => ({ id, name: id, email: `${id}@example.com`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() }))).onConflictDoNothing();
    await db.insert(companyMemberships).values(["second-user", "third-user"].map(principalId => (
      { companyId, principalType: "user" as const, principalId, status: "active" as const, membershipRole: "operator" as const })));
    // Another agent of the company, at work on a task of its own.
    const [colleague] = await db.insert(agents).values({ companyId, name: "Colleague", role: "engineer", status: "idle", adapterType: "process",
      adapterConfig: { command: "true" }, runtimeConfig: {} }).returning();
    const [ownTask] = await db.insert(issues).values({ companyId, title: "The colleague's own task", status: "in_progress",
      assigneeAgentId: colleague!.id, responsibleUserId: "second-user" }).returning();
    const [ownRun] = await db.insert(heartbeatRuns).values({ companyId, agentId: colleague!.id, status: "running", startedAt: new Date(),
      issueId: ownTask!.id, responsibleUserId: "second-user", contextSnapshot: { issueId: ownTask!.id } }).returning();
    // The reviewer is busy, so what comes now waits in the line.
    const occupy = () => db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", startedAt: new Date() }).returning();
    let [busy] = await occupy();

    let head = "e".repeat(40);
    const pull = () => ({ number: 418, title: "Review", body: "", state: "open", draft: false, base: { sha: "a".repeat(40), ref: "master" },
      head: { sha: head }, user: { id: 42, login: "octocat", type: "User" }, labels: [] });
    f.setSupplementalProviderFetch(async (input, init) => {
      const url = String(input);
      if (url.endsWith("/pulls/418")) return Response.json(pull());
      if (url.includes("/files?")) return Response.json([{ filename: "src/math.ts", status: "modified", patch: "@@ -1 +1 @@\n-old\n+new" }]);
      if (url.includes("/check-runs") && init?.method) return Response.json({ id: 419, external_id: JSON.parse(String(init.body)).external_id,
        app: { id: Number(f.endpoint.botExternalId) }, html_url: "https://github.com/checks/419" });
      if (url.includes("/check-runs?")) return Response.json({ check_runs: [] });
      return undefined;
    });

    const names = new Map<string, string>();
    const turns: Turn[] = [];
    const meanwhile: Array<() => Promise<void>> = [];
    const review = githubChatReviewService(db, f.providerFetch);
    registerServerAdapter({ type: "waiting_reviewer", supportsLocalAgentJwt: false, execute: async ({ runId, context }) => {
      const heard = (context.paperclipWake as { comments?: Array<{ id: string }> } | undefined)?.comments ?? [];
      const [run] = await db.select({ by: heartbeatRuns.responsibleUserId }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const turn: Turn = { comments: heard.flatMap(({ id }) => names.get(id) ?? []), by: String(run?.by), review: "" };
      turns.push(turn);
      turn.review = await review.execute({ companyId, agentId, issueId: String(context.issueId), runId }, "begin_review", { reviewedCommit: head })
        .then(() => `reviews ${head[0]}`, (error: Error) => error.message);
      await meanwhile.shift()?.();
      // Like our reviewer, it closes the task at the end of its turn.
      const closed = await tasks({ type: "agent", agentId, companyId, runId, source: "agent_jwt" })
        .patch(`/api/issues/${String(context.issueId)}`).send({ status: "done" });
      turn.closed = closed.status;
      return { exitCode: 0, signal: null, timedOut: false, provider: "test", model: "test" };
    }, testEnvironment: async () => ({ adapterType: "waiting_reviewer", status: "pass", checks: [], testedAt: new Date().toISOString() }) });
    onTestFinished(() => { unregisterServerAdapter("waiting_reviewer"); });
    const heartbeat = heartbeatService(db);
    const chat = chatChannelService(db, { heartbeat, fetch: f.providerFetch, publicBaseUrl: "https://paperclip.example.test" });
    onTestFinished(async () => { await heartbeat.drainActiveRunExecutions(); await chat.shutdown(); });
    const hooks = express();
    hooks.use("/api/chat-webhooks", chatWebhookBodyParser);
    hooks.use(chatWebhookRoutes(chat));
    const wakes = () => db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, agentId));
    const push = async (action: "opened" | "synchronize", letter: string) => {
      const known = new Set((await wakes()).map(wake => wake.id));
      head = letter.repeat(40);
      const event = github.signedGitHubWebhookRequest({ event: "pull_request", delivery: randomUUID(), webhookSecret: f.webhookSecret,
        payload: { action, installation: { id: 2468 }, sender: { id: 42, login: "octocat" }, pull_request: pull(),
          repository: { id: 97531, full_name: "paperclipai/paperclip", name: "paperclip", owner: { id: 1357, login: "paperclipai" } } } });
      await request(hooks).post(`/api/chat-webhooks/${f.endpoint.publicId}/github`).set(Object.fromEntries(event.headers))
        .send(await event.text()).expect(202);
      const added = async () => (await wakes()).filter(wake => !known.has(wake.id));
      await expect.poll(added, { timeout: 10_000 }).toHaveLength(1);
      const [wake] = await added();
      await expect.poll(async () => (await h.readChatActionsById(wake!.id))[0]?.status, { timeout: 10_000 }).toBe("processed");
      return wake!;
    };
    const issueId = async () => (await h.readChatConversationsByEndpointId(f.endpoint.id))[0]!.issueId!;
    const tasks = (actor: Express.Request["actor"]) => {
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => { req.actor = actor; next(); });
      app.use("/api", issueRoutes(db, h.createStorageService().storage, { chatRunRetries: chat }));
      app.use(errorHandler);
      return request(app);
    };
    const comment = async (author: Author, name: string) => {
      const posted = await tasks(author === "agent"
        ? { type: "agent", agentId: colleague!.id, companyId, runId: ownRun!.id, source: "agent_jwt" }
        : boardActor(companyId, { owner: "owner-user", member: "second-user", "other member": "third-user" }[author])).post(`/api/issues/${await issueId()}/comments`).send({ body: `Please also check ${name}.` });
      expect(posted.status, JSON.stringify(posted.body)).toBe(201);
      names.set(posted.body.id, name);
      await expect.poll(async () => JSON.stringify(await wakes()).includes(posted.body.id), { timeout: 10_000 }).toBe(true);
    };
    /** The reviewer is free again: what waits gets its turn, as long as nothing else takes the reviewer. */
    const free = async () => {
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy!.id));
      for (let quiet = 0; quiet < 3;) {
        const before = turns.length;
        await heartbeat.resumeDeferredExecutionReceipts({ companyId });
        await heartbeat.resumeQueuedRunsForAgent(companyId, agentId);
        await heartbeat.drainActiveRunExecutions();
        quiet = turns.length === before ? quiet + 1 : 0;
      }
    };
    /** The reviewer is free again: everything that waits gets its turn. */
    const play = async () => {
      await free();
      const left = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.status, "queued")));
      expect(left).toEqual([]);
      return turns;
    };
    /** What happens while the reviewer's next turns run, one entry for each turn. */
    const during = (...steps: Array<() => Promise<void>>) => { meanwhile.push(...steps); };
    const set = async (status: "paused" | "idle") => { await db.update(agents).set({ status }).where(eq(agents.id, agentId)); };
    return { push, comment, free, play, wakes, during, set, busyAgain: async () => { [busy] = await occupy(); } };
  }

  const show = (turns: Turn[]) => turns.map(turn => [...turn.comments, turn.review.includes("no active GitHub bot capability") ? "may not review" : turn.review].join(" + "));

  it.each([
    ["owner", ["Q + reviews b"]],
    ["agent", ["Q + reviews b"]],
    ["member", ["reviews b", "Q + may not review"]],
  ] as const)("one comment: %s", async (author, expected) => {
    const { push, comment, play } = await line();
    expect((await push("opened", "b")).status).toBe("queued");
    await comment(author, "Q");
    expect(show(await play())).toEqual(expected);
  }, 90_000);

  it("comments of two members and the owner: each is heard once, and the review goes through", async () => {
    const { push, comment, play } = await line();
    await push("opened", "b");
    for (const [author, name] of [["member", "Q1"], ["other member", "R"], ["owner", "P"], ["member", "Q2"]] as const) await comment(author, name);
    expect(show(await play())).toEqual(["P + reviews b", "Q1 + Q2 + may not review", "R + may not review"]);
  }, 90_000);

  it.each(["before the push", "after the push"])("a push follows, and a member writes %s", async when => {
    const { push, comment, play } = await line();
    await push("opened", "b");
    if (when === "before the push") await comment("member", "Q");
    await push("synchronize", "c");
    if (when === "after the push") await comment("member", "Q");
    const turns = await play();
    expect(turns.flatMap(turn => turn.comments)).toEqual(["Q"]);
    expect(show(turns)).toContain("reviews c");
  }, 90_000);

  const users = { owner: "owner-user", member: "second-user", "other member": "third-user" };
  type Person = keyof typeof users;
  /** Each turn: what it was given, and in whose name it ran. The review was asked for in the owner's name. */
  const inWhoseName = (turns: Turn[]) => turns.map(turn => [turn.comments.join(" + ") || "review", turn.by]);

  it.each<[Person[], Person[]]>([
    [["member"], ["other member"]],
    [["member"], ["owner"]],
    [[], ["member", "other member"]],
    [[], ["member", "owner"]],
    [[], ["owner", "member"]],
  ])("before the review starts %j, while it runs %j: each comment runs in its author's name", async (before, running) => {
    const { push, comment, play, during } = await line();
    await push("opened", "b");
    for (const author of before) await comment(author, author);
    during(async () => { for (const author of running) await comment(author, author); });
    const turns = await play();
    expect(inWhoseName(turns)).toEqual([["review", users.owner], ...[...before, ...running].map(author => [author, users[author]])]);
    expect(turns[0]!.review).toBe("reviews b");
  }, 90_000);

  it("a comment that still waits after the review keeps its author too", async () => {
    const { push, comment, play, during } = await line();
    await push("opened", "b");
    await comment("member", "Q");
    // R waits behind the review. The owner writes when Q already has its turn.
    during(() => comment("other member", "R"), () => comment("owner", "P"));
    expect(inWhoseName(await play())).toEqual([["review", users.owner], ["Q", users.member], ["R", users["other member"]], ["P", users.owner]]);
  }, 90_000);

  it("a push and a member's comment while the review runs: the next review keeps its rights", async () => {
    const { push, comment, play, during } = await line();
    await push("opened", "b");
    during(async () => { await push("synchronize", "c"); await comment("member", "Q"); });
    const turns = await play();
    expect(inWhoseName(turns)).toEqual([["review", users.owner], ["review", users.owner], ["Q", users.member]]);
    expect(turns[1]!.review).toBe("reviews c");
  }, 90_000);

  it.each<[Person, Person]>([["member", "owner"], ["owner", "member"]])(
    "the reviewer is paused while the comment of the %s waits, and the %s writes after that: each keeps its author", async (first, second) => {
      const { push, comment, play, free, during, set } = await line();
      await push("opened", "b");
      during(async () => { await comment(first, "Q"); await set("paused"); });
      await free();
      await set("idle");
      await comment(second, "P");
      const [review, ...rest] = inWhoseName(await play());
      expect(review).toEqual(["review", users.owner]);
      expect(rest.sort()).toEqual([["P", users[second]], ["Q", users[first]]]);
    }, 90_000);

  it("a comment whose own turn waits in the line keeps its author too", async () => {
    const { push, comment, play, during, busyAgain, free } = await line();
    await push("opened", "b");
    await comment("member", "Q");
    // The reviewer is taken by other work when the review ends, so Q's turn waits. Then the owner writes.
    during(busyAgain);
    await free();
    await comment("owner", "P");
    expect(inWhoseName(await play())).toEqual([["review", users.owner], ["Q", users.member], ["P", users.owner]]);
  }, 90_000);
});
