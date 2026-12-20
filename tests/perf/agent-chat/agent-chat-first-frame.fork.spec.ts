import { randomUUID } from "node:crypto";
import { expect, test, type Page } from "@playwright/test";
import { longChatFixture, type ChatFixture } from "./agent-chat-fixture";

const health = "/api/health";
const settings = "/api/instance/settings/experimental";
const openingPath = (fixture: ChatFixture) => `/api/companies/by-prefix/${fixture.company.issuePrefix}/chats/${fixture.agent.id}/bootstrap`;

// Hold the production entry, not the API. No React code can run until release.
async function openChat(page: Page, fixture: ChatFixture, mode: "cold" | "operator" | "stale" | "account" | "navigation") {
  const { company, agent, issue, comments } = fixture;
  const latest = comments.at(-1)!;
  const reads: string[] = [];
  const lookupTimes: number[] = [];
  const recentTimes: number[] = [];
  // LiveUpdatesProvider revalidates individual chats across the read-to-subscribe
  // gap. That read is deliberate and must not be folded into the hard load.
  const network = await page.context().newCDPSession(page);
  await network.send("Network.enable");
  let subscribedAt = Infinity;
  network.on("Network.webSocketHandshakeResponseReceived", ({ response, timestamp }) => {
    if (response.status === 101) subscribedAt = Math.min(subscribedAt, timestamp);
  });
  network.on("Network.requestWillBeSent", ({ request: req, timestamp }) => {
    const { pathname } = new URL(req.url);
    if (req.method !== "GET") return;
    if (pathname === `/api/companies/${company.id}/chats/${agent.id}`) lookupTimes.push(timestamp);
    if (pathname === `/api/issues/${issue.id}/recent-comments`) recentTimes.push(timestamp);
  });
  let markedRead = false;
  page.on("request", (req) => {
    const url = new URL(req.url());
    // The read receipt can trigger live revalidation. Count the opening reads only.
    if (req.method() === "POST" && url.pathname === `/api/issues/${issue.id}/read`) markedRead = true;
    if (!markedRead && req.method() === "GET" && url.pathname.startsWith("/api/")) {
      reads.push(url.pathname);
    }
  });
  let release!: () => void;
  const gate = new Promise<void>((resolve) => { release = resolve; });
  let held = false;
  let bootstrapped = false;
  page.on("response", async (response) => {
    if (!response.ok() || new URL(response.url()).pathname !== openingPath(fixture)) return;
    const { bootstrap: item } = await response.json();
    bootstrapped = item.issue.id === issue.id && item.recentComments.latestCommentId === latest.id;
  });
  await page.route(/\/assets\/index-[^/]+\.js$/, async (route) => {
    held = true;
    await gate;
    await route.continue();
  });
  if (mode === "account") {
    await page.addInitScript(() => sessionStorage.setItem("paperclip:browser-data-owner", "previous-fixture-user"));
  }
  try {
    // An empty sign-in fragment exercises the operator branch without a credential.
    const suffix = mode === "operator" ? "#paperclip-local-operator=" : "";
    await page.goto(`/${company.issuePrefix}/chats/${agent.id}${suffix}`, { waitUntil: "commit" });
    await expect.poll(() => held, { message: "serve the production UI, not the Vite dev server" }).toBe(true);
    await page.waitForFunction(() => document.readyState !== "loading");
    if (mode === "operator") {
      expect(reads).toEqual([]);
    } else {
      await expect.poll(() => bootstrapped, { message: "the newest comment arrives with the entry held" }).toBe(true);
      expect(reads).toContain(openingPath(fixture));
      expect(reads.filter((path) => path === health)).toHaveLength(1);
      expect(reads.filter((path) => path === settings)).toHaveLength(1);
      if (mode === "navigation") {
        await page.evaluate(() => {
          const original = location.href;
          history.pushState({}, "", `${location.pathname}?another`);
          history.pushState({}, "", original);
        });
      }
      if (mode === "stale") {
        await page.waitForFunction(() => !("__PAPERCLIP_EARLY_AGENT_CHAT__" in window), null, { timeout: 10_000 });
      }
    }
  } finally {
    release();
  }

  const reply = page.locator(`[id="comment-${latest.id}"]`);
  await expect(reply).toBeInViewport({ ratio: 0.9 });
  await expect(page.getByTestId("task-chat-composer-stack").locator('[contenteditable="true"]').last()).toBeEditable();
  const fallback = mode !== "cold" && mode !== "operator";
  // The combined by-prefix read owns the chat. Only the shell gates fall back
  // on expiry, navigation or a stale browser owner. Do not duplicate the chat.
  expect(reads.filter((path) => path === openingPath(fixture) || path.endsWith("/chat-bootstrap"))).toHaveLength(1);
  expect(reads.filter((path) => path === "/api/auth/get-session")).toHaveLength(fallback ? 2 : 1);
  expect(reads.filter((path) => path === health)).toHaveLength(fallback ? 2 : 1);
  expect(reads.filter((path) => path === settings)).toHaveLength(fallback ? 2 : 1);
  if (!fallback) expect(reads.filter((path) => path === "/api/companies").length).toBeLessThanOrEqual(1);
  if (mode === "cold") {
    expect(lookupTimes.filter((time) => time < subscribedAt)).toHaveLength(0);
    expect(recentTimes.filter((time) => time < subscribedAt)).toHaveLength(0);
  }
}

test("a cold agent chat reads its newest message before the main bundle runs", async ({ page, request }) => {
  await openChat(page, await longChatFixture(request), "cold");
});

for (const mode of ["operator", "account", "stale", "navigation"] as const) {
  test(`a hard load falls back to the regular shell reads: ${mode}`, async ({ page, request }) => {
    await openChat(page, await longChatFixture(request), mode);
  });
}

for (const path of [health, settings]) {
  test(`a stalled speculative ${path} leaves the shell free to read the server`, async ({ page, request }) => {
    const { company, agent, comments } = await longChatFixture(request);
    let attempts = 0;
    let release!: () => void;
    const stalled = new Promise<void>((resolve) => { release = resolve; });
    await page.route((url) => url.pathname === path, async (route) => {
      if (++attempts > 1) return route.continue();
      await stalled;
      await route.abort();
    });
    try {
      await page.goto(`/${company.issuePrefix}/chats/${agent.id}`, { waitUntil: "commit" });
      await expect(page.locator(`[id="comment-${comments.at(-1)!.id}"]`)).toBeInViewport({ ratio: 0.9 });
      expect(attempts).toBe(2);
    } finally {
      release();
    }
  });
}

test("a reply completed after prefetch but before subscription is not lost on a late mount", async ({ page, request }, info) => {
  const fixture = await longChatFixture(request, `late-${info.project.name}`);
  const { company, agent, issue } = fixture;
  const databaseUrl = process.env.PAPERCLIP_CHAT_PERF_DATABASE_URL;
  if (!databaseUrl) throw new Error("The late-mount test needs the disposable chat fixture database");
  const url = new URL(databaseUrl);
  if (!["localhost", "127.0.0.1", "[::1]"].includes(url.hostname) || !url.pathname.endsWith("_test")) {
    throw new Error("The late-mount test requires a loopback database ending in _test");
  }
  const { createDb, heartbeatRuns, heartbeatRunEvents, issueComments } = await import("../../../packages/db/src/index");
  const id = randomUUID(), runId = randomUUID();
  const body = `Saved before the first subscription ${id}`;
  const companyId = company.id, agentId = agent.id, issueId = issue.id;
  const network = await page.context().newCDPSession(page);
  await network.send("Network.enable");
  const bootstraps: string[] = [];
  network.on("Network.requestWillBeSent", ({ request }) => {
    const path = new URL(request.url).pathname;
    if (path === openingPath(fixture) || path.endsWith("/chat-bootstrap")) bootstraps.push(path);
  });
  let subscribed = false;
  network.on("Network.webSocketHandshakeResponseReceived", ({ response }) => {
    if (response.status === 101) subscribed = true;
  });
  let releaseEntry!: () => void, releaseChat!: () => void;
  const entry = new Promise<void>((resolve) => { releaseEntry = resolve; });
  const chat = new Promise<void>((resolve) => { releaseChat = resolve; });
  await page.route(/\/assets\/index-[^/]+\.js$/, async (route) => { await entry; await route.continue(); });
  await page.route(/\/assets\/AgentChat-[^/]+\.js$/, async (route) => { await chat; await route.continue(); });
  try {
    const early = page.waitForResponse((r) => new URL(r.url()).pathname === openingPath(fixture) && r.ok());
    await page.goto(`/${company.issuePrefix}/chats/${agentId}`, { waitUntil: "commit" });
    expect((await (await early).json()).bootstrap.issue.id).toBe(issueId);
    // Complete a fixture run in the real database while no event subscriber exists.
    const db = createDb(databaseUrl);
    try {
      await db.transaction(async (tx) => {
        const at = new Date();
        await tx.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, runtimeMode: "native",
          status: "succeeded", createdAt: at, startedAt: at, finishedAt: at, contextSnapshot: { issueId } });
        await tx.insert(heartbeatRunEvents).values({ companyId, agentId, runId, seq: 1, eventType: "item.completed",
          payload: { prpEvent: { schema: "paperclip.prp.event.v1", schemaVersion: 1, eventType: "item.completed",
            runId, emittedAt: at.toISOString(), itemId: `answer-${runId}`, payload: { kind: "agentMessage", text: body } } } });
        await tx.insert(issueComments).values({ id, companyId, issueId, authorType: "agent", authorAgentId: agentId, createdByRunId: runId, body });
      });
    } finally {
      await db.$client.end();
    }
    expect((await (await request.get(`/api/issues/${issueId}/recent-comments`)).json()).latestCommentId).toBe(id);
    expect(subscribed).toBe(false);
    releaseEntry();
    await expect.poll(() => subscribed).toBe(true);
    await page.evaluate(() => new Promise<void>((resolve) => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
    expect(await page.evaluate(() => "__PAPERCLIP_EARLY_AGENT_CHAT__" in window)).toBe(true);
  } finally {
    releaseEntry();
    releaseChat();
  }
  await expect(page.locator(`[id="comment-${id}"]`)).toBeVisible();
  expect(bootstraps).toEqual([openingPath(fixture)]);
});
