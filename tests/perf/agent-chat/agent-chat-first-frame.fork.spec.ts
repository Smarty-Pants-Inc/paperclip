import { expect, test, type Page } from "@playwright/test";
import { longChatFixture, type ChatFixture } from "./agent-chat-fixture";

const health = "/api/health";
const settings = "/api/instance/settings/experimental";

// Hold the production entry, not the API. No React code can run until release.
async function openChat(page: Page, fixture: ChatFixture, mode: "cold" | "operator" | "stale" | "account" | "navigation") {
  const { company, agent, issue, comments } = fixture;
  const latest = comments.at(-1)!;
  const reads: string[] = [];
  const beforeSubscribe: string[] = [];
  // LiveUpdatesProvider revalidates individual chats across the read-to-subscribe
  // gap. That read is deliberate and must not be folded into the hard load.
  const network = await page.context().newCDPSession(page);
  await network.send("Network.enable");
  let subscribed = false;
  network.on("Network.webSocketHandshakeResponseReceived", ({ response }) => {
    if (response.status === 101) subscribed = true;
  });
  let markedRead = false;
  page.on("request", (req) => {
    const url = new URL(req.url());
    // The read receipt can trigger live revalidation. Count the opening reads only.
    if (req.method() === "POST" && url.pathname === `/api/issues/${issue.id}/read`) markedRead = true;
    if (!markedRead && req.method() === "GET" && url.pathname.startsWith("/api/")) {
      reads.push(url.pathname);
      if (!subscribed) beforeSubscribe.push(url.pathname);
    }
  });
  let release!: () => void;
  const gate = new Promise<void>((resolve) => { release = resolve; });
  let held = false;
  let bootstrapped = false;
  page.on("response", async (response) => {
    if (!response.ok() || !new URL(response.url()).pathname.endsWith("/chat-bootstrap")) return;
    const result = await response.json();
    const item = result.items?.[0] ?? result;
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
      expect(reads).toContain(`/api/companies/${company.id}/chats/${agent.id}`);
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
  expect(reads.filter((path) => path.endsWith("/chat-bootstrap"))).toHaveLength(fallback ? 2 : 1);
  expect(reads.filter((path) => path === "/api/auth/get-session")).toHaveLength(fallback ? 2 : 1);
  expect(reads.filter((path) => path === health)).toHaveLength(fallback ? 2 : 1);
  expect(reads.filter((path) => path === settings)).toHaveLength(fallback ? 2 : 1);
  if (!fallback) expect(reads.filter((path) => path === "/api/companies").length).toBeLessThanOrEqual(1);
  if (mode === "cold") {
    expect(beforeSubscribe.filter((path) => path.includes("/chats/"))).toHaveLength(1);
    expect(beforeSubscribe.filter((path) => path.endsWith("/recent-comments"))).toHaveLength(0);
  }
}

test("a cold agent chat reads its newest message before the main bundle runs", async ({ page, request }) => {
  await openChat(page, await longChatFixture(request), "cold");
});

for (const mode of ["operator", "account", "stale", "navigation"] as const) {
  test(`a hard load falls back to the regular chat reads: ${mode}`, async ({ page, request }) => {
    await openChat(page, await longChatFixture(request), mode);
  });
}

for (const [path, fault] of [[health, 503], [settings, 401], [settings, 503], [health, "stall"], [settings, "stall"]] as const) {
  test(`a speculative ${path} ${fault} leaves the shell free to read the server`, async ({ page, request }) => {
    const { company, agent, comments } = await longChatFixture(request);
    let attempts = 0;
    let release!: () => void;
    const stalled = new Promise<void>((resolve) => { release = resolve; });
    await page.route((url) => url.pathname === path, async (route) => {
      if (++attempts > 1) return route.continue();
      if (fault !== "stall") return route.fulfill({ status: fault, body: "" });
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
