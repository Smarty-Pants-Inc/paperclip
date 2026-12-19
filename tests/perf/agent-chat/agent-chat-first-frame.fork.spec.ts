import { expect, test } from "@playwright/test";
import { longChatFixture } from "./agent-chat-fixture";

test("a cold agent chat reads its newest message before the main bundle runs", async ({ page, request }) => {
  const { company, agent, issue, comments } = await longChatFixture(request);
  const latest = comments.at(-1)!;
  const reads: string[] = [];
  page.on("request", (req) => {
    const url = new URL(req.url());
    if (req.method() === "GET" && url.pathname.startsWith("/api/")) reads.push(url.pathname);
  });

  // Hold the production entry, not the API. The real response must arrive while React cannot run.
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
  try {
    await page.goto(`/${company.issuePrefix}/chats/${agent.id}`, { waitUntil: "commit" });
    await expect.poll(() => held, { message: "serve the production UI, not the Vite dev server" }).toBe(true);
    await expect.poll(() => bootstrapped, { message: "the newest comment arrives with the entry held" }).toBe(true);
    expect(reads).toContain(`/api/companies/${company.id}/chats/${agent.id}`);
  } finally {
    release();
  }

  const reply = page.locator(`[id="comment-${latest.id}"]`);
  await expect(reply).toBeInViewport({ ratio: 0.9 });
  await expect(page.getByTestId("task-chat-composer-stack").locator('[contenteditable="true"]').last()).toBeEditable();
  expect(reads.filter((path) => path.endsWith("/chat-bootstrap"))).toHaveLength(1);
  expect(reads.filter((path) => path.includes("/chats/"))).toHaveLength(1);
  expect(reads.filter((path) => path === "/api/auth/get-session")).toHaveLength(1);
  expect(reads.filter((path) => path === "/api/companies").length).toBeLessThanOrEqual(1);
  expect(reads).not.toContain(`/api/issues/${issue.id}/recent-comments`);
});
