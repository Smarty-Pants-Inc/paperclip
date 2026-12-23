import { randomUUID } from "node:crypto";
import { expect, test, type APIRequestContext, type Page } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

// Playwright turns the browser's back/forward cache off; people have it on.
test.use({ launchOptions: { ignoreDefaultArgs: ["--disable-back-forward-cache"] } });
test.setTimeout(150_000);

type Observed = Window & { __posts: string[]; __postsBeforeReturn: number; __restores: number };

/**
 * Watch, without changing, what this page's channels send, and whether it came back from the cache. It opens no channel
 * of its own: that alone would keep the page out of the cache.
 */
async function observe(page: Page) {
  await page.addInitScript(() => {
    const seen = window as unknown as Observed;
    seen.__posts = [];
    seen.__postsBeforeReturn = 0;
    seen.__restores = 0;
    const post = BroadcastChannel.prototype.postMessage;
    BroadcastChannel.prototype.postMessage = function (message) {
      seen.__posts.push(this.name);
      return post.call(this, message);
    };
    window.addEventListener("pageshow", (event) => {
      if (!event.persisted) return;
      seen.__restores += 1;
      seen.__postsBeforeReturn = seen.__posts.length;
    });
  });
}

/** Two quiet agents, each with one message in its chat. */
async function twoChats(request: APIRequestContext) {
  const f = await setup(request);
  const chat = async (name: string) => {
    const { id } = await json(await request.post(`/api/companies/${f.company.id}/agents`, { data: {
      name, adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", ""], graceSec: 1 },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } },
    } }));
    const { id: issueId } = await json(await request.post(`/api/companies/${f.company.id}/chats/${id}`));
    const text = `Message for ${name} ${randomUUID()}`;
    await json(await request.post(`/api/issues/${issueId}/comments`, { data: { body: text, clientRequestId: randomUUID() } }));
    return { text, issueId, url: `/${f.company.issuePrefix}/chats/${id}` };
  };
  return { ...f, first: await chat("First"), second: await chat("Second") };
}

/** The page takes part in the company's shared polling: it posts on that channel when it mounts, and again when it returns. */
const posted = (page: Page, companyId: string) => page.waitForFunction((id) => {
  const seen = window as unknown as Observed;
  return seen.__posts.slice(seen.__postsBeforeReturn).some((name) => name.includes(id));
}, companyId);

/** Open a chat as a full page load and wait until its message shows and its shared polling has posted. */
async function open(page: Page, chat: { text: string; url: string }, companyId: string) {
  await page.goto(chat.url);
  await expect(page.getByText(chat.text, { exact: true }).first()).toBeVisible({ timeout: 30_000 });
  await posted(page, companyId);
}

/** Go back, and report how the browser got there. */
async function back(page: Page, chat: { text: string }) {
  const started = performance.now();
  await page.goBack({ waitUntil: "commit" });
  await expect(page.getByText(chat.text, { exact: true }).first()).toBeVisible({ timeout: 30_000 });
  const ms = Math.round(performance.now() - started);
  const result = await page.evaluate(() => {
    const [entry] = performance.getEntriesByType("navigation") as Array<PerformanceNavigationTiming & {
      notRestoredReasons?: { reasons?: Array<{ reason: string }> } | null;
    }>;
    return {
      restored: (window as unknown as Observed).__restores > 0,
      reasons: entry?.notRestoredReasons?.reasons?.map(({ reason }) => reason) ?? [],
    };
  });
  console.log("same-company-back", JSON.stringify({ utc: new Date().toISOString(), ms, ...result }));
  return result;
}

test("Back between two chats of one company restores the first from the back/forward cache", async ({ page, request }) => {
  const f = await twoChats(request);
  try {
    await observe(page);
    await open(page, f.first, f.company.id);
    await open(page, f.second, f.company.id);
    expect(await back(page, f.first)).toEqual({ restored: true, reasons: [] });
    await posted(page, f.company.id); // It shares the company's reads with the other open tabs again.
  } finally { await f.restore(); }
});

test("a chat restored by Back shows by itself what was written while the person was in the other one", async ({ page, request }) => {
  const f = await twoChats(request);
  try {
    await observe(page);
    await open(page, f.first, f.company.id);
    await open(page, f.second, f.company.id);
    const missed = `Written meanwhile ${randomUUID()}`, later = `Written after the return ${randomUUID()}`;
    const write = async (body: string) => json(await request.post(`/api/issues/${f.first.issueId}/comments`, { data: { body, clientRequestId: randomUUID() } }));
    await write(missed);
    expect(await back(page, f.first)).toEqual({ restored: true, reasons: [] });
    const started = performance.now();
    await expect(page.getByText(missed, { exact: true }).first()).toBeVisible({ timeout: 10_000 });
    console.log("same-company-back", JSON.stringify({ utc: new Date().toISOString(), missedMessageMs: Math.round(performance.now() - started) }));
    await write(later); // The page is live again, not only read once.
    await expect(page.getByText(later, { exact: true }).first()).toBeVisible({ timeout: 10_000 });
  } finally { await f.restore(); }
});

// The sidebar opens a chat inside the page that is there, so one chat can stand in two pages of the browser's memory. The older of
// the two still holds what its message field held when the person left it, and it writes that down when it is left again.
for (const [before, title] of [["", "an empty field"], ["Older words", "an older draft"]] as const) {
  test(`a draft written later survives Back to a page of the same chat with ${title}`, async ({ page, request }) => {
    const f = await twoChats(request);
    try {
      const field = page.getByTestId("task-chat-composer-input").last().locator('[contenteditable="true"],textarea').first();
      await observe(page);
      await open(page, f.first, f.company.id);
      if (before) await field.fill(before);
      await open(page, f.second, f.company.id);
      const later = `Written later ${randomUUID()}`;
      await page.getByRole("link", { name: "First", exact: true }).first().click();
      await expect(page.getByText(f.first.text, { exact: true }).first()).toBeVisible({ timeout: 30_000 });
      if (before) await expect(field).toHaveText(before);
      await field.fill(later);
      await page.goBack({ waitUntil: "commit" });
      await expect(page.getByText(f.second.text, { exact: true }).first()).toBeVisible({ timeout: 30_000 });
      expect(await back(page, f.first)).toEqual({ restored: true, reasons: [] });
      await expect.soft(field, "the field of the older page after Back").toHaveText(later, { timeout: 5_000 });
      // The person leaves this page as well, and opens the chat anew.
      await page.goto(f.second.url);
      await expect(page.getByText(f.second.text, { exact: true }).first()).toBeVisible({ timeout: 30_000 });
      await page.goto(f.first.url);
      await expect(page.getByText(f.first.text, { exact: true }).first()).toBeVisible({ timeout: 30_000 });
      const kept = await field.textContent();
      console.log("same-company-back", JSON.stringify({ utc: new Date().toISOString(), draftBefore: before, draftLater: later, kept }));
      expect(kept, "the draft when the chat is opened again").toBe(later);
    } finally { await f.restore(); }
  });
}
