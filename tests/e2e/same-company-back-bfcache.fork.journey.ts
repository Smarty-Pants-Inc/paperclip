import { randomUUID } from "node:crypto";
import { expect, test, type APIRequestContext, type Page } from "@playwright/test";
import { json, send, setup } from "./agent-chat.shared";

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
const field = (page: Page) => page.getByTestId("task-chat-composer-input").last().locator('[contenteditable="true"],textarea').first();

/** The first chat, left with something in its field; then the second one; then the first again, inside the second one's page; and Back to the first page. */
async function detour(page: Page, f: Awaited<ReturnType<typeof twoChats>>, steps: { older?: () => Promise<void>; later: () => Promise<void>; name?: string; first?: { text: string; url: string } }) {
  const first = steps.first ?? f.first;
  await observe(page);
  await open(page, first, f.company.id);
  await steps.older?.();
  await open(page, f.second, f.company.id);
  await page.getByRole("link", { name: steps.name ?? "First", exact: true }).first().click();
  await expect(page.getByText(first.text, { exact: true }).first()).toBeVisible({ timeout: 30_000 });
  await steps.later();
  await page.goBack({ waitUntil: "commit" });
  await expect(page.getByText(f.second.text, { exact: true }).first()).toBeVisible({ timeout: 30_000 });
  await page.goBack({ waitUntil: "commit" });
  await expect(page.getByText(first.text, { exact: true }).first()).toBeVisible({ timeout: 30_000 });
}

/** The person leaves the page as well, and opens the chat anew. */
async function reopen(page: Page, f: Awaited<ReturnType<typeof twoChats>>, first = f.first) {
  await page.goto(f.second.url);
  await expect(page.getByText(f.second.text, { exact: true }).first()).toBeVisible({ timeout: 30_000 });
  await page.goto(first.url);
  await expect(page.getByText(first.text, { exact: true }).first()).toBeVisible({ timeout: 30_000 });
}
const restored = (page: Page) => page.evaluate(() => (window as unknown as Observed).__restores > 0);
const note = (fields: Record<string, unknown>) => console.log("same-company-back", JSON.stringify({ utc: new Date().toISOString(), ...fields }));

for (const [before, title] of [["", "an empty field"], ["Older words", "an older draft"]] as const) {
  test(`a draft written later survives Back to a page of the same chat with ${title}`, async ({ page, request }) => {
    const f = await twoChats(request);
    try {
      const later = `Written later ${randomUUID()}`;
      await detour(page, f, {
        older: async () => { if (before) await field(page).fill(before); },
        later: async () => {
          if (before) await expect(field(page)).toHaveText(before);
          await field(page).fill(later);
        },
      });
      expect(await restored(page), "the page came from the browser's memory").toBe(true);
      await expect.soft(field(page), "the field of the older page after Back").toHaveText(later, { timeout: 5_000 });
      await reopen(page, f);
      const kept = await field(page).textContent();
      note({ draftBefore: before, draftLater: later, kept });
      expect(kept, "the draft when the chat is opened again").toBe(later);
    } finally { await f.restore(); }
  });
}

// A page that holds more than a draft is not kept at all, but loaded anew, as it always was: a waiting message open for a change, a
// file that did not arrive, a send on its way, an open dialog. And a page that is kept reads what a later page has stored meanwhile.
test("a message still on its way in a later page is still on its way after Back, and arrives once", async ({ page, request }) => {
  const f = await twoChats(request);
  try {
    const text = `Sent later ${randomUUID()}`, comments = new RegExp(`/api/issues/${f.first.issueId}/comments$`);
    await detour(page, f, { later: async () => {
      await page.route(comments, route => route.request().method() === "POST" ? undefined : route.continue()); // no answer
      await field(page).fill(text);
      const asked = page.waitForRequest(sent => sent.method() === "POST" && comments.test(new URL(sent.url()).pathname));
      await field(page).press("Enter");
      await asked;
    } });
    const notice = page.getByTestId("pending-send-notice");
    const said = await notice.first().innerText({ timeout: 10_000 }).catch(() => null);
    note({ onItsWay: true, restored: await restored(page), said });
    expect(said, "the page says that a message is on its way").not.toBeNull();
    await page.unroute(comments);
    await reopen(page, f);
    await expect(notice).toHaveCount(0, { timeout: 60_000 });
    const stored = (await json(await request.get(`/api/issues/${f.first.issueId}/comments`))) as { body: string }[];
    expect(stored.filter(comment => comment.body === text)).toHaveLength(1);
  } finally { await f.restore(); }
});

test("a draft written later survives Back to a page in which a waiting message was being changed", async ({ page, request }) => {
  const f = await twoChats(request);
  try {
    const later = `Written later ${randomUUID()}`, waiting = "Book the small room.", running = "Provider is streaming and ready to stop.";
    const chat = await json(await request.post(`/api/companies/${f.company.id}/chats/${f.agent.id}`, { data: {} }));
    expect(chat.id).toBeTruthy();
    await page.goto(f.route);
    await send(page, { action: "hold" });
    await expect(page.getByText(running).first()).toBeVisible({ timeout: 60_000 });
    await send(page, waiting);
    const first = { text: running, url: f.route };
    await detour(page, f, {
      first, name: f.agent.name,
      older: async () => {
        await page.getByTestId("task-chat-scroller").getByText(waiting).hover();
        await page.getByRole("button", { name: "Edit message" }).first().click();
        await expect(field(page)).toHaveText(waiting);
      },
      later: async () => { await field(page).fill(later); },
    });
    const came = await restored(page), cancel = page.getByRole("button", { name: /^cancel/i });
    if (await cancel.first().isVisible().catch(() => false)) await cancel.first().click(); // the older page's edit is still open
    await page.waitForTimeout(1_000);
    const after = await field(page).textContent();
    await reopen(page, f, first);
    const kept = await field(page).textContent();
    note({ waitingMessageOpen: true, restored: came, draftLater: later, after, kept });
    expect(kept, "the draft when the chat is opened again").toBe(later);
  } finally { await f.restore(); }
});

test("a file added later survives Back to a page in which a file did not arrive", async ({ page, request }) => {
  const f = await twoChats(request);
  try {
    const attach = (name: string) => page.locator('input[type="file"]').last().setInputFiles({ name, mimeType: "text/plain", buffer: Buffer.from("made-up offer") });
    const uploads = /\/attachments$/, later = `Written later ${randomUUID()}`;
    await detour(page, f, {
      older: async () => {
        await page.route(uploads, route => route.fulfill({ status: 500, contentType: "application/json", body: '{"error":"made-up fault"}' }));
        await attach("lost.txt");
        await expect(page.getByText("lost.txt").last()).toBeVisible({ timeout: 20_000 });
        await page.waitForTimeout(1_000);
        await page.unroute(uploads);
      },
      later: async () => {
        await field(page).fill(later);
        const stored = page.waitForResponse(response => response.request().method() === "POST" && uploads.test(new URL(response.url()).pathname) && response.ok());
        await attach("offer.txt");
        await stored;
        await expect(page.getByText("offer.txt").last()).toBeVisible({ timeout: 20_000 });
        await page.waitForTimeout(1_000);
      },
    });
    const came = await restored(page);
    await page.waitForTimeout(1_000);
    await attach("third.txt"); // Back on the page, the person adds one more.
    await expect(page.getByText("third.txt").last()).toBeVisible({ timeout: 20_000 });
    await page.waitForTimeout(2_000);
    await reopen(page, f);
    const kept = await field(page).textContent();
    const files = await Promise.all(["offer.txt", "third.txt"].map(async name => await page.getByText(name).count() > 0));
    note({ fileDidNotArrive: true, restored: came, draftLater: later, kept, files });
    expect({ kept, files }, "the draft and its files when the chat is opened again").toEqual({ kept: later, files: [true, true] });
  } finally { await f.restore(); }
});

test("words the browser could not store are still in the field after Back", async ({ page, request }) => {
  const f = await twoChats(request);
  try {
    await observe(page);
    await open(page, f.first, f.company.id);
    await field(page).fill("Stored words");
    await page.waitForTimeout(1_000);
    await page.evaluate(() => { Storage.prototype.setItem = () => { throw new DOMException("full", "QuotaExceededError"); }; }); // in this page only
    const only = `Only on this page ${randomUUID()}`;
    await field(page).fill(only);
    await open(page, f.second, f.company.id);
    expect(await back(page, f.first)).toEqual({ restored: true, reasons: [] });
    await page.waitForTimeout(1_000);
    const kept = await field(page).textContent();
    note({ couldNotStore: true, only, kept });
    expect(kept).toBe(only);
  } finally { await f.restore(); }
});

test("a message that was cancelled in a later page is not sent by the older one after Back", async ({ page, request }) => {
  const f = await twoChats(request);
  try {
    const text = `Never to be sent ${randomUUID()}`, comments = new RegExp(`/api/issues/${f.first.issueId}/comments$`);
    let sent = 0;
    const isSend = (method: string, url: string) => method === "POST" && comments.test(new URL(url).pathname);
    page.on("request", request => { if (isSend(request.method(), request.url())) sent += 1; });
    await detour(page, f, {
      older: async () => {
        await page.route(comments, route => route.request().method() === "POST" ? route.abort("connectionfailed") : route.continue());
        await field(page).fill(text);
        await field(page).press("Enter");
        await expect(page.getByTestId("pending-send-notice").first()).toBeVisible({ timeout: 20_000 }); // This page tries again by itself.
      },
      later: async () => {
        const notice = page.getByTestId("pending-send-notice").first();
        await expect(notice).toBeVisible({ timeout: 20_000 });
        await notice.getByRole("button", { name: "Cancel" }).click();
        await expect(notice).toHaveCount(0);
        await page.unroute(comments);
        sent = 0;
      },
    });
    const came = await restored(page);
    await page.waitForTimeout(5_000);
    const stored = (await json(await request.get(`/api/issues/${f.first.issueId}/comments`)) as { body: string }[]).filter(comment => comment.body === text).length;
    const kept = await field(page).textContent();
    note({ cancelledLater: true, restored: came, sentAfterwards: sent, stored, kept });
    expect({ sentAfterwards: sent, stored, kept }).toEqual({ sentAfterwards: 0, stored: 0, kept: text });
  } finally { await f.restore(); }
});

test("a new task written later survives Back to a page in which that dialog was open", async ({ page, request }) => {
  const f = await twoChats(request);
  try {
    const dialog = page.getByRole("dialog"), words = () => dialog.locator('[contenteditable="true"],textarea').last();
    const openDialog = async () => {
      await page.getByRole("button", { name: "New task", exact: true }).first().click();
      await expect(words()).toBeVisible({ timeout: 20_000 });
    };
    const later = `A task written later ${randomUUID()}`;
    await detour(page, f, {
      older: async () => { await openDialog(); await words().fill("An older task"); await page.waitForTimeout(1_000); },
      later: async () => { await openDialog(); await expect(words()).toContainText("An older task"); await words().fill(later); await page.waitForTimeout(1_000); },
    });
    const came = await restored(page);
    if (await dialog.isVisible()) await words().pressSequentially("!"); // the older page's dialog is still open, and the person goes on in it
    await page.waitForTimeout(1_500);
    await page.goto(f.second.url);
    await expect(page.getByText(f.second.text, { exact: true }).first()).toBeVisible({ timeout: 30_000 });
    await openDialog();
    const kept = await words().textContent();
    note({ newTaskOpen: true, restored: came, later, kept });
    expect(kept, "the task when the dialog is opened again").toContain(later);
  } finally { await f.restore(); }
});

test("an answer chosen later is still chosen after Back to a page with the same question", async ({ page, request }) => {
  const f = await twoChats(request);
  try {
    const ask = "Who is the note for?";
    await json(await request.post(`/api/issues/${f.first.issueId}/interactions`, { data: { kind: "ask_user_questions", continuationPolicy: "wake_assignee",
      payload: { version: 1, questions: [{ id: "audience", prompt: ask, selectionMode: "single", required: true,
        options: [{ id: "garden", label: "Garden club" }, { id: "book", label: "Book club" }] }] } } }));
    const choice = page.getByRole("radio", { name: /Book club/ }).first();
    await detour(page, f, {
      older: async () => { await expect(choice).toBeVisible({ timeout: 20_000 }); await expect(choice).not.toBeChecked(); },
      later: async () => { await choice.click(); await expect(choice).toBeChecked(); await page.waitForTimeout(1_000); },
    });
    const came = await restored(page);
    await expect(choice).toBeVisible({ timeout: 20_000 });
    await page.waitForTimeout(1_000);
    const chosen = await choice.isChecked();
    note({ question: true, restored: came, chosen });
    expect(chosen, "the answer that was chosen later").toBe(true);
  } finally { await f.restore(); }
});
