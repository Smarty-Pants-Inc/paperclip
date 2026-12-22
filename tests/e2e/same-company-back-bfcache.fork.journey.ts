import { randomUUID } from "node:crypto";
import { expect, test, type APIRequestContext, type BrowserContext, type Page } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

// Playwright turns the browser's back/forward cache off; people have it on.
test.use({ launchOptions: { ignoreDefaultArgs: ["--disable-back-forward-cache"] } });
test.setTimeout(150_000);

type Observed = Window & { __posts: string[]; __received: string[]; __restores: number };

/**
 * Watch, without changing, what this page's channels send and what its own listeners receive, and whether it came
 * back from the cache. It opens no channel of its own: that alone would keep the page out of the cache.
 */
async function observe(page: Page) {
  await page.addInitScript(() => {
    const seen = window as unknown as Observed;
    seen.__posts = [];
    seen.__received = [];
    seen.__restores = 0;
    const post = BroadcastChannel.prototype.postMessage;
    BroadcastChannel.prototype.postMessage = function (message) {
      seen.__posts.push(this.name);
      return post.call(this, message);
    };
    const listen = BroadcastChannel.prototype.addEventListener;
    BroadcastChannel.prototype.addEventListener = function (this: BroadcastChannel, ...args: Parameters<typeof listen>) {
      if (args[0] === "message") listen.call(this, "message", (event) => {
        const message = (event as MessageEvent).data;
        if (message?.type === "result" && String(message.key).includes(":live-runs:")) seen.__received.push(JSON.stringify(message.data));
      });
      return listen.apply(this, args);
    } as typeof listen;
    window.addEventListener("pageshow", (event) => { if (event.persisted) seen.__restores += 1; });
  });
}

/** Two quiet agents, each with one message in its chat, and one agent whose run stays live until it is cancelled. */
async function twoChats(request: APIRequestContext) {
  const f = await setup(request);
  const agent = (name: string, script: string, wakeOnDemand: boolean) =>
    request.post(`/api/companies/${f.company.id}/agents`, { data: {
      name, adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", script], graceSec: 1 },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand } },
    } }).then(json);
  const chat = async (name: string) => {
    const { id } = await agent(name, "", false);
    const { id: issueId } = await json(await request.post(`/api/companies/${f.company.id}/chats/${id}`));
    const text = `Message for ${name} ${randomUUID()}`;
    await json(await request.post(`/api/issues/${issueId}/comments`, { data: { body: text, clientRequestId: randomUUID() } }));
    return { text, issueId, url: `/${f.company.issuePrefix}/chats/${id}` };
  };
  return { ...f, first: await chat("First"), second: await chat("Second"), worker: await agent("Worker", "setInterval(() => {}, 1000)", true) };
}

/** The page has joined the company's shared polling: it posts on that channel when it mounts. */
const posted = (page: Page, companyId: string) =>
  page.waitForFunction((id) => (window as unknown as Observed).__posts.some((name) => name.includes(id)), companyId);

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

/**
 * A tab that can hear of a run only from another tab: its own live socket opens but carries nothing.
 * `reads` collects its own live-runs reads.
 */
async function tabWithoutServerEvents(context: BrowserContext, companyId: string) {
  const tab = await context.newPage();
  const reads: string[] = [];
  await tab.routeWebSocket(/\/events\/ws/, () => {});
  tab.on("request", (sent) => {
    if (new URL(sent.url()).pathname === `/api/companies/${companyId}/live-runs`) reads.push(sent.url());
  });
  await observe(tab);
  return { tab, reads };
}

/** Start the worker's run, and expect the tab's shared polling to receive it with no live-runs read of its own. */
async function expectSharedRun(request: APIRequestContext, f: Awaited<ReturnType<typeof twoChats>>, { tab, reads }: { tab: Page; reads: string[] }) {
  const before = reads.length;
  await json(await request.post(`/api/companies/${f.company.id}/issues`, {
    data: { title: "Keep running", status: "todo", assigneeAgentId: f.worker.id },
  }));
  await tab.waitForFunction((agentId) => (window as unknown as Observed).__received.some((result) => result.includes(agentId)), f.worker.id, { timeout: 30_000 });
  expect(reads.length - before, "the tab's own live-runs reads").toBe(0);
}

test("two open tabs of one company share one live-runs read", async ({ page, context, request }) => {
  const f = await twoChats(request);
  try {
    await observe(page);
    await open(page, f.first, f.company.id);
    const other = await tabWithoutServerEvents(context, f.company.id);
    await other.tab.goto(`/${f.company.issuePrefix}/agents/all`);
    const live = other.tab.getByRole("main").locator(`a[href*="/runs/"]`, { hasText: "Live" });
    await expect(other.tab.getByRole("main").getByText("Worker", { exact: true }).first()).toBeVisible({ timeout: 30_000 });
    await posted(other.tab, f.company.id);
    await expect(live).toHaveCount(0);
    await expectSharedRun(request, f, other);
    await expect(live.first()).toBeVisible();
  } finally { await f.restore(); }
});

test("a tab restored by Back shares the other tab's live-runs read again", async ({ page, context, request }) => {
  const f = await twoChats(request);
  try {
    await observe(page);
    await open(page, f.second, f.company.id);
    const other = await tabWithoutServerEvents(context, f.company.id);
    await open(other.tab, f.first, f.company.id);
    await open(other.tab, f.second, f.company.id);
    expect(await back(other.tab, f.first)).toEqual({ restored: true, reasons: [] });
    await expectSharedRun(request, f, other);
  } finally { await f.restore(); }
});
