import { test, expect, type APIRequestContext, type Page } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

// The sidebar's pins and Recents list a chat only with an agent the instance operator marks as a principal's agent
// (experimental.principalAgentIds). The mark is instance-wide, so this spec runs on its own throwaway server (its own
// playwright config), never in the shared shards. The local board is the instance admin here and sets the mark.
// Every request that is held or stopped is the real one: nothing supplies a response or changes data.

test.setTimeout(240_000);

type Fixture = Awaited<ReturnType<typeof setup>>;

const setMark = async (request: APIRequestContext, ids: string[] | null) =>
  json(await request.patch("/api/instance/settings/experimental", { data: { principalAgentIds: ids } }));
const chatWith = async (request: APIRequestContext, f: Fixture, agentId: string) =>
  json(await request.post(`/api/companies/${f.company.id}/chats/${agentId}`));
const sidebar = (page: Page) => page.getByRole("navigation", { name: "Workspace navigation" });
const recents = (page: Page) => page.getByRole("region", { name: "Recents" });
const pins = (page: Page) => page.locator(".design-sidebar-pinned-row");
const rowFor = (scope: ReturnType<typeof recents>, name: string) => scope.getByRole("link", { name: new RegExp(`^${name}`) });

/** The person pins a chat from its Recents row, as they do. */
async function pinFromRecents(page: Page, name: string) {
  await rowFor(recents(page), name).hover();
  await page.getByRole("button", { name: `Pin ${name}`, exact: true }).click();
  await expect(pins(page).getByRole("button", { name: `Unpin ${name}`, exact: true })).toBeVisible();
}

/** Resolves when the page's live updates are subscribed: a change made before that is not announced to the page. */
const liveSubscribed = (page: Page) => new Promise<void>(done => page.on("websocket", socket => socket.on("framereceived", frame => {
  if (String(frame.payload).includes("live.subscribed")) done();
})));
const principalsRead = (url: URL) => url.pathname.endsWith("/principal-agents");
const settleFrames = (page: Page) => page.evaluate(() => new Promise(done => requestAnimationFrame(() => requestAnimationFrame(() => done(true)))));

test("pins and Recents show a marked agent's chat and not an unmarked agent's", async ({ page, request }) => {
  const f = await setup(request, { agentCount: 5 });
  const [own, pinnedMarked, pinnedUnmarked, recentMarked, recentUnmarked] = f.agents;
  try {
    for (const agent of [pinnedMarked, pinnedUnmarked, recentMarked, recentUnmarked]) await chatWith(request, f, agent.id);
    await page.goto(`/${f.company.issuePrefix}/issues`);
    await expect(rowFor(recents(page), recentUnmarked.name)).toBeVisible({ timeout: 45_000 });
    await expect(rowFor(recents(page), recentMarked.name)).toBeVisible();
    await pinFromRecents(page, pinnedMarked.name);
    await pinFromRecents(page, pinnedUnmarked.name);

    // The operator marks two of the four agents. The person's own main agent is not among them.
    await setMark(request, [pinnedMarked.id, recentMarked.id]);
    await page.reload();
    await expect(pins(page).getByRole("button", { name: `Unpin ${pinnedMarked.name}`, exact: true })).toBeVisible({ timeout: 45_000 });
    await expect(rowFor(recents(page), recentMarked.name)).toBeVisible();
    await expect(pins(page).getByRole("button", { name: `Unpin ${pinnedUnmarked.name}`, exact: true })).toHaveCount(0);
    await expect(rowFor(recents(page), recentUnmarked.name)).toHaveCount(0);
    await expect(rowFor(sidebar(page), pinnedUnmarked.name)).toHaveCount(0);
    // The person's own main agent keeps its row whatever the mark says: it does not come from the filtered roster.
    await expect(sidebar(page).getByRole("link", { name: new RegExp(`^${own.name}`) })).toBeVisible();
    // Nothing is deleted: the chats with the unmarked agents are still on the chats page.
    await page.goto(`/${f.company.issuePrefix}/chats`);
    for (const agent of [pinnedUnmarked, recentUnmarked]) {
      await expect(page.locator("main").getByRole("link", { name: `Open chat with ${agent.name}` })).toBeVisible({ timeout: 30_000 });
    }

    // The operator clears the mark: every chat is listed again, and the pin returns.
    await setMark(request, null);
    await page.goto(`/${f.company.issuePrefix}/issues`);
    await expect(pins(page).getByRole("button", { name: `Unpin ${pinnedUnmarked.name}`, exact: true })).toBeVisible({ timeout: 45_000 });
    await expect(rowFor(recents(page), recentUnmarked.name)).toBeVisible();
  } finally {
    await setMark(request, null).catch(() => undefined);
    await f.restore();
  }
});

test("a held or failed read of the mark never flashes an unmarked chat, and keeps the last good filter", async ({ page, request }) => {
  const f = await setup(request, { agentCount: 3 });
  const [, marked, unmarked] = f.agents;
  try {
    for (const agent of [marked, unmarked]) await chatWith(request, f, agent.id);
    await setMark(request, [marked.id]);

    // Count every frame that draws the unmarked agent's chat anywhere in the sidebar.
    await page.addInitScript((name) => {
      (window as unknown as { __unmarkedFrames: number }).__unmarkedFrames = 0;
      const frame = () => {
        const nav = document.querySelector('nav[aria-label="Workspace navigation"]') as HTMLElement | null;
        if (nav?.innerText.includes(name)) (window as unknown as { __unmarkedFrames: number }).__unmarkedFrames++;
        requestAnimationFrame(frame);
      };
      requestAnimationFrame(frame);
    }, unmarked.name);
    const framesWithUnmarked = () => page.evaluate(() => (window as unknown as { __unmarkedFrames: number }).__unmarkedFrames);

    let mode: "pass" | "hold" | "fail" = "hold";
    let reads = 0;
    let release: (() => void) | null = null;
    await page.route(url => principalsRead(url), async route => {
      reads += 1;
      if (mode === "hold") await new Promise<void>(done => { release = done; });
      if (mode === "fail") return route.abort("failed");
      return route.continue();
    });

    // The refresh in step 2 comes from the page's live updates: wait until they are subscribed.
    const live = new Promise<void>(done => page.on("websocket", socket => socket.on("framereceived", frame => {
      if (String(frame.payload).includes("live.subscribed")) done();
    })));

    // 1. The first read is held: no chat row is drawn at all while it is pending.
    await page.goto(`/${f.company.issuePrefix}/issues`);
    await expect(sidebar(page).getByText("Tasks", { exact: true }).first()).toBeVisible({ timeout: 45_000 });
    await expect.poll(() => reads, { timeout: 45_000 }).toBe(1);
    await settleFrames(page);
    await expect(rowFor(recents(page), marked.name)).toHaveCount(0);
    await expect(rowFor(recents(page), unmarked.name)).toHaveCount(0);
    mode = "pass";
    release!();
    await expect(rowFor(recents(page), marked.name)).toBeVisible({ timeout: 45_000 });
    await expect(rowFor(recents(page), unmarked.name)).toHaveCount(0);
    expect(await framesWithUnmarked()).toBe(0);

    // 2. After that good load a refresh is held, then stopped: the filter stays, and no error shows.
    await live;
    mode = "hold";
    await json(await request.post(`/api/companies/${f.company.id}/agents`, { data: {
      name: "Refresh trigger", adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", "process.exit(0)"], graceSec: 1 },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } },
    } }));
    await expect.poll(() => reads, { timeout: 45_000 }).toBe(2);
    await settleFrames(page);
    await expect(rowFor(recents(page), marked.name)).toBeVisible();
    await expect(rowFor(sidebar(page), unmarked.name)).toHaveCount(0);
    mode = "fail";
    const stopped = page.waitForEvent("requestfailed", { predicate: r => principalsRead(new URL(r.url())) });
    release!();
    await stopped;
    await settleFrames(page);
    await expect(rowFor(recents(page), marked.name)).toBeVisible();
    await expect(rowFor(sidebar(page), unmarked.name)).toHaveCount(0);
    await expect(sidebar(page).getByRole("alert")).toHaveCount(0);
    expect(await framesWithUnmarked()).toBe(0);

    // 3. A first read that fails: the usual rows come back with a Retry, and Retry applies the filter.
    mode = "fail";
    await page.reload();
    const retry = sidebar(page).getByRole("alert").getByRole("button", { name: "Retry", exact: true });
    await expect(retry).toBeVisible({ timeout: 120_000 });
    await expect(rowFor(recents(page), unmarked.name)).toBeVisible();
    mode = "pass";
    await retry.click();
    await expect(retry).toHaveCount(0, { timeout: 30_000 });
    await expect(rowFor(recents(page), marked.name)).toBeVisible();
    await expect(rowFor(recents(page), unmarked.name)).toHaveCount(0);
  } finally {
    await setMark(request, null).catch(() => undefined);
    await f.restore();
  }
});

test("an open sidebar's pins and Recents follow a change of the mark without a reload", async ({ page, request }) => {
  const f = await setup(request, { agentCount: 5 });
  const [, pinnedMarked, pinnedUnmarked, recentMarked, recentUnmarked] = f.agents;
  try {
    for (const agent of [pinnedMarked, pinnedUnmarked, recentMarked, recentUnmarked]) await chatWith(request, f, agent.id);
    const live = liveSubscribed(page);
    await page.goto(`/${f.company.issuePrefix}/issues`);
    await expect(rowFor(recents(page), recentUnmarked.name)).toBeVisible({ timeout: 45_000 });
    await pinFromRecents(page, pinnedMarked.name);
    await pinFromRecents(page, pinnedUnmarked.name);
    await live;
    const unpin = (agent: { name: string }) => pins(page).getByRole("button", { name: `Unpin ${agent.name}`, exact: true });
    const everyChatShown = async () => {
      await expect(unpin(pinnedMarked)).toBeVisible({ timeout: 30_000 });
      await expect(unpin(pinnedUnmarked)).toBeVisible({ timeout: 30_000 });
      await expect(rowFor(recents(page), recentMarked.name)).toBeVisible();
      await expect(rowFor(recents(page), recentUnmarked.name)).toBeVisible();
    };
    await everyChatShown();

    // From here on the page is never reloaded: it follows the settings event the operator's change makes.
    await setMark(request, [pinnedMarked.id, recentMarked.id]);
    await expect(unpin(pinnedUnmarked)).toHaveCount(0, { timeout: 30_000 });
    await expect(rowFor(recents(page), recentUnmarked.name)).toHaveCount(0);
    await expect(unpin(pinnedMarked)).toBeVisible();
    await expect(rowFor(recents(page), recentMarked.name)).toBeVisible();

    // An empty mark leaves every chat with another agent out.
    await setMark(request, []);
    await expect(unpin(pinnedMarked)).toHaveCount(0, { timeout: 30_000 });
    await expect(rowFor(recents(page), recentMarked.name)).toHaveCount(0);

    // Clearing the mark brings every chat back.
    await setMark(request, null);
    await everyChatShown();
  } finally {
    await setMark(request, null).catch(() => undefined);
    await f.restore();
  }
});

test("a second change of the mark while the first read is in flight is not lost", async ({ page, request }) => {
  const f = await setup(request, { agentCount: 3 });
  const [, marked, unmarked] = f.agents;
  try {
    for (const agent of [marked, unmarked]) await chatWith(request, f, agent.id);
    // The live refresh also reads the list of other people's main agents. An unrelated agent change can
    // trigger that read too, so take the baseline when the settings event reaches the page.
    const listReads = { count: 0 };
    page.on("request", r => { if (new URL(r.url()).pathname.endsWith("/primary-agents")) listReads.count += 1; });
    const settings = { frames: 0, readsAtFrame: 0 };
    page.on("websocket", socket => socket.on("framereceived", frame => {
      if (!String(frame.payload).includes("instance.settings.experimental_updated")) return;
      settings.frames += 1;
      settings.readsAtFrame = listReads.count;
    }));
    const live = liveSubscribed(page);
    await page.goto(`/${f.company.issuePrefix}/issues`);
    await expect(rowFor(recents(page), marked.name)).toBeVisible({ timeout: 45_000 });
    await expect(rowFor(recents(page), unmarked.name)).toBeVisible();
    await pinFromRecents(page, marked.name);
    await live;
    const unpin = pins(page).getByRole("button", { name: `Unpin ${marked.name}`, exact: true });

    // Fetch the real answer before changing the mark again, but hold it back from the page.
    type Route = import("@playwright/test").Route;
    let hold!: (route: Route) => void;
    const firstRead = new Promise<Route>(resolve => { hold = resolve; });
    await page.route(principalsRead, hold, { times: 1 });
    await setMark(request, [marked.id]);
    const route = await firstRead;
    const answer = await route.fetch();
    expect(await json(answer)).toEqual({ agentIds: [marked.id] });

    // Hold the stale answer through the second settings event and the list read that follows it.
    const framesBefore = settings.frames;
    await setMark(request, []);
    await expect.poll(() => settings.frames, { timeout: 30_000 }).toBeGreaterThan(framesBefore);
    await expect.poll(() => listReads.count, { timeout: 30_000 }).toBeGreaterThan(settings.readsAtFrame);
    // Listen for the next GET as soon as the stale response reaches the page, before reading its body.
    const stale = page.waitForResponse(r => r.request() === route.request());
    const reread = stale.then(response => page.waitForRequest(
      r => r.method() === "GET" && r.url() === response.url(), { timeout: 30_000 },
    ));
    await route.fulfill({ response: answer });
    expect(await (await stale).json()).toEqual({ agentIds: [marked.id] });
    const fresh = await (await reread).response();
    expect(fresh?.ok()).toBe(true);
    expect(await fresh?.json()).toEqual({ agentIds: [] });
    await expect(unpin).toHaveCount(0, { timeout: 10_000 });
    await expect(rowFor(recents(page), marked.name)).toHaveCount(0);
    await expect(rowFor(recents(page), unmarked.name)).toHaveCount(0);
  } finally {
    await setMark(request, null).catch(() => undefined);
    await f.restore();
  }
});

test("a refresh that answers with an error keeps the filter and shows no alert", async ({ page, request }) => {
  const f = await setup(request, { agentCount: 3 });
  const [, marked, unmarked] = f.agents;
  try {
    for (const agent of [marked, unmarked]) await chatWith(request, f, agent.id);
    await setMark(request, [marked.id]);
    let failing = false;
    await page.route(url => principalsRead(url), async route => {
      if (!failing) return route.continue();
      // A refusal is not a transient failure: the page does not retry it, and reports it as an error.
      return route.fulfill({ status: 403, contentType: "application/json", body: JSON.stringify({ error: "The list could not be read." }) });
    });
    const live = liveSubscribed(page);
    await page.goto(`/${f.company.issuePrefix}/issues`);
    await expect(rowFor(recents(page), marked.name)).toBeVisible({ timeout: 45_000 });
    await expect(rowFor(recents(page), unmarked.name)).toHaveCount(0);
    await live;

    // After the good read, the next one is refused. The cached filter is still the right one.
    failing = true;
    const refused = page.waitForResponse(r => principalsRead(new URL(r.url())) && r.status() === 403, { timeout: 30_000 });
    await setMark(request, [marked.id]);
    await refused;
    await settleFrames(page);
    await expect(rowFor(recents(page), marked.name)).toBeVisible();
    await expect(rowFor(sidebar(page), unmarked.name)).toHaveCount(0);
    await expect(sidebar(page).getByRole("alert")).toHaveCount(0);
    await expect(sidebar(page).getByRole("button", { name: "Retry", exact: true })).toHaveCount(0);
  } finally {
    await setMark(request, null).catch(() => undefined);
    await f.restore();
  }
});
