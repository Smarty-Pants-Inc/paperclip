import { readFileSync } from "node:fs";
import { createServer, type Server } from "node:http";
import { expect, test, type APIRequestContext, type APIResponse, type Locator, type Page, type Response } from "@playwright/test";
import { listenOnFetchAllowedPort } from "./fetch-allowed-port";

// Opening a chat fetches neither the catalog of all connectable apps nor connection setup. Both arrive when a person opens
// setup, and until then the setup window already shows the requested app's name and Cancel, where they stay.

// A service worker would answer some script requests before this file sees them.
test.use({ serviceWorkers: "block" });

// One sentence that only the app catalog holds, and one that only connection setup holds, so that a file is recognized by
// what is in it and not by its name.
const CATALOG_TEXT: string = JSON.parse(readFileSync(new URL("../../packages/shared/src/app-definitions/railway.json", import.meta.url), "utf8"))
  .description;
const SETUP_TEXT = "This saved draft does not match the requested provider.";

async function json<T = Record<string, unknown>>(response: APIResponse): Promise<T> {
  expect(response.ok(), `${response.url()} failed ${response.status()}: ${await response.text()}`).toBe(true);
  return await response.json() as T;
}

/** What the scripted agent does in its run. The card, the routes behind it and the page are the real ones. */
function agentScript(ask: { service: string } | { question: string } | null) {
  if (!ask) return "process.exit(0)";
  return `
const env = process.env, ask = ${JSON.stringify(ask)};
const post = async (url, token, body) => {
  const response = await fetch(url, { method: "POST", headers: { authorization: "Bearer " + token, "content-type": "application/json", "x-paperclip-run-id": env.PAPERCLIP_RUN_ID }, body: JSON.stringify(body) });
  if (!response.ok) throw new Error(response.status + ": " + await response.text());
  return response.json();
};
if (ask.service) {
  const result = await post(env.PAPERCLIP_RUNTIME_TOOLS_CONNECTION_REQUEST_URL, env.PAPERCLIP_RUNTIME_TOOLS_TOKEN, { service: ask.service });
  if (result.state !== "needs_user_action") throw new Error("no card: " + JSON.stringify(result));
} else {
  const run = await (await fetch(env.PAPERCLIP_API_URL + "/api/heartbeat-runs/" + env.PAPERCLIP_RUN_ID, { headers: { authorization: "Bearer " + env.PAPERCLIP_API_KEY } })).json();
  await post(env.PAPERCLIP_API_URL + "/api/issues/" + run.contextSnapshot.issueId + "/interactions", env.PAPERCLIP_API_KEY, {
    kind: "ask_user_questions", continuationPolicy: "wake_assignee", idempotencyKey: "color",
    payload: { version: 1, questions: [{ id: "color", prompt: ask.question, selectionMode: "single", required: true,
      options: [{ id: "red", label: "Red" }, { id: "blue", label: "Blue" }] }] },
  });
}`;
}

async function company(request: APIRequestContext) {
  const row = await json<{ id: string; issuePrefix: string }>(await request.post("/api/companies", { data: { name: "Setup on open" } }));
  return { id: row.id, prefix: row.issuePrefix };
}

async function agent(request: APIRequestContext, companyId: string, name: string, script: string) {
  return (await json<{ id: string }>(await request.post(`/api/companies/${companyId}/agents`, { data: {
    name, role: "qa", adapterType: "process", adapterConfig: { command: process.execPath, args: ["--input-type=module", "-e", script] },
  } }))).id;
}

/** A conversation whose agent has run once and left the card it was told to leave. */
async function conversation(request: APIRequestContext, ask: Parameters<typeof agentScript>[0], within?: Awaited<ReturnType<typeof company>>) {
  const home = within ?? await company(request);
  const agentId = await agent(request, home.id, "Setup requester", agentScript(ask));
  const issue = await json<{ id: string; identifier: string }>(await request.post(`/api/companies/${home.id}/issues`, {
    data: { title: "Prepare the weekly report", description: "Collect the numbers and write them down.", status: "in_progress", assigneeAgentId: agentId },
  }));
  await expect.poll(async () => {
    const runs = await json<Array<{ status: string }>>(await request.get(`/api/companies/${home.id}/heartbeat-runs?agentId=${agentId}&limit=10`));
    return runs.map((run) => run.status);
  }, { timeout: 45_000 }).toContain("succeeded");
  await json(await request.post(`/api/issues/${issue.id}/comments`, { data: { body: "The newest message in this conversation." } }));
  return { url: `/${home.prefix}/issues/${issue.identifier}`, issueId: issue.id };
}

/** Every script the page fetches, with its text. */
function watchScripts(page: Page) {
  const texts: Array<Promise<{ url: string; text: string }>> = [];
  let open = 0;
  const isScript = (url: string) => /\/assets\/[^/]+\.js/.test(url);
  page.on("request", (sent) => { if (isScript(sent.url())) open += 1; });
  const settled = (url: string) => { if (isScript(url)) open -= 1; };
  page.on("requestfinished", (sent) => settled(sent.url()));
  page.on("requestfailed", (sent) => settled(sent.url()));
  page.on("response", (response: Response) => {
    if (isScript(response.url()) && response.ok()) texts.push(response.text().then((text) => ({ url: response.url(), text }), () => ({ url: response.url(), text: "" })));
  });
  return {
    async withText(needle: string) {
      return (await Promise.all(texts)).filter(({ text }) => text.includes(needle)).map(({ url }) => new URL(url).pathname);
    },
    async count() { return (await Promise.all(texts)).length; },
    open: () => open,
  };
}

const card = (page: Page) => page.getByTestId("connection-intent-focus-target");
const connect = (page: Page) => card(page).getByRole("button", { name: /^(Connect|Connect \/ Use existing|Connect \S+)$/ }).first();

/** Hold a request until it is released, and tell when it was made. */
async function hold(page: Page, url: RegExp | string) {
  let release!: () => void, asked!: () => void;
  const released = new Promise<void>((resolve) => { release = resolve; });
  const requested = new Promise<void>((resolve) => { asked = resolve; });
  await page.route(url, async (route) => { asked(); await released; await route.continue(); });
  return { release, requested };
}

type Place = { title: string | null; headerBox: number[] | null; titleBox: number[] | null; cancelBox: number[] | null; logoBox: number[] | null };

/** Note, frame by frame, each different place of the open window's header, name, mark and Cancel, from the first one that stands still. */
async function watchPlaces(page: Page) {
  await page.evaluate(() => {
    const places: Place[] = [];
    (window as unknown as { places: Place[] }).places = places;
    const box = (element: Element | null | undefined) => {
      if (!element) return null;
      const { x, y, width, height } = element.getBoundingClientRect();
      return [x, y, width, height].map((value) => Math.round(value * 10) / 10);
    };
    const look = () => {
      const dialog = document.querySelector('[role="dialog"][data-state="open"]');
      if (dialog && dialog.getAnimations().every((animation) => animation.playState === "finished")) {
        const title = dialog.querySelector("h1"), cancels = [...dialog.querySelectorAll("button")].filter((button) => button.textContent?.trim() === "Cancel");
        const place: Place = { title: title?.textContent ?? null, headerBox: box(title?.closest(".mb-6")), titleBox: box(title), cancelBox: cancels.length === 1 ? box(cancels[0]) : null,
          logoBox: box(title?.parentElement?.previousElementSibling) };
        if (JSON.stringify(places.at(-1)) !== JSON.stringify(place)) places.push(place);
      }
      requestAnimationFrame(look);
    };
    requestAnimationFrame(look);
  });
  return () => page.evaluate(() => (window as unknown as { places: Place[] }).places);
}

for (const [name, ask, shown] of [
  ["an ordinary chat", null, null],
  ["a chat with a plain question", { question: "Which color should the cover have?" }, "Which color should the cover have?"],
  ["a chat with a GitHub card", { service: "github" }, "GitHub"],
  ["a chat with a Notion card", { service: "notion" }, "Notion"],
  ["a chat with a Slack card", { service: "slack" }, "Slack"],
  ["a chat with a Railway card", { service: "railway" }, "Railway"],
  ["a chat with an AgentMail card", { service: "agentmail" }, "AgentMail"],
] as const) {
  test(`${name} opens without the app catalog and connection setup`, async ({ page, request }) => {
    test.setTimeout(120_000);
    const { url } = await conversation(request, ask);
    const scripts = watchScripts(page);
    await page.goto(url);
    await expect(page.getByText("The newest message in this conversation.")).toBeVisible({ timeout: 30_000 });
    if (shown) await expect(page.getByText(shown).first()).toBeVisible({ timeout: 30_000 });
    // Every open also loads the session replay check, a moment after the page itself.
    await expect.poll(() => scripts.withText("replayWorkContentEnabled")).not.toEqual([]);
    await page.waitForLoadState("load");
    await expect.poll(() => scripts.open()).toBe(0);

    expect(await scripts.withText(CATALOG_TEXT), "files with the app catalog before any click").toEqual([]);
    expect(await scripts.withText(SETUP_TEXT), "files with connection setup before any click").toEqual([]);

    if (ask && "service" in ask && ask.service !== "agentmail") {
      await connect(page).click();
      await expect.poll(() => scripts.withText(CATALOG_TEXT), "setup brings the catalog").not.toEqual([]);
      await expect.poll(() => scripts.withText(SETUP_TEXT)).not.toEqual([]);
    }
  });
}

for (const { service, name, ready } of [
  { service: "notion", name: "Notion", ready: "Connect Notion to Paperclip" },
  { service: "slack", name: "Slack", ready: "Slack needs its own OAuth app" },
  { service: "railway", name: "Railway", ready: "Connect Railway to Paperclip" },
]) {
  test(`${name}'s name and Cancel stay in place while each part of setup arrives`, async ({ page, request }) => {
    test.setTimeout(180_000);
    const { url } = await conversation(request, { service });
    const scripts = watchScripts(page);
    for (const viewport of [{ width: 1280, height: 844 }, { width: 390, height: 844 }]) {
      for (const legacy of ["true", "false"]) {
        await page.setViewportSize(viewport);
        await page.addInitScript((value) => localStorage.setItem("paperclip.legacy-ui", value), legacy);
        const options = await hold(page, /\/api\/connection-intents\/[^/]+\/setup-options/);
        const gallery = await hold(page, /\/api\/companies\/[^/]+\/tools\/gallery/);
        await page.goto(url);
        await expect(connect(page)).toBeVisible({ timeout: 30_000 });
        await options.requested;
        await page.evaluate(() => document.fonts.ready);
        await page.waitForLoadState("load");
        await expect.poll(() => scripts.open()).toBe(0);
        // Every script from here on belongs to setup.
        const code = await hold(page, /\/assets\/[^/]+\.js/);
        const places = await watchPlaces(page);

        await connect(page).click();
        const dialog = page.getByRole("dialog");
        await expect(dialog.getByRole("heading", { level: 1, name: `Connect ${name}`, exact: true })).toBeVisible();
        await expect(dialog.getByText("Loading connection options…")).toBeVisible();
        await expect.poll(async () => (await places()).length).toBeGreaterThan(0);
        options.release();
        await code.requested;
        await expect(dialog.getByText("Loading connection setup…")).toBeVisible();
        code.release();
        await gallery.requested;
        await expect(dialog.getByText("Loading connection setup…")).toHaveCount(0);
        gallery.release();
        await expect(dialog.getByText(ready, { exact: true })).toBeVisible({ timeout: 30_000 });
        await page.evaluate(() => new Promise<void>((resolve) => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));

        const seen = await places();
        const at = `${viewport.width}px, ${legacy === "true" ? "classic" : "refreshed"} look: ${JSON.stringify(seen)}`;
        expect(seen, at).toHaveLength(1);
        expect(seen[0], at).toMatchObject({ title: `Connect ${name}`, titleBox: expect.any(Array), cancelBox: expect.any(Array) });

        // Cancel is the request's own from the first frame on.
        await dialog.getByRole("button", { name: "Cancel", exact: true }).click();
        await expect(dialog).toHaveCount(0);
        await page.unrouteAll({ behavior: "ignoreErrors" });
      }
    }
  });
}

/** Two saved accounts of one service that the asking agent can't use yet, so that setup first offers them. */
async function savedAccounts(request: APIRequestContext, companyId: string, service: string, link: string) {
  const holder = await agent(request, companyId, "Account holder", agentScript(null));
  for (const label of ["Design team", "Sales team"]) {
    const { connectionId } = await json<{ connectionId: string }>(await request.post(`/api/companies/${companyId}/tools/apps/connect`, { data: { link, name: label } }));
    const catalog = await json<{ catalog: Array<{ id: string }> }>(await request.get(`/api/tool-connections/${connectionId}/catalog`));
    await json(await request.post(`/api/companies/${companyId}/tools/apps/${connectionId}/finish`, { data: {
      enabledCatalogEntryIds: catalog.catalog.map(({ id }) => id), askFirstCatalogEntryIds: [], access: { agentIds: [holder] },
    } }));
    const saved = await json<{ config: Record<string, unknown> }>(await request.get(`/api/tool-connections/${connectionId}`));
    await json(await request.patch(`/api/tool-connections/${connectionId}`, { data: { config: { ...saved.config, url: link, sourceTemplateKey: service } } }));
  }
}

async function fakeServer() {
  const server: Server = createServer(async (incoming, outgoing) => {
    const chunks: Buffer[] = [];
    for await (const chunk of incoming) chunks.push(chunk as Buffer);
    const { id = null, method } = JSON.parse(Buffer.concat(chunks).toString("utf8") || "{}") as { id?: string | number | null; method?: string };
    outgoing.writeHead(200, { "Content-Type": "application/json" });
    outgoing.end(JSON.stringify({ jsonrpc: "2.0", id, result: method === "tools/list" ? { tools: [
      { name: "list_files", title: "List files", description: "Reads made-up files.", inputSchema: { type: "object", properties: {}, additionalProperties: false } },
    ] } : {} }));
  });
  const port = await listenOnFetchAllowedPort(server);
  return { url: `http://127.0.0.1:${port}/`, close: () => new Promise<void>((resolve) => server.close(() => resolve())) };
}

test("with saved accounts to choose from, the name and Cancel stay where they were", async ({ page, request }) => {
  test.setTimeout(120_000);
  const server = await fakeServer();
  try {
    const home = await company(request);
    await savedAccounts(request, home.id, "dropbox", server.url);
    const { url } = await conversation(request, { service: "dropbox" }, home);
    for (const viewport of [{ width: 1280, height: 844 }, { width: 390, height: 844 }]) {
      await page.setViewportSize(viewport);
      const options = await hold(page, /\/api\/connection-intents\/[^/]+\/setup-options/);
      await page.goto(url);
      await expect(connect(page)).toBeVisible({ timeout: 30_000 });
      const places = await watchPlaces(page);
      await connect(page).click();
      const dialog = page.getByRole("dialog");
      await expect(dialog.getByText("Loading connection options…")).toBeVisible();
      await expect.poll(async () => (await places()).length).toBeGreaterThan(0);
      options.release();
      await expect(dialog.getByRole("button", { name: "Design team" })).toBeVisible({ timeout: 30_000 });
      await dialog.getByRole("button", { name: "Connect new", exact: true }).click();
      await expect(dialog.getByText("Your Dropbox key", { exact: true })).toBeVisible({ timeout: 30_000 });
      await page.evaluate(() => new Promise<void>((resolve) => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
      const seen = await places();
      expect(seen, JSON.stringify(seen)).toHaveLength(1);
      expect(seen[0], JSON.stringify(seen)).toMatchObject({ title: "Connect Dropbox", cancelBox: expect.any(Array) });
      await page.unrouteAll({ behavior: "ignoreErrors" });
    }
  } finally {
    await server.close();
  }
});

test("while a saved account is being given to the agent, Cancel waits too", async ({ page, request }) => {
  test.setTimeout(120_000);
  const server = await fakeServer();
  try {
    const home = await company(request);
    await savedAccounts(request, home.id, "zapier", server.url);
    const { url } = await conversation(request, { service: "zapier" }, home);
    await page.goto(url);
    await connect(page).click({ timeout: 30_000 });
    const dialog = page.getByRole("dialog");
    const account = dialog.getByRole("button", { name: "Design team" });
    const cancel = dialog.getByRole("button", { name: "Cancel", exact: true });
    const connectNew = dialog.getByRole("button", { name: "Connect new", exact: true });
    await expect(account).toBeEnabled({ timeout: 30_000 });
    await expect(cancel).toBeEnabled();

    // The first try is lost on the way: Cancel works again, and so does the choice.
    const complete = /\/api\/connection-intents\/[^/]+\/complete/;
    let lose!: () => void;
    const lost = new Promise<void>((resolve) => { lose = resolve; });
    await page.route(complete, async (route) => { await lost; await route.abort(); });
    await Promise.all([page.waitForRequest(complete), account.click()]);
    for (const button of [account, connectNew, cancel]) await expect(button).toBeDisabled();
    lose();
    await expect(dialog.getByRole("alert")).toBeVisible();
    for (const button of [account, connectNew, cancel]) await expect(button).toBeEnabled();
    await page.unrouteAll({ behavior: "ignoreErrors" });

    const granted = await hold(page, complete);
    await account.click();
    await granted.requested;
    for (const button of [account, connectNew, cancel]) await expect(button).toBeDisabled();
    const answer = page.waitForResponse(complete);
    granted.release();
    expect((await answer).ok()).toBe(true);
    await expect(dialog).toHaveCount(0);
  } finally {
    await server.close();
  }
});

test("setup that can't be loaded says so, and offers Close and Reload page", async ({ page, request, context }) => {
  test.setTimeout(120_000);
  const { url } = await conversation(request, { service: "notion" });
  await page.goto(url);
  await expect(connect(page)).toBeEnabled({ timeout: 30_000 });
  await page.waitForLoadState("load");
  const dialog: Locator = page.getByRole("dialog");
  const failure = dialog.getByRole("alert").filter({ hasText: "Couldn’t load connection setup" });

  await context.setOffline(true);
  await connect(page).click();
  await expect(failure).toBeVisible();
  await expect(dialog.getByRole("heading", { level: 1, name: "Connect Notion", exact: true })).toBeVisible();
  await failure.getByRole("button", { name: "Close", exact: true }).click();
  await expect(dialog).toHaveCount(0);
  await expect(card(page)).toBeFocused();

  await connect(page).click();
  await expect(failure).toBeVisible();
  await context.setOffline(false);
  await Promise.all([page.waitForEvent("load"), failure.getByRole("button", { name: "Reload page", exact: true }).click()]);
  await connect(page).click();
  await expect(dialog.getByText("Connect Notion to Paperclip", { exact: true })).toBeVisible({ timeout: 30_000 });
});
