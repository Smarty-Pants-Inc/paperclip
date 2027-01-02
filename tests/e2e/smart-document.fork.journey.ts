import { execFileSync, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, readFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { test as base, devices, expect, type APIRequestContext, type BrowserContext, type BrowserContextOptions, type Locator, type Page } from "@playwright/test";

// A living document as people use it, on a computer and on a phone. Smarts need people who sign in, and the shared
// local_trusted server has none. So these journeys start the same built UI and server launcher with a private database.
// Each journey makes a task and a document of its own. Everybody in here is made up.

type Account = { name: string; email: string; password: string; session: Awaited<ReturnType<APIRequestContext["storageState"]>> };
type World = { origin: string; databaseUrl: string; endSmartsProcess: () => void; company: { id: string; issuePrefix: string }; scout: string; ada: Account; ben: Account; vera: Account; api: APIRequestContext };
type Smart = { id: string; key: string; title: string; task: { id: string; identifier: string }; url: string };
type Tab = Page & {
  /** While it is cut, nothing of a document gets to the server or back. */
  cut: (on: boolean) => Promise<void>;
  /** What the page has sent over the live connection, by kind, and what it has got. */
  sent: string[];
  got: string[];
  /** Keeps this kind of message back from here on, on its way to the server. The returned function lets them go. */
  hold: (kind: string) => () => void;
  /** From here on, the page never hears that an edit of this name was saved. */
  loseAnswerTo: (name: string) => void;
};

/**
 * The agent of the tasks that have one: a program without a model. It answers each comment that has a question mark and no
 * answer of its own. If the comment says so, it comments on words itself.
 */
const AGENT = `
const api = process.env.PAPERCLIP_API_URL.replace(/\\/api\\/?$/, "") + "/api/", headers = { authorization: "Bearer " + process.env.PAPERCLIP_API_KEY, "content-type": "application/json", "x-paperclip-run-id": process.env.PAPERCLIP_RUN_ID };
const get = async (route) => (await fetch(api + route, { headers })).json();
const post = async (route, body, method = "POST") => { const answer = await fetch(api + route, { method, headers, body: JSON.stringify(body) }); if (!answer.ok) throw new Error(await answer.text()); };
const me = await get("agents/me");
for (const task of await get("companies/" + me.companyId + "/issues?assigneeAgentId=" + me.id))
  for (const doc of await get("issues/" + task.id + "/documents")) {
    const at = "issues/" + task.id + "/documents/" + doc.key + "/annotations";
    for (const t of await get(at + "?includeComments=true")) {
      if (!t.comments.some((c) => (c.reactions ?? []).some((r) => r.reaction === "question")) || t.comments.some((c) => c.authorAgentId === me.id)) continue;
      await post(at + "/" + t.id + "/comments", { body: "I have read “" + t.selectedText + "”." });
      const words = t.comments[0].body.match(/^Comment on “(.*)” yourself/)?.[1], from = doc.body.indexOf(words), to = from + (words ?? "").length;
      if (words) await post(at, { baseRevisionId: doc.latestRevisionId, baseRevisionNumber: doc.latestRevisionNumber, body: "Which kind?", selector: { quote: { exact: words, prefix: "", suffix: "" }, position: { normalizedStart: from, normalizedEnd: to, markdownStart: from, markdownEnd: to } } });
      // It leaves the task as it was. Else Paperclip starts it again to say what comes next, and the next question waits for that.
      await post("issues/" + task.id, { status: "backlog", comment: "Answered in the document." }, "PATCH");
    }
  }
`;

async function startServer() {
  const socket = createServer().listen(0, "127.0.0.1");
  await once(socket, "listening");
  const address = socket.address();
  socket.close();
  await once(socket, "close");
  if (!address || typeof address === "string") throw new Error("Expected a loopback port");
  const origin = `http://127.0.0.1:${address.port}`;
  const home = await mkdtemp(path.join(tmpdir(), "smart-document-"));
  const config = path.join(home, "config.json");
  const server = spawn(process.execPath, ["--import", path.resolve("cli/node_modules/tsx/dist/loader.mjs"), "tests/e2e/start-e2e-server.ts"], {
    stdio: "ignore",
    env: {
      ...process.env, NODE_ENV: "test", PORT: String(address.port), PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: config,
      PAPERCLIP_API_URL: origin, PAPERCLIP_BIND: "loopback", PAPERCLIP_DEPLOYMENT_MODE: "authenticated",
      PAPERCLIP_DEPLOYMENT_EXPOSURE: "private", PAPERCLIP_E2E_BUILD_UI: "0", PAPERCLIP_OPEN_ON_LISTEN: "false",
      PAPERCLIP_UI_DEV_MIDDLEWARE: "false", BETTER_AUTH_SECRET: randomUUID(), PAPERCLIP_AGENT_JWT_SECRET: randomUUID(),
    },
  });
  const exited = once(server, "exit");
  await expect.poll(async () => {
    if (server.exitCode !== null) throw new Error(`The server exited: ${server.exitCode}`);
    const answer = await fetch(`${origin}/api/health`).catch(() => null);
    return answer?.ok && (await answer.json()).deploymentMode;
  }, { timeout: 120_000 }).toBe("authenticated");
  const databaseUrl = JSON.parse(await readFile(config, "utf8")).database.connectionString as string;
  return { origin, databaseUrl, endSmartsProcess: () => {
    // Its own process, a child of the server's. It ends without a warning, as in a crash.
    const children = execFileSync("ps", ["-A", "-o", "pid=,ppid=,args="], { encoding: "utf8" }).split("\n").map(line => line.trim().split(/\s+/));
    const found = children.filter(([, parent, ...args]) => parent === String(server.pid) && args.join(" ").includes("/smarts/service/main."));
    expect(found, "the documents' process").toHaveLength(1);
    process.kill(Number(found[0]![0]), "SIGKILL");
  }, stop: async () => {
    server.kill("SIGTERM");
    await exited; // Its folder, with its logs, is kept.
  } };
}

async function ask(request: APIRequestContext, origin: string, method: string, route: string, data?: object) {
  const answer = await request.fetch(`${origin}/api/${route}`, { method, headers: { Origin: origin }, data });
  expect(answer.ok(), `${method} ${route.replace(/[0-9a-f-]{36}/g, "…")}: ${answer.status()}`).toBe(true);
  return answer.json();
}

const switchSmarts = async (world: World, on: boolean) => {
  await ask(world.api, world.origin, "PATCH", "instance/settings/experimental", { enableSmarts: on });
  await smartsAre(world, on ? "ready" : "off");
};
const smartsAre = (world: World, state: string) =>
  expect.poll(async () => (await (await world.api.get(`${world.origin}/api/health`)).json()).smarts, { timeout: 45_000 }).toBe(state);

const test = base.extend<{ open: (who: Account | null, options?: BrowserContextOptions) => Promise<Tab>; smart: Smart }, { world: World }>({
  world: [async ({ playwright }, use) => {
    const { origin, databaseUrl, endSmartsProcess, stop } = await startServer();
    try {
      const people: APIRequestContext[] = [];
      const signUp = async (name: string): Promise<[Account, APIRequestContext]> => {
        const request = await playwright.request.newContext();
        people.push(request);
        const account = { name, email: `${randomUUID()}@example.invalid`, password: randomUUID() };
        await ask(request, origin, "POST", "auth/sign-up/email", account);
        return [{ ...account, session: await request.storageState() }, request];
      };
      const [ada, api] = await signUp("Ada Example");
      await ask(api, origin, "POST", "bootstrap/claim", {});
      const company = await ask(api, origin, "POST", "companies", { name: "Made-up company" });
      const join = async (name: string, humanRole: string) => {
        const [account, request] = await signUp(name);
        const { token } = await ask(api, origin, "POST", `companies/${company.id}/invites`, { allowedJoinTypes: "human", humanRole });
        const joined = await ask(request, origin, "POST", `invites/${token}/accept`, { requestType: "human" });
        if (joined.status === "pending_approval") await ask(api, origin, "POST", `companies/${company.id}/join-requests/${joined.id}/approve`, {});
        return account;
      };
      const { id: scout } = await ask(api, origin, "POST", `companies/${company.id}/agents`, {
        name: "Scout", adapterType: "process", adapterConfig: { command: process.execPath, args: ["--input-type=module", "-e", AGENT] }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
      });
      const world: World = { origin, databaseUrl, endSmartsProcess, company, scout, ada, ben: await join("Ben Example", "operator"), vera: await join("Vera Example", "viewer"), api };
      await switchSmarts(world, true);
      await use(world);
      for (const request of people) await request.dispose();
    } finally {
      await stop();
    }
  }, { scope: "worker", timeout: 240_000 }],

  /** A browser of its own, with somebody signed in or nobody. `FILM_SMARTS=1` films each of them. */
  open: async ({ browser }, use, info) => {
    const contexts: BrowserContext[] = [];
    await use(async (who, options = {}) => {
      const viewport = options.viewport ?? { width: 1440, height: 900 };
      const context = await browser.newContext({ serviceWorkers: "block", ...options, viewport, storageState: who?.session, recordVideo: process.env.FILM_SMARTS ? { dir: info.outputPath(who?.name.split(" ")[0] ?? "nobody"), size: viewport } : undefined });
      contexts.push(context);
      return openTab(context);
    });
    for (const context of contexts) await context.close();
  },

  smart: async ({ world }, use) => use(await makeSmart(world)),
});

/** A document in a task of its own. */
async function makeSmart(world: World, agent?: string): Promise<Smart> {
  const title = "Launch week";
  const task = await ask(world.api, world.origin, "POST", `companies/${world.company.id}/issues`, { title: `Plan ${randomUUID().slice(0, 8)}`, status: "backlog", assigneeAgentId: agent });
  const made = await ask(world.api, world.origin, "POST", `issues/${task.id}/smarts`, { title });
  return { id: made.id, key: made.key, title, task, url: `${world.origin}/${world.company.issuePrefix}/issues/${task.identifier}` };
}

/** The live connection goes to the real server; only the wire can be cut. */
async function openTab(context: BrowserContext): Promise<Tab> {
  const tab = await context.newPage();
  let cut = false, lost: string | null = null;
  const sent: string[] = [], got: string[] = [], held = new Map<string, (() => void)[]>();
  const wires = new Set<{ close: () => Promise<void> }>();
  await tab.routeWebSocket(/\/api\/smarts\/[^/]+\/live/, async page => {
    if (cut) return page.close();
    const server = page.connectToServer();
    wires.add(page).add(server);
    page.onMessage(message => {
      const kind = String(JSON.parse(String(message)).t);
      sent.push(kind);
      const send = () => { if (!cut) server.send(message); };
      const waiting = held.get(kind);
      if (waiting) waiting.push(send);
      else send();
    });
    server.onMessage(message => {
      if (cut) return;
      const heard = JSON.parse(String(message));
      got.push(String(heard.t));
      const isLost = (one: { t: string; op?: string }) => lost !== null && one.t === "ack" && one.op?.startsWith(lost);
      if (isLost(heard)) return;
      page.send(heard.t === "packet" && heard.m.some(isLost) ? JSON.stringify({ ...heard, m: heard.m.filter((one: { t: string }) => !isLost(one)) }) : message);
    });
  });
  return Object.assign(tab, { sent, got, loseAnswerTo: (name: string) => { lost = name; }, hold: (kind: string) => {
    held.set(kind, []);
    return () => { const waiting = held.get(kind) ?? []; held.delete(kind); waiting.forEach(send => send()); };
  }, cut: async (on: boolean) => {
    cut = on;
    if (on) for (const wire of wires) await wire.close();
    if (on) wires.clear();
  } });
}

const smartIn = (tab: Page) => tab.locator(".smarts");
const lines = (tab: Page) => tab.locator(".smarts .live affine-paragraph rich-text");
const saved = (tab: Page) => expect(tab.getByTestId("smart-save")).toHaveAttribute("data-state", "saved", { timeout: 20_000 });
const slashMenu = (tab: Page) => tab.locator("affine-slash-menu").locator("icon-button");
/** What the document holds, not what the screen shows. */
const written = (tab: Page, where = ".live") => tab.locator(`.smarts ${where} editor-host`).evaluate(host =>
  (host as unknown as { store: { getBlocksByFlavour(kind: string): { model: { text: object } }[] } }).store.getBlocksByFlavour("affine:paragraph").map(block => String(block.model.text)));

/**
 * The browser has stored every word typed until now. The page writes one turn after another, and what waits goes into
 * the next one. So whatever was typed is in once three turns, each asked for after the one before, have come and gone.
 */
const stored = (tab: Page) => tab.evaluate(async () => {
  const database = await new Promise<IDBDatabase>((resolve, reject) => {
    const opening = indexedDB.open("paperclip-smarts");
    opening.onsuccess = () => resolve(opening.result);
    opening.onerror = () => reject(opening.error);
  });
  for (let turn = 0; turn < 3; turn += 1) {
    await new Promise<void>((resolve, reject) => {
      const mine = database.transaction("unsaved", "readwrite");
      mine.objectStore("unsaved").count();
      mine.oncomplete = () => resolve();
      mine.onerror = () => reject(mine.error);
    });
  }
  database.close();
});

async function openSmart(tab: Page, smart: Smart) {
  await tab.goto(smart.url);
  await tab.getByRole("link", { name: `Open ${smart.key}.md` }).first().click();
  await ready(tab);
}
const ready = (tab: Page) => expect(tab.locator(".smarts[data-ready]")).toBeVisible({ timeout: 45_000 });

/** The editor follows the browser's cursor a frame later. A key pressed before that would go to the old place. */
const cursorAt = (line: Locator, index: number, length = 0) => expect.poll(() => line.evaluate(el => {
  const host = el.closest("editor-host") as unknown as { selection: { value: { type: string; blockId: string; from?: { index: number; length: number } }[] } };
  const block = el.closest("[data-block-id]")!.getAttribute("data-block-id");
  const at = host.selection.value.find(one => one.type === "text" && one.blockId === block)?.from;
  return at ? [at.index, at.length] : null;
})).toEqual([index, length]);
const lengthOf = async (line: Locator) => (await line.evaluate(el => (el as unknown as { inlineEditor: { yTextLength: number } }).inlineEditor.yTextLength));

async function toEndOf(tab: Page, line: Locator) {
  await line.click();
  await tab.keyboard.press("End");
  await cursorAt(line, await lengthOf(line));
}
async function newLine(tab: Page) {
  const before = await lines(tab).count();
  await toEndOf(tab, lines(tab).last());
  await tab.keyboard.press("Enter");
  await expect(lines(tab)).toHaveCount(before + 1);
  await cursorAt(lines(tab).last(), 0);
}

const threads = (tab: Page) => tab.locator(".smarts .panel .thread");
/** The words on the page that have a comment, as the document holds them. */
const commented = (tab: Page) => tab.locator(".smarts .live editor-host").evaluate(host =>
  (host as unknown as { store: { getBlocksByFlavour(kind: string): { model: { text: { toDelta(): { insert: string; attributes?: object }[] } } }[] } }).store.getBlocksByFlavour("affine:paragraph")
    .flatMap(block => block.model.text.toDelta()).filter(piece => Object.entries(piece.attributes ?? {}).some(([key, on]) => key.startsWith("comment-") && on === true)).map(piece => piece.insert));
/** Selects words in a line with the keyboard. */
async function select(tab: Page, line: Locator, words: string) {
  const from = (await line.evaluate(el => (el as unknown as { inlineEditor: { yTextString: string } }).inlineEditor.yTextString)).indexOf(words);
  await line.click();
  await tab.keyboard.press("Home");
  await cursorAt(line, 0);
  for (let n = 1; n <= from; n += 1) { await tab.keyboard.press("ArrowRight"); await cursorAt(line, n); }
  for (let n = 1; n <= words.length; n += 1) { await tab.keyboard.press("Shift+ArrowRight"); await cursorAt(line, from, n); }
}
/** Beside the conversation it lies over the document. */
async function closePanel(tab: Page) {
  const close = tab.locator(".smarts .panel").getByRole("button", { name: "Close" });
  if (await close.isVisible()) await close.click();
}
async function startComment(tab: Page, line: Locator, words: string) {
  await closePanel(tab);
  await select(tab, line, words);
  await tab.locator("editor-toolbar editor-icon-button[aria-label*='omment' i]").first().click();
  await expect(tab.getByTestId("smart-comment-text").last()).toBeFocused();
}
const pastePicture = (tab: Page) => tab.evaluate(async () => {
  const canvas = new OffscreenCanvas(240, 120), brush = canvas.getContext("2d")!;
  brush.fillStyle = "#27a";
  brush.fillRect(0, 0, 240, 120);
  const clipboardData = new DataTransfer();
  clipboardData.items.add(new File([await canvas.convertToBlob()], "sea.png", { type: "image/png" }));
  document.activeElement!.dispatchEvent(new ClipboardEvent("paste", { clipboardData, bubbles: true, cancelable: true }));
});
const leave = (tab: Page) => tab.goto("about:blank");
/** Edits that follow each other closely are one version. After this, what comes next is another. */
async function madeAWhileAgo(world: World, smart: Smart) {
  const sql = createRequire(path.resolve("packages/db/package.json"))("postgres")(world.databaseUrl, { max: 1 });
  try {
    await sql`update smart_updates set received_at = received_at - interval '1 hour' where document_id = ${smart.id}`;
  } finally {
    await sql.end();
  }
}

const { defaultBrowserType: _android, ...android } = devices["Pixel 7"]!;
const { defaultBrowserType: _iphone, ...iphone } = devices["iPhone 15"]!;

// One server for all of them, so one after the other.
test.describe.configure({ mode: "default" });
test.setTimeout(180_000);
// The browser's own trace would keep the session's cookie. FILM_SMARTS=1 films each person instead.
test.use({ screenshot: "off", video: "off", trace: "off" });

test("two people write in one document beside the conversation, with a comment and a picture", async ({ world, smart, open }) => {
  const ada = await open(world.ada), ben = await open(world.ben);
  await openSmart(ada, smart);
  await openSmart(ben, smart);
  await expect(ada.getByTestId("task-chat-composer-input").last(), "the conversation is still there").toBeVisible();
  await expect(ada.getByTestId("smart-people")).toHaveAttribute("aria-label", /Ada Example, Ben Example/);
  await expect(ben.getByTestId("smart-people")).toHaveAttribute("aria-label", /Ben Example, Ada Example/);

  await toEndOf(ada, lines(ada).first());
  await ada.keyboard.type("Ada writes the first line.");
  await newLine(ada);
  await expect(lines(ben)).toHaveCount(2);
  await toEndOf(ada, lines(ada).first());
  await toEndOf(ben, lines(ben).nth(1));
  await Promise.all([ada.keyboard.type(" And more of it.", { delay: 20 }), ben.keyboard.type("Ben writes the second one.", { delay: 20 })]);
  const both = ["Ada writes the first line. And more of it.", "Ben writes the second one."];
  for (const tab of [ada, ben]) await expect.poll(() => written(tab)).toEqual(both);
  await saved(ada);
  await saved(ben);

  await toEndOf(ada, lines(ada).first());
  await ada.keyboard.press("Home");
  await cursorAt(lines(ada).first(), 0);
  for (let n = 1; n <= 3; n += 1) {
    await ada.keyboard.press("Shift+ArrowRight");
    await cursorAt(lines(ada).first(), 0, n);
  }
  await ada.locator("editor-toolbar editor-icon-button[aria-label*='omment' i]").first().click();
  await ada.getByTestId("smart-comment-text").fill("Is this right?");
  await ada.keyboard.press("Enter");
  await ben.getByTestId("smart-comments").click();
  await expect(ben.locator(".smarts .panel")).toContainText("Is this right?");
  await expect(ben.locator(".smarts .panel .quoted")).toHaveText("Ada");

  await newLine(ben);
  await pastePicture(ben);
  await expect.poll(() => ada.locator(".smarts .live affine-image img").evaluateAll(all => all.map(one => (one as HTMLImageElement).naturalWidth)), { timeout: 20_000 }).toEqual([240]);
  const attached = await ask(world.api, world.origin, "GET", `issues/${smart.task.id}/attachments`);
  expect(attached.map((one: { contentType: string }) => one.contentType), "the picture is the task's attachment").toEqual(["image/png"]);

  await saved(ben);
  await ada.reload();
  await ready(ada);
  await expect.poll(async () => (await written(ada)).slice(0, 2), "after a reload it is all there").toEqual(both);
});

test("a comment on words just typed waits for them; its question mark starts the agent, whose answer appears on the open page", async ({ world, open }) => {
  const smart = await makeSmart(world, world.scout);
  const ada = await open(world.ada), ben = await open(world.ben);
  await openSmart(ada, smart);
  await openSmart(ben, smart);
  await toEndOf(ada, lines(ada).first());
  await ada.keyboard.type("A cake for forty people.");
  await saved(ada);

  await startComment(ada, lines(ada).first(), "forty");
  // Somebody opens the document while she is still writing: her mark stays.
  await ben.reload();
  await ready(ben);
  await expect.poll(() => commented(ben)).toEqual(["forty"]);
  await ben.getByTestId("smart-comments").click();
  await expect(threads(ben), "nobody sees a comment that isn't sent").toHaveCount(0);
  await ada.keyboard.type("Or fifty?");
  await ada.keyboard.press("Enter");
  await expect(threads(ben)).toContainText("Or fifty?");
  await expect(threads(ben)).toContainText("Scout can read this once the words it’s about are finished.");
  await ben.getByTestId("smart-comment-text").fill("Fifty.");
  await ben.keyboard.press("Enter");
  await expect(threads(ada)).toContainText("Fifty.");
  await ada.getByTestId("smart-ask").click();
  await expect(ada.getByTestId("smart-asked")).toBeVisible();
  const forAgents = `issues/${smart.task.id}/documents/${smart.key}/annotations?includeComments=true`;
  expect(await ask(world.api, world.origin, "GET", forAgents), "no agent hears of it yet").toEqual([]);

  // Everybody goes back. The words are finished, and the agent begins by itself.
  await leave(ada);
  await leave(ben);
  await expect.poll(async () => (await ask(world.api, world.origin, "GET", forAgents))[0]?.comments.length, { timeout: 60_000 }).toBe(3);
  await openSmart(ada, smart);
  await ada.getByTestId("smart-comments").click();
  await expect(threads(ada)).toContainText("I have read “forty”.");
  await expect(threads(ada).locator(".state")).toHaveCount(0);

  // On words that are finished it doesn't wait. The answer comes to the open page, and so does the agent's own comment.
  await startComment(ada, lines(ada).first(), "people");
  await ada.keyboard.type("Comment on “cake” yourself.");
  await ada.keyboard.press("Enter");
  const second = threads(ada).filter({ hasText: "yourself" });
  await second.getByTestId("smart-ask").click();
  await expect(second).toContainText("I have read “people”.", { timeout: 60_000 });
  await expect(threads(ada).filter({ hasText: "Which kind?" }).locator(".quoted")).toHaveText("cake");
  await expect.poll(() => commented(ada), "the agent's words are marked too").toEqual(["cake", "forty", "people"]);

  // Undo takes back what she typed, never a mark that came from somebody else.
  await toEndOf(ada, lines(ada).first());
  await ada.keyboard.type("!");
  await ada.keyboard.press("Control+z");
  await ada.keyboard.press("Control+z");
  await expect.poll(async () => (await commented(ada)).includes("cake")).toBe(true);
  await ada.screenshot({ path: test.info().outputPath("comments.png") });
  await threads(ada).filter({ hasText: "Which kind?" }).getByRole("button", { name: "Resolve" }).click();
  await expect(threads(ada)).toHaveCount(2);
  await expect.poll(async () => (await commented(ada)).includes("cake"), "a resolved comment marks nothing").toBe(false);
});

test("a comment isn't lost without a connection, stays on its words in an older version, and is never put on others", async ({ smart, world, open }) => {
  const ada = await open(world.ada);
  await openSmart(ada, smart);
  await toEndOf(ada, lines(ada).first());
  await ada.keyboard.type("Red balloons at the gate.");
  await newLine(ada);
  await ada.keyboard.type("Blue chairs inside.");
  await saved(ada);
  await startComment(ada, lines(ada).first(), "balloons");
  await ada.keyboard.type("How many?");
  await ada.cut(true);
  await expect(ada.getByTestId("smart-save")).toHaveAttribute("data-state", "offline");
  await ada.keyboard.press("Enter");
  await expect(ada.locator(".smarts .toast")).toContainText("your comment isn’t sent");
  await expect(ada.getByTestId("smart-comment-text")).toHaveValue("How many?");
  await ada.cut(false);
  await saved(ada);
  await ada.getByTestId("smart-comment-text").press("Enter");
  await expect(threads(ada).locator(".reply")).toContainText("How many?");
  await leave(ada);
  await madeAWhileAgo(world, smart);

  await openSmart(ada, smart);
  await toEndOf(ada, lines(ada).first());
  await ada.keyboard.press("Shift+Home");
  await ada.keyboard.press("Backspace");
  await ada.keyboard.type("Nothing here.");
  await toEndOf(ada, lines(ada).nth(1));
  await ada.keyboard.type(" No balloons.");
  await saved(ada);
  await leave(ada);
  await openSmart(ada, smart);
  await ada.getByTestId("smart-comments").click();
  await expect(threads(ada)).toContainText("These words are no longer in the document.");
  expect(await commented(ada), "the same word elsewhere gets no mark").toEqual([]);

  await closePanel(ada);
  await ada.getByTestId("smart-history").click();
  await ada.locator(".smarts .version").nth(1).click();
  await ada.getByTestId("smart-restore").click();
  await expect.poll(() => written(ada)).toEqual(["Red balloons at the gate.", "Blue chairs inside."]);
  await expect.poll(() => commented(ada)).toEqual(["balloons"]);
  await saved(ada);
  await leave(ada);
  await expect.poll(async () => (await ask(world.api, world.origin, "GET", `issues/${smart.task.id}/documents/${smart.key}/annotations`))[0]?.anchorState).toBe("active");
});

test("a comment near an emoji is sent, and an agent's comment on a part of bold words changes no letter and cancels no approval", async ({ smart, world, open }) => {
  const document = () => ask(world.api, world.origin, "GET", `issues/${smart.task.id}/documents/${smart.key}`);
  const ada = await open(world.ada);
  await openSmart(ada, smart);
  await toEndOf(ada, lines(ada).first());
  await ada.keyboard.insertText(`Say word ${"a".repeat(46)}🎂 here.`); // the words kept beside the comment would end with half a cake
  await newLine(ada);
  await ada.keyboard.type("Pay ");
  await ada.keyboard.press("Control+b");
  await ada.keyboard.type("the important invoice");
  await ada.keyboard.press("Control+b");
  await ada.keyboard.type(" today");
  await saved(ada);
  await leave(ada);
  await expect.poll(async () => (await document()).body, { timeout: 60_000 }).toContain("Pay **the important invoice** today");
  const before = await document(), from = before.body.indexOf("import");
  const asked = await ask(world.api, world.origin, "POST", `issues/${smart.task.id}/interactions`, { kind: "request_confirmation", continuationPolicy: "none", payload: { version: 1, prompt: "Go?", target: { type: "issue_document", issueId: smart.task.id, documentId: before.id, key: smart.key, revisionId: before.latestRevisionId, revisionNumber: before.latestRevisionNumber } } });
  const plain = before.body.replaceAll("*", "").replace(/\n+/g, " "), at = plain.indexOf("import");
  const { id } = await ask(world.api, world.origin, "POST", `issues/${smart.task.id}/documents/${smart.key}/annotations`, { baseRevisionId: before.latestRevisionId, baseRevisionNumber: before.latestRevisionNumber, body: "Which?", selector: { quote: { exact: "import", prefix: "", suffix: "" }, position: { normalizedStart: at, normalizedEnd: at + 6, markdownStart: from, markdownEnd: from + 6 } } });

  // Her page marks those words by itself. She writes nothing but a comment.
  await openSmart(ada, smart);
  await expect.poll(() => commented(ada), { timeout: 20_000 }).toEqual(["import"]);
  await startComment(ada, lines(ada).first(), "word");
  await ada.keyboard.type("Which word?");
  await ada.keyboard.press("Enter");
  await expect(threads(ada).filter({ hasText: "Which word?" }).locator(".quoted")).toHaveText("word");
  await saved(ada);
  await leave(ada);
  const sql = createRequire(path.resolve("packages/db/package.json"))("postgres")(world.databaseUrl, { max: 1 });
  try {
    await expect.poll(async () => (await sql`select 1 from smart_versions where document_id = ${smart.id} and revision_id is not null and marks ? ${id}`).length, { message: "the version with the mark is saved", timeout: 60_000 }).toBe(1);
  } finally {
    await sql.end();
  }
  const after = await document();
  expect([after.body, after.latestRevisionNumber]).toEqual([before.body, before.latestRevisionNumber]);
  expect((await ask(world.api, world.origin, "GET", `issues/${smart.task.id}/interactions`)).find((one: { id: string }) => one.id === asked.id).status).toBe("pending");
});

test("a comment whose words are deleted before they were finished stays with people, and the page says so", async ({ world, open }) => {
  const smart = await makeSmart(world, world.scout), ada = await open(world.ada);
  await openSmart(ada, smart);
  await toEndOf(ada, lines(ada).first());
  await ada.keyboard.type("Keep this.");
  await newLine(ada);
  await ada.keyboard.type("Drop the vendor.");
  await startComment(ada, lines(ada).nth(1), "vendor");
  await ada.keyboard.type("Not decided yet.");
  await ada.keyboard.press("Enter");
  await expect(threads(ada).getByTestId("smart-ask")).toBeVisible();
  await closePanel(ada);
  await toEndOf(ada, lines(ada).nth(1));
  await ada.keyboard.press("Shift+Home");
  await ada.keyboard.press("Backspace");
  await saved(ada);
  await leave(ada);
  await expect.poll(async () => (await ask(world.api, world.origin, "GET", `issues/${smart.task.id}/documents/${smart.key}`)).body, { timeout: 60_000 }).toContain("Keep this.");
  await openSmart(ada, smart);
  await ada.getByTestId("smart-comments").click();
  await expect(threads(ada).locator(".state")).toHaveText("These words were deleted before they were finished, so no agent reads this.");
  await expect(threads(ada)).toContainText("Not decided yet.");
  await expect(threads(ada).getByTestId("smart-ask"), "no agent could answer").toHaveCount(0);
  expect(await ask(world.api, world.origin, "GET", `issues/${smart.task.id}/documents/${smart.key}/annotations?status=all&includeComments=true`)).toEqual([]);
  await threads(ada).getByRole("button", { name: "Resolve" }).click();
  await expect(threads(ada)).toHaveCount(0);
});

test("somebody comments on a word and then changes it: the comment doesn't go to the same word in another sentence", async ({ smart, world, open }) => {
  const annotations = () => ask(world.api, world.origin, "GET", `issues/${smart.task.id}/documents/${smart.key}/annotations`);
  const ada = await open(world.ada);
  await openSmart(ada, smart);
  await toEndOf(ada, lines(ada).first());
  const sentences = ["Drop the vendor.", "Pay the printer.", "Call the vendor on Monday.", "The printer is new."];
  for (const [n, sentence] of sentences.entries()) {
    if (n) await newLine(ada);
    await ada.keyboard.type(sentence);
  }
  await saved(ada);
  await leave(ada);
  await expect.poll(async () => (await ask(world.api, world.origin, "GET", `issues/${smart.task.id}/documents/${smart.key}`)).body, { timeout: 60_000 }).toContain("The printer is new.");

  await openSmart(ada, smart);
  for (const [n, word, says] of [[0, "vendor", "This one is bankrupt."], [1, "printer", "Too dear."]] as const) {
    await startComment(ada, lines(ada).nth(n), word);
    await ada.keyboard.type(says);
    await ada.keyboard.press("Enter");
    await expect(threads(ada).filter({ hasText: says })).toHaveCount(1);
    await expect.poll(async () => (await annotations()).length, "agents can read it at once").toBe(n + 1);
    await closePanel(ada);
  }
  // One sentence goes, and in the other she types another word over it.
  await select(ada, lines(ada).nth(1), "printer");
  await ada.keyboard.type("painter");
  await toEndOf(ada, lines(ada).first());
  await ada.keyboard.press("Shift+Home");
  await ada.keyboard.press("Backspace");
  await saved(ada);
  await leave(ada);
  await expect.poll(async () => (await annotations()).map((one: { anchorState: string }) => one.anchorState), { timeout: 60_000 }).toEqual(["orphaned", "orphaned"]);

  await openSmart(ada, smart);
  await ada.getByTestId("smart-comments").click();
  await expect(threads(ada)).toHaveCount(2);
  for (const n of [0, 1]) await expect(threads(ada).nth(n)).toContainText("These words are no longer in the document.");
  expect(await commented(ada), "nothing else is marked").toEqual([]);
});

test("a whole code block can be commented on by its button, a picture has no words for that, and who may only read gets no such button", async ({ smart, world, open }) => {
  const ada = await open(world.ada);
  await openSmart(ada, smart);
  await toEndOf(ada, lines(ada).first());
  await ada.keyboard.type("For Saturday:");
  await newLine(ada);
  await pastePicture(ada);
  const picture = (tab: Page) => tab.locator(".smarts .live affine-image img");
  await expect(picture(ada)).toBeVisible();
  await picture(ada).click();
  await ada.locator("editor-toolbar editor-icon-button[aria-label*='omment' i]").first().click();
  await expect(ada.locator(".smarts .toast")).toContainText("Pictures and tables can’t have one yet.");
  await expect(threads(ada)).toHaveCount(0);

  await toEndOf(ada, lines(ada).first());
  await newLine(ada);
  await ada.keyboard.type("``` ");
  const code = (tab: Page) => tab.locator(".smarts .live affine-code");
  await expect(code(ada)).toHaveCount(1);
  await ada.keyboard.type("make cake --for 40");
  await saved(ada);
  const button = (tab: Page, name: string) => tab.locator(`affine-code-toolbar editor-icon-button[aria-label="${name}"]`);
  await code(ada).hover();
  await button(ada, "Comment").click();
  await expect(ada.getByTestId("smart-comment-text")).toBeFocused();
  await ada.keyboard.type("Is forty right?");
  await ada.keyboard.press("Enter");
  await expect(threads(ada).locator(".reply")).toContainText("Is forty right?");
  await expect(threads(ada).locator(".quoted")).toHaveText("make cake --for 40");
  await expect(code(ada).locator("inline-comment").first()).toBeVisible();
  await ada.screenshot({ path: test.info().outputPath("code-comment.png") });

  // Vera may only read. She can copy the code and see the comment.
  const vera = await open(world.vera);
  await openSmart(vera, smart);
  await code(vera).hover();
  await expect(vera.locator("affine-code-toolbar editor-icon-button").first()).toBeVisible();
  await vera.screenshot({ path: test.info().outputPath("code-reader.png") });
  await expect(button(vera, "Comment")).toHaveCount(0);
  await picture(vera).click();
  await expect(vera.locator("editor-toolbar editor-icon-button[aria-label*='omment' i]")).toHaveCount(0);
  await vera.getByTestId("smart-comments").click();
  await expect(threads(vera)).toContainText("Is forty right?");
  await expect(vera.getByTestId("smart-comment-text")).toHaveCount(0);

  await leave(ada);
  await leave(vera);
  await expect.poll(async () => (await ask(world.api, world.origin, "GET", `issues/${smart.task.id}/documents/${smart.key}/annotations`))[0]?.selectedText, { timeout: 20_000 }).toBe("make cake --for 40");
});

test("one button to the whole screen and back, with an address; Escape closes one thing at a time", async ({ world, smart, open }) => {
  const ada = await open(world.ada);
  await openSmart(ada, smart);
  const beside = (await smartIn(ada).boundingBox())!;
  expect(beside.x, "beside the conversation").toBeGreaterThan(300);
  await ada.getByRole("button", { name: "Full screen" }).click();
  await expect.poll(() => smartIn(ada).boundingBox()).toEqual({ x: 0, y: 0, width: 1440, height: 900 });
  await expect(ada).toHaveURL(new RegExp(`[?&]smart=${smart.id}`));

  await toEndOf(ada, lines(ada).last());
  await ada.keyboard.type("/");
  await expect(slashMenu(ada).first()).toBeVisible();
  await ada.keyboard.press("Escape");
  await expect(ada.locator("affine-slash-menu"), "first the menu").toHaveCount(0);
  await expect(smartIn(ada)).toHaveAttribute("data-view", "full");
  await ada.getByTestId("smart-comments").click();
  await expect(ada.locator(".smarts .panel")).toBeVisible();
  await ada.keyboard.press("Escape");
  await expect(ada.locator(".smarts .panel"), "then the comments").toHaveCount(0);
  await expect(smartIn(ada)).toHaveAttribute("data-view", "full");

  // A word that a Japanese or Chinese keyboard holds open: Escape belongs to that word.
  await toEndOf(ada, lines(ada).last());
  const keyboard = await ada.context().newCDPSession(ada);
  await keyboard.send("Input.imeSetComposition", { text: "にほん", selectionStart: 3, selectionEnd: 3 });
  await expect(lines(ada).last()).toContainText("にほん");
  await keyboard.send("Input.dispatchKeyEvent", { type: "rawKeyDown", key: "Escape", code: "Escape", windowsVirtualKeyCode: 229 });
  await keyboard.send("Input.insertText", { text: "日本" });
  await expect.poll(() => written(ada)).toEqual(["/日本"]);
  await expect(smartIn(ada), "still on the whole screen").toHaveAttribute("data-view", "full");

  await cursorAt(lines(ada).last(), 3);
  await ada.keyboard.type(" and on");
  await ada.keyboard.press("Escape");
  await expect(smartIn(ada), "then the whole screen, also while typing").toHaveAttribute("data-view", "side");
  await expect(ada).not.toHaveURL(/smart=/);
  await expect.poll(() => written(ada)).toEqual(["/日本 and on"]);
  await saved(ada);

  await ada.goto(`${world.origin}/${world.company.issuePrefix}/issues?smart=${smart.id}`);
  await ready(ada);
  await expect.poll(() => smartIn(ada).boundingBox(), "the address opens it on any page").toEqual({ x: 0, y: 0, width: 1440, height: 900 });
  await expect.poll(() => written(ada)).toEqual(["/日本 and on"]);
});

test("words typed without a connection come back after the tab was closed, and reach the others", async ({ world, smart, open }) => {
  const ada = await open(world.ada), ben = await open(world.ben);
  await openSmart(ada, smart);
  await openSmart(ben, smart);
  await toEndOf(ben, lines(ben).last());
  await ben.keyboard.type("Before.");
  await saved(ben);
  await ben.cut(true);
  await expect(ben.getByTestId("smart-save")).toHaveAttribute("data-state", "offline");
  await ben.keyboard.type(" Typed on the train.");
  await expect.poll(() => written(ben)).toEqual(["Before. Typed on the train."]);
  expect(await written(ada)).toEqual(["Before."]);

  const context = ben.context();
  await stored(ben);
  await ben.close();
  const again = await openTab(context);
  await openSmart(again, smart);
  for (const tab of [again, ada]) await expect.poll(() => written(tab), { timeout: 20_000 }).toEqual(["Before. Typed on the train."]);
  await saved(again);
});

test("words typed without a connection are all kept when the browser's storage is slow and the tab is closed right after", async ({ world, smart, open }) => {
  const typed = "Typed on the train, all the way from one end of the line to the other.";
  const ben = await open(world.ben);
  await openSmart(ben, smart);
  await toEndOf(ben, lines(ben).last());
  await ben.keyboard.type("Before.");
  await saved(ben);
  await ben.cut(true);
  await expect(ben.getByTestId("smart-save")).toHaveAttribute("data-state", "offline");

  // Another tab of the same browser: each write to the storage waits its turn behind one that takes 150 ms.
  const other = await openTab(ben.context());
  await other.goto(world.origin);
  await other.evaluate(async () => {
    const database = await new Promise<IDBDatabase>((resolve, reject) => {
      const request = indexedDB.open("paperclip-smarts");
      request.onsuccess = () => resolve(request.result);
      request.onerror = () => reject(request.error);
    });
    const counted = window as unknown as { turns: number };
    counted.turns = 0;
    const busy = () => {
      const turn = database.transaction("unsaved", "readwrite"), until = performance.now() + 150;
      const again = () => { if (performance.now() < until) turn.objectStore("unsaved").count().onsuccess = again; };
      again();
      turn.oncomplete = () => { counted.turns += 1; busy(); };
    };
    busy();
  });
  const turns = () => other.evaluate(() => (window as unknown as { turns: number }).turns);

  await toEndOf(ben, lines(ben).last());
  await ben.keyboard.type(` ${typed}`);
  await expect.poll(() => written(ben)).toEqual([`Before. ${typed}`]);
  const context = ben.context(), before = await turns();
  // The one under way, and two more: the page writes what waits together, so it needs no more than that.
  await expect.poll(turns, { intervals: [20], timeout: 20_000 }).toBeGreaterThanOrEqual(before + 3);
  await ben.close();
  await other.close();
  const again = await openTab(context);
  await openSmart(again, smart);
  await expect.poll(() => written(again), { timeout: 20_000 }).toEqual([`Before. ${typed}`]);
  await saved(again);
});

const DAY = 24 * 60 * 60 * 1000;
const dayOf = (tab: Page, at: number) => tab.evaluate(when => new Date(when).toLocaleDateString([], { month: "long", day: "numeric" }), at);
const typeOffline = async (tab: Tab, words: string) => {
  await toEndOf(tab, lines(tab).last());
  await tab.cut(true);
  await expect(tab.getByTestId("smart-save")).toHaveAttribute("data-state", "offline");
  await tab.keyboard.type(words);
};
/** The browser agrees to keep what the site stores, as it does for an app on the home screen. For as long as this tab is open. */
const keepsForGood = async (tab: Page) => {
  const browser = await tab.context().newCDPSession(tab);
  const { targetInfo } = await browser.send("Target.getTargetInfo");
  await browser.send("Browser.grantPermissions", { permissions: ["durableStorage"], browserContextId: targetInfo.browserContextId });
};
/** How many edits wait in this browser. */
const waiting = (tab: Page) => tab.evaluate(() => new Promise<number>((resolve, reject) => {
  const opening = indexedDB.open("paperclip-smarts");
  opening.onerror = () => reject(opening.error);
  opening.onsuccess = () => {
    const counting = opening.result.transaction("unsaved").objectStore("unsaved").count();
    counting.onsuccess = () => { opening.result.close(); resolve(counting.result); };
  };
}));

test("words typed without a connection on two days stay together until 30 days after the last of them, and their author is told", async ({ world, smart, open }) => {
  const now = Date.now(), ben = await open(world.ben);
  const context = ben.context();
  await keepsForGood(ben);
  await openSmart(ben, smart);
  await typeOffline(ben, "Old.");
  await expect(ben.locator(".smarts .toast")).toContainText(`Only in this browser until ${await dayOf(ben, now + 30 * DAY)}`);
  await stored(ben);
  await ben.close();

  // Four weeks later he opens it again, and the line is cut before anything gets to the server.
  const later = await openTab(context);
  await keepsForGood(later);
  await later.clock.setSystemTime(now + 29 * DAY);
  later.hold("push");
  await openSmart(later, smart);
  await expect.poll(() => written(later)).toEqual(["Old."]);
  await typeOffline(later, " New.");
  await expect.poll(() => written(later)).toEqual(["Old. New."]);
  await expect(later.locator(".smarts .toast")).toContainText(`Only in this browser until ${await dayOf(later, now + 59 * DAY)}`);
  await stored(later);
  await later.close();

  // The first words are older than 30 days now, the last ones aren't. Another document is opened first.
  const last = await openTab(context);
  await last.clock.setSystemTime(now + 31 * DAY);
  await openSmart(last, await makeSmart(world));
  await saved(last);
  await openSmart(last, smart);
  const ada = await open(world.ada);
  await openSmart(ada, smart);
  for (const tab of [last, ada]) await expect.poll(() => written(tab), { timeout: 20_000 }).toEqual(["Old. New."]);
  await saved(last);
  await expect.poll(() => waiting(last), "once they are saved, nothing waits").toBe(0);
});

test("when the browser has lost a piece of the words it kept, the page says so and forgets none of the rest", async ({ world, smart, open }) => {
  const ben = await open(world.ben), ada = await open(world.ada);
  const context = ben.context();
  await openSmart(ben, smart);
  await typeOffline(ben, "First.");
  await expect.poll(() => written(ben)).toEqual(["First."]);
  await stored(ben);
  const lost = await waiting(ben);
  // More than anybody would read in a notice. All of it is there to copy.
  const second = `Second. ${"More text. ".repeat(32)}The end.`;
  await ben.keyboard.insertText(` ${second}`);
  await expect.poll(() => written(ben)).toEqual([`First. ${second}`]);
  await stored(ben);
  const all = await waiting(ben);
  await ben.close();

  const again = await openTab(context);
  await again.goto(world.origin);
  await again.evaluate(count => new Promise<void>((resolve, reject) => {
    const opening = indexedDB.open("paperclip-smarts");
    opening.onsuccess = () => {
      const turn = opening.result.transaction("unsaved", "readwrite");
      turn.objectStore("unsaved").getAllKeys(null, count).onsuccess = found => (found.target as IDBRequest<IDBValidKey[]>).result.forEach(key => turn.objectStore("unsaved").delete(key));
      turn.oncomplete = () => { opening.result.close(); resolve(); };
      turn.onerror = () => reject(turn.error);
    };
  }), lost);
  await openSmart(again, smart);
  const state = again.getByTestId("smart-save");
  await expect(state, "not “Saved”").toHaveAttribute("data-state", "partly", { timeout: 20_000 });
  await expect(again.getByTestId("smart-left")).toHaveText(second);
  await context.grantPermissions(["clipboard-read", "clipboard-write"]);
  await again.getByTestId("smart-copy-left").click();
  await expect(again.locator(".smarts .toast")).toHaveText("Copied.");
  expect(await again.evaluate(() => navigator.clipboard.readText())).toBe(second);
  // Where the browser doesn't let the page copy, a tap on the state brings it back, and all of it is selected.
  await state.click();
  await again.evaluate(() => { navigator.clipboard.writeText = () => Promise.reject(new DOMException("No.", "NotAllowedError")); });
  await again.getByTestId("smart-copy-left").click();
  await expect.poll(() => again.evaluate(() => String(getSelection()))).toBe(second);
  await toEndOf(again, lines(again).last());
  await again.keyboard.type("Typed today.");
  await openSmart(ada, smart);
  await expect.poll(() => written(ada), { timeout: 20_000 }).toEqual(["Typed today."]);
  await expect(state).toHaveAttribute("data-state", "partly");
  await expect.poll(() => waiting(again), "what is left still waits").toBe(all - lost);
});

/** From its next page on, this tab's browser can't read what it kept. The returned function mends that. */
const readsFail = async (tab: Page) => {
  await tab.addInitScript(() => {
    const index = IDBIndex.prototype, real = index.getAll;
    const broken = window as unknown as { readsFail: boolean };
    broken.readsFail = true;
    index.getAll = function (...of) {
      if (broken.readsFail && this.name === "owner") throw new DOMException("The disk didn’t answer.", "UnknownError");
      return real.apply(this, of);
    };
  });
  return () => tab.evaluate(() => { (window as unknown as { readsFail: boolean }).readsFail = false; });
};

test("when the browser can't read what it kept, the page doesn't say “Saved”, and it can be read again", async ({ world, smart, open }) => {
  const ben = await open(world.ben);
  const context = ben.context();
  await openSmart(ben, smart);
  await typeOffline(ben, "On disk.");
  await expect.poll(() => written(ben)).toEqual(["On disk."]);
  await stored(ben);
  const all = await waiting(ben);
  await ben.close();

  const again = await openTab(context);
  const mend = await readsFail(again);
  await openSmart(again, smart);
  const state = again.getByTestId("smart-save"), notice = again.locator(".smarts .toast");
  await expect(state, "not “Saved”").toHaveAttribute("data-state", "partly", { timeout: 20_000 });
  await expect(notice).toContainText("couldn’t check whether something you typed here earlier still waits");
  await again.getByTestId("smart-read-again").click();
  await expect(notice, "it still can't, and says so again").toContainText("couldn’t check whether");
  expect(await waiting(again), "nothing is forgotten").toBe(all);
  await mend();
  await again.getByTestId("smart-read-again").click();
  await expect.poll(() => written(again)).toEqual(["On disk."]);
  await saved(again);
  await expect.poll(() => waiting(again)).toBe(0);
});

/** The browser's storage is full for this page. The returned function makes room again. */
const diskIsFull = async (tab: Page) => {
  await tab.evaluate(() => {
    const store = IDBObjectStore.prototype as unknown as { add: unknown; real?: unknown };
    store.real = store.add;
    store.add = () => { throw new DOMException("The disk is full.", "QuotaExceededError"); };
  });
  return () => tab.evaluate(() => {
    const store = IDBObjectStore.prototype as unknown as { add: unknown; real?: unknown };
    store.add = store.real;
  });
};

test("when the browser takes no words while a save is on its way, their author is told to copy them", async ({ world, smart, open }) => {
  const ben = await open(world.ben);
  await openSmart(ben, smart);
  await diskIsFull(ben);
  const letGo = ben.hold("push");
  await toEndOf(ben, lines(ben).last());
  await ben.keyboard.type("Not on disk.");
  await expect(ben.locator(".smarts .toast")).toContainText("Copy your text before you close this page.");
  await expect(ben.getByTestId("smart-save")).toHaveAttribute("data-state", "saving");
  letGo();
  await saved(ben);
  await expect(ben.locator(".smarts .toast"), "it is safe now").toHaveCount(0);
});

test("when the browser takes no words, their author is told to copy them, and they are kept once it does again", async ({ world, smart, open }) => {
  const ben = await open(world.ben);
  const context = ben.context();
  await openSmart(ben, smart);
  const mend = await diskIsFull(ben);
  await typeOffline(ben, "One.");
  await expect(ben.locator(".smarts .toast")).toContainText("Copy your text before you close this page.");
  await mend();
  await ben.keyboard.type(" Two.");
  await expect(ben.locator(".smarts .toast"), "this browser hasn’t agreed to keep it, so no day is named").toHaveText("Only in this browser. It’s saved as soon as you’re connected again. Do that soon, or copy your text.");
  await expect.poll(() => written(ben)).toEqual(["One. Two."]);
  await stored(ben);
  await ben.close();
  const again = await openTab(context);
  await openSmart(again, smart);
  await expect.poll(() => written(again), { timeout: 20_000 }).toEqual(["One. Two."]);
  await saved(again);
});

const lock = (world: World, smart: Smart, on: boolean) => ask(world.api, world.origin, "POST", `issues/${smart.task.id}/documents/${smart.key}/${on ? "lock" : "unlock"}`, {});

test("words typed without a connection wait while the document is locked: their author is told, and they go in when it opens again", async ({ world, smart, open }) => {
  const ada = await open(world.ada), ben = await open(world.ben);
  await openSmart(ada, smart);
  await openSmart(ben, smart);
  await toEndOf(ben, lines(ben).last());
  await ben.cut(true);
  await expect(ben.getByTestId("smart-save")).toHaveAttribute("data-state", "offline");
  await ben.keyboard.type("Typed on the train.");
  await expect.poll(() => written(ben)).toEqual(["Typed on the train."]);
  const context = ben.context();
  await stored(ben);
  await ben.close();

  await lock(world, smart, true);
  const again = await openTab(context);
  await openSmart(again, smart);
  await expect(again.getByTestId("smart-save")).toHaveAttribute("data-state", "reading");
  await expect(again.locator(".smarts .toast")).toContainText("isn’t saved yet");
  expect(await written(ada)).toEqual([""]);
  await lock(world, smart, false);
  for (const tab of [again, ada]) await expect.poll(() => written(tab), { timeout: 20_000 }).toEqual(["Typed on the train."]);
  await saved(again);
});

test("words that the browser can read only on a second try, while the document is locked, go in when it opens again", async ({ world, smart, open }) => {
  const ada = await open(world.ada), ben = await open(world.ben);
  const context = ben.context();
  await openSmart(ada, smart);
  await openSmart(ben, smart);
  await typeOffline(ben, "On disk.");
  await expect.poll(() => written(ben)).toEqual(["On disk."]);
  await stored(ben);
  const all = await waiting(ben);
  await ben.close();

  // He may write as he opens it, but his browser doesn't say what it kept. Then somebody locks it.
  const again = await openTab(context);
  const mend = await readsFail(again);
  await openSmart(again, smart);
  const state = again.getByTestId("smart-save"), notice = again.locator(".smarts .toast");
  await expect(state).toHaveAttribute("data-state", "partly", { timeout: 20_000 });
  await lock(world, smart, true);
  await expect(state).toHaveAttribute("data-state", "reading");
  await mend();
  await state.click();
  await again.getByTestId("smart-read-again").click();
  await expect(notice).toContainText("goes in as soon as you may write here again");

  // It opens again. Nothing has got to the server yet, so it isn't saved.
  const letGo = again.hold("push");
  await lock(world, smart, false);
  await expect.poll(() => written(again)).toEqual(["On disk."]);
  await expect(state, "not “Saved”").toHaveAttribute("data-state", "saving");
  expect(await waiting(again), "nothing is forgotten").toBe(all);
  letGo();
  await expect.poll(() => written(ada), { timeout: 20_000 }).toEqual(["On disk."]);
  await saved(again);
  await expect.poll(() => waiting(again)).toBe(0);
});

test("words typed in one tab go in from another that stays open, when the first is closed before they are saved", async ({ world, smart, open }) => {
  const ada = await open(world.ada), ben = await open(world.ben);
  const context = ben.context(), state = ben.getByTestId("smart-save");
  await openSmart(ada, smart);
  await openSmart(ben, smart);

  // The save is on its way when he closes the other tab.
  const other = await openTab(context);
  await openSmart(other, smart);
  other.hold("push");
  await toEndOf(other, lines(other).last());
  await other.keyboard.type("One.");
  await stored(other);
  await other.close();
  for (const tab of [ben, ada]) await expect.poll(() => written(tab)).toEqual(["One."]);
  await saved(ben);
  await expect.poll(() => waiting(ben)).toBe(0);

  // Both tabs are without a connection, and he closes only the document.
  const second = await openTab(context);
  await openSmart(second, smart);
  await ben.cut(true);
  await typeOffline(second, " Two.");
  await expect.poll(() => written(second)).toEqual(["One. Two."]);
  await stored(second);
  await second.getByRole("button", { name: "Close the document" }).click();
  await expect(second.locator(".smarts")).toHaveCount(0);
  await expect.poll(() => written(ben)).toEqual(["One. Two."]);
  await expect(state).toHaveAttribute("data-state", "offline");
  await expect(ben.locator(".smarts .toast")).toContainText("Only in this browser");
  await ben.cut(false);
  await expect.poll(() => written(ada), { timeout: 20_000 }).toEqual(["One. Two."]);
  await saved(ben);
  await expect.poll(() => waiting(ben)).toBe(0);
});

test("the warning to copy comes when the disk doesn't answer, and stays until the refused words themselves are kept", async ({ world, smart, open }) => {
  const ben = await open(world.ben);
  await openSmart(ben, smart);
  // The disk takes its turns when the test lets it. It refuses the first one.
  await ben.evaluate(() => {
    const store = IDBObjectStore.prototype, real = store.add, seen = new Map<IDBTransaction, number>();
    const disk = window as unknown as { begun: number; turns: number };
    disk.begun = disk.turns = 0;
    store.add = function (...of) {
      const turn = this.transaction;
      if (!seen.has(turn)) {
        const mine = seen.size + 1;
        seen.set(turn, disk.begun = mine);
        const wait = () => { if (disk.turns < mine) this.count().onsuccess = wait; else if (mine === 1) turn.abort(); };
        wait();
      }
      return real.apply(this, of);
    };
  });
  const begun = (turn: number) => expect.poll(() => ben.evaluate(() => (window as unknown as { begun: number }).begun)).toBe(turn);
  const letGo = () => ben.evaluate(() => { (window as unknown as { turns: number }).turns += 1; });
  const notice = ben.locator(".smarts .toast"), copy = "Copy your text before you close this page.";
  await typeOffline(ben, "1");
  await begun(1);
  await ben.keyboard.type("2"); // waits behind it
  await expect(notice, "the disk doesn't answer").toContainText(copy);
  await letGo();
  await begun(2);
  await ben.keyboard.type("3"); // takes the refused one along
  await letGo();
  await begun(3);
  await ben.getByTestId("smart-save").click();
  await expect(notice, "the first is still on its way").toContainText(copy);
  await letGo();
  await expect(notice).toContainText("Only in this browser");
  expect(await waiting(ben)).toBe(3);
  await ben.cut(false);
  await saved(ben);
  await expect.poll(() => waiting(ben)).toBe(0);
});

test("words of a closed tab come in beside words that the browser couldn't keep, and the warning to copy those stays", async ({ world, smart, open }) => {
  const ben = await open(world.ben), ada = await open(world.ada);
  const context = ben.context();
  const other = await openTab(context);
  await keepsForGood(ben);
  await openSmart(ben, smart);
  await openSmart(other, smart);
  await typeOffline(other, "Kept.");
  await stored(other);
  const kept = await waiting(other);

  // From now on the browser takes nothing more from this tab.
  const mend = await diskIsFull(ben);
  await typeOffline(ben, "At risk.");
  const notice = ben.locator(".smarts .toast"), copy = "Copy your text before you close this page.";
  await expect(notice).toContainText(copy);
  await other.close();
  for (const words of ["Kept.", "At risk."]) await expect.poll(async () => (await written(ben)).join()).toContain(words);
  await ben.getByTestId("smart-save").click();
  await expect(notice, "his own words are still only on this page").toContainText(copy);
  expect(await waiting(ben)).toBe(kept);

  // The browser takes words again, and the refused ones go along with the next. Now it can promise to keep them all.
  await mend();
  await toEndOf(ben, lines(ben).last());
  await ben.keyboard.type(" More.");
  await expect(notice).toContainText("Only in this browser until");
  const all = await written(ben);
  await stored(ben);
  await ben.close();
  const again = await openTab(context);
  await openSmart(again, smart);
  await openSmart(ada, smart);
  for (const tab of [again, ada]) await expect.poll(() => written(tab), { timeout: 20_000 }).toEqual(all);
  await saved(again);
  await expect.poll(() => waiting(again)).toBe(0);
});

test("a tab that is still open isn't taken for one that lost a piece of its words", async ({ world, smart, open }) => {
  const ben = await open(world.ben);
  const context = ben.context();
  await openSmart(ben, smart);
  await typeOffline(ben, "First.");
  await stored(ben);

  // The browser refuses one edit and takes the one behind it. The page itself still has both.
  await ben.evaluate(() => {
    const store = IDBObjectStore.prototype, real = store.add;
    let refuse = true;
    store.add = function (...of) {
      const request = real.apply(this, of);
      if (refuse) {
        refuse = false;
        const until = performance.now() + 500, transaction = this.transaction;
        const wait = () => { if (performance.now() < until) this.count().onsuccess = wait; else transaction.abort(); };
        wait();
      }
      return request;
    };
  });
  await ben.keyboard.type(" Second.");
  await expect(ben.locator(".smarts .toast")).toContainText("Copy your text before you close this page.");

  const other = await openTab(context);
  await openSmart(other, smart);
  await expect.poll(() => written(other)).toEqual(["First."]);
  await saved(other);
  await ben.cut(false);
  for (const tab of [ben, other]) {
    await expect.poll(() => written(tab), { timeout: 20_000 }).toEqual(["First. Second."]);
    await saved(tab);
  }
  await expect.poll(() => waiting(ben)).toBe(0);
});

test("a large text on a slow line is saved, and the connection isn't given up meanwhile", async ({ world, smart, open }) => {
  const count = (tab: Tab, kind: string) => tab.sent.filter(one => one === kind).length;
  const ada = await open(world.ada), ben = await open(world.ben);
  await openSmart(ada, smart);
  await openSmart(ben, smart);
  await toEndOf(ben, lines(ben).last());
  await saved(ben);
  // On such a line everything after the text waits behind it.
  const text = "All of the old plan. ".repeat(10_000).trim(), arrives = [ben.hold("push"), ben.hold("ping")];
  ben.sent.length = 0;
  await ben.evaluate(words => {
    const clipboardData = new DataTransfer();
    clipboardData.setData("text/plain", words);
    document.activeElement!.dispatchEvent(new ClipboardEvent("paste", { clipboardData, bubbles: true, cancelable: true }));
  }, text);
  await expect.poll(() => count(ben, "push")).toBe(1);
  // The page asks every 5 seconds whether the line is still there, and gives it 4 to answer. The third time, two answers are late.
  await expect.poll(() => count(ben, "ping"), { timeout: 30_000 }).toBeGreaterThanOrEqual(3);
  await expect(ben.getByTestId("smart-save")).toHaveAttribute("data-state", "saving");
  expect(count(ben, "pull"), "still the same connection").toBe(0);
  for (const arrive of arrives) arrive();
  await saved(ben);
  await expect.poll(async () => (await written(ada)).join("").length, { timeout: 20_000 }).toBe(text.length);
});

test("words the server never got wait for the person who typed them, also after a sign-out", async ({ world, smart, open }) => {
  // A browser that they share.
  const tab = await open(null), ada = await open(world.ada);
  const signIn = async (who: Account) => {
    await tab.getByLabel("Email").fill(who.email);
    await tab.getByLabel("Password").fill(who.password);
    await tab.getByRole("button", { name: "Sign In", exact: true }).click();
    await expect(tab.getByRole("button", { name: "Open account menu" })).toBeVisible({ timeout: 45_000 });
  };
  const signOut = async () => {
    await tab.getByRole("button", { name: "Open account menu" }).click();
    await tab.getByRole("button", { name: "Sign out" }).or(tab.getByRole("menuitem", { name: "Sign out" })).first().click();
    await expect(tab).toHaveURL(/\/auth/, { timeout: 30_000 });
  };
  await tab.goto(`${world.origin}/auth`);
  await signIn(world.ben);
  await openSmart(tab, smart);
  await openSmart(ada, smart);
  await toEndOf(tab, lines(tab).last());
  await tab.cut(true);
  await expect(tab.getByTestId("smart-save")).toHaveAttribute("data-state", "offline");
  await tab.keyboard.type("Only Ben may see this.");
  await expect.poll(() => written(tab)).toEqual(["Only Ben may see this."]);
  await signOut();
  await expect(smartIn(tab)).toHaveCount(0);
  await tab.cut(false);

  await signIn(world.ada);
  await openSmart(tab, smart);
  await saved(tab);
  await toEndOf(tab, lines(tab).last());
  await tab.keyboard.type("Ada was here.");
  await saved(tab);
  for (const one of [tab, ada]) await expect.poll(() => written(one), "nobody else gets them").toEqual(["Ada was here."]);

  await signOut();
  await signIn(world.ben);
  await openSmart(tab, smart);
  for (const one of [tab, ada]) await expect.poll(async () => (await written(one)).join(" "), { timeout: 20_000 }).toContain("Only Ben may see this.");
  expect((await written(tab)).join(" ")).toContain("Ada was here.");
  await saved(tab);
});

test("two people open a new document at the same moment: one of them begins it, and the other waits for a signal", async ({ world, smart, open }) => {
  const ada = await open(world.ada), ben = await open(world.ben);
  const count = (tab: Tab, kind: string) => tab.sent.filter(one => one === kind).length;
  const show = async (tab: Tab, which: Smart) => {
    await tab.goto(which.url);
    await tab.getByRole("link", { name: `Open ${which.key}.md` }).first().click();
  };
  // Ada's page has the first lines, and the server doesn't hear yet that they're done.
  let release = ada.hold("seeded");
  await show(ada, smart);
  await expect.poll(() => count(ada, "seeded")).toBe(1);
  await show(ben, smart);
  await expect.poll(() => count(ben, "seed")).toBe(1);
  // The page shows every 5 seconds that it is still there. Until the second time it has asked nothing again.
  await expect.poll(() => count(ben, "ping"), { timeout: 20_000 }).toBeGreaterThanOrEqual(2);
  expect(count(ben, "seed"), "one question, however long it takes").toBe(1);
  release();
  for (const tab of [ada, ben]) {
    await ready(tab);
    await expect(lines(tab), "the first lines are there once").toHaveCount(1);
  }

  // The same again, and this time whoever was to begin closes the tab.
  const another = await makeSmart(world);
  release = ada.hold("seeded");
  ada.sent.length = ben.sent.length = 0;
  await show(ada, another);
  await expect.poll(() => count(ada, "seeded")).toBe(1);
  await show(ben, another);
  await expect.poll(() => count(ben, "seed")).toBe(1);
  await ada.close();
  await ready(ben);
  expect(count(ben, "seed"), "asked once more, on the signal").toBe(2);
  await expect(lines(ben)).toHaveCount(1);
  await toEndOf(ben, lines(ben).last());
  await ben.keyboard.type("It works.");
  await saved(ben);
  release();
});

test("a new document that is locked for a moment, just as its first page opens, opens once it is unlocked", async ({ world, smart, open }) => {
  const ada = await open(world.ada);
  const release = ada.hold("seed");
  await ada.goto(smart.url);
  await ada.getByRole("link", { name: `Open ${smart.key}.md` }).first().click();
  await expect.poll(() => ada.sent.includes("seed")).toBe(true);
  await lock(world, smart, true);
  await expect.poll(() => ada.got.includes("may"), { timeout: 20_000 }).toBe(true);
  release();
  await expect.poll(() => ada.got.includes("seed")).toBe(true);
  await lock(world, smart, false);
  await ready(ada);
  await toEndOf(ada, lines(ada).last());
  await ada.keyboard.type("It works.");
  await saved(ada);
});

test("the documents' process ends suddenly: an open page loses no word, and a new one says so and opens by itself", async ({ world, smart, open }) => {
  const ada = await open(world.ada), ben = await open(world.ben);
  await openSmart(ben, smart);
  await toEndOf(ben, lines(ben).last());
  await ben.keyboard.type("Before.");
  await saved(ben);
  await ada.goto(smart.url);
  await expect(ada.getByRole("link", { name: `Open ${smart.key}.md` }).first()).toBeVisible();
  const asked: string[] = [];
  ada.on("request", request => { if (new URL(request.url()).pathname === `/api/smarts/${smart.id}`) asked.push(request.url()); });

  world.endSmartsProcess();
  await expect(ben.getByTestId("smart-save")).toHaveAttribute("data-state", "offline");
  await ben.keyboard.type(" And meanwhile.");
  await smartsAre(world, "starting");
  // The new process takes connections now, but it lets nobody in until the right to write of the one that ended has run out.
  await expect.poll(async () => (await world.api.get(`${world.origin}/api/instance/smarts/metrics`)).status(), { timeout: 20_000 }).toBe(200);
  await ada.getByRole("link", { name: `Open ${smart.key}.md` }).first().click();
  await expect(smartIn(ada).getByText("One moment")).toBeVisible();
  await smartsAre(world, "ready");
  await ready(ada);
  expect(asked, "it has asked for the document once").toHaveLength(1);
  await saved(ben);
  for (const tab of [ada, ben]) await expect.poll(() => written(tab), { timeout: 20_000 }).toEqual(["Before. And meanwhile."]);
});

test("words that have waited for 30 days are removed, also when nobody opens their document again", async ({ world, smart, open }) => {
  const ben = await open(world.ben);
  await openSmart(ben, smart);
  await toEndOf(ben, lines(ben).last());
  await ben.cut(true);
  await expect(ben.getByTestId("smart-save")).toHaveAttribute("data-state", "offline");
  await ben.keyboard.type("Forgotten.");
  await expect.poll(() => waiting(ben)).toBeGreaterThan(0);
  const context = ben.context();
  await ben.close();

  const now = Date.now();
  const another = await makeSmart(world);
  const later = await openTab(context);
  await later.clock.setSystemTime(now + 29 * DAY);
  await openSmart(later, another);
  await saved(later);
  expect(await waiting(later), "after 29 days they still wait").toBeGreaterThan(0);
  await later.clock.setSystemTime(now + 31 * DAY);
  await openSmart(later, another);
  await saved(later);
  await expect.poll(() => waiting(later), "after 31 days they are gone").toBe(0);
});

test("who may only read can't write and is told why, and who is removed is out at once", async ({ world, smart, open }) => {
  const ada = await open(world.ada), ben = await open(world.ben), vera = await open(world.vera);
  await openSmart(ada, smart);
  await toEndOf(ada, lines(ada).last());
  await ada.keyboard.type("For everybody here.");
  await saved(ada);
  await openSmart(vera, smart);
  await expect.poll(() => written(vera)).toEqual(["For everybody here."]);
  await expect(vera.getByTestId("smart-save")).toHaveAttribute("data-state", "reading");
  await lines(vera).last().click();
  await vera.keyboard.type("Not allowed.");
  await vera.getByTestId("smart-save").click();
  await expect(vera.locator(".smarts .toast")).not.toBeEmpty();
  expect(await written(vera)).toEqual(["For everybody here."]);
  const refused = await vera.request.post(`${world.origin}/api/issues/${smart.task.id}/smarts`, { headers: { Origin: world.origin }, data: { title: "Hers" } });
  expect(refused.status(), "the server refuses her too, without the page").toBe(403);

  await openSmart(ben, smart);
  const { members } = await ask(world.api, world.origin, "GET", `companies/${world.company.id}/members`);
  const ben1 = members.find((one: { user?: { email?: string } }) => one.user?.email === world.ben.email);
  await ask(world.api, world.origin, "POST", `companies/${world.company.id}/members/${ben1.id}/archive`, {});
  await expect(smartIn(ben)).toContainText("This document is closed to you now", { timeout: 15_000 });
  await expect(smartIn(ben)).not.toContainText("For everybody here.");
  expect(await written(ada)).toEqual(["For everybody here."]);
  await ask(world.api, world.origin, "PATCH", `companies/${world.company.id}/members/${ben1.id}`, { status: "active" });
});

test("who loses access while the connection is down is out too: removed, signed out elsewhere, somebody else signed in, or the document deleted", async ({ world, smart, open, playwright }) => {
  const closed = async (tab: Tab, why: string) => {
    await expect(smartIn(tab)).toContainText("This document is closed to you now", { timeout: 15_000 });
    await expect(smartIn(tab)).toContainText(why);
    await expect(smartIn(tab)).not.toContainText("For the team only.");
  };
  const ada = await open(world.ada), ben = await open(world.ben);
  await openSmart(ada, smart);
  await toEndOf(ada, lines(ada).last());
  await ada.keyboard.type("For the team only.");
  await saved(ada);
  await openSmart(ben, smart);
  await expect.poll(() => written(ben)).toEqual(["For the team only."]);

  // The documents' process ends, and before it is back Ben is removed.
  const { members } = await ask(world.api, world.origin, "GET", `companies/${world.company.id}/members`);
  const ben1 = members.find((one: { user?: { email?: string } }) => one.user?.email === world.ben.email);
  world.endSmartsProcess();
  await ask(world.api, world.origin, "POST", `companies/${world.company.id}/members/${ben1.id}/archive`, {});
  try { await closed(ben, "can't open the task"); }
  finally { await ask(world.api, world.origin, "PATCH", `companies/${world.company.id}/members/${ben1.id}`, { status: "active" }); }
  await smartsAre(world, "ready");
  await saved(ada);

  // A sign-in of his own for this browser, which is then ended from elsewhere.
  const laptop = await open(null);
  const signIn = (who: Account) => ask(laptop.request, world.origin, "POST", "auth/sign-in/email", { email: who.email, password: who.password });
  const openAndCut = async () => {
    await laptop.cut(false);
    await openSmart(laptop, smart);
    await laptop.cut(true);
    await expect(laptop.getByTestId("smart-save")).toHaveAttribute("data-state", "offline");
  };
  await signIn(world.ben);
  await openAndCut();
  const elsewhere = await playwright.request.newContext({ storageState: await laptop.context().storageState() });
  await ask(elsewhere, world.origin, "POST", "auth/sign-out", {});
  await elsewhere.dispose();
  await closed(laptop, "You're signed out of Paperclip.");
  await signIn(world.ben);
  await openAndCut();
  await signIn(world.ada);
  await closed(laptop, "Somebody else has signed in in this browser.");

  await ada.cut(true);
  await expect(ada.getByTestId("smart-save")).toHaveAttribute("data-state", "offline");
  await ask(world.api, world.origin, "DELETE", `issues/${smart.task.id}/documents/${smart.key}`);
  await closed(ada, "This document doesn't exist");
});

test("a document can be deleted just as its last finished version is being saved", async ({ world, smart, open }) => {
  const ada = await open(world.ada);
  await openSmart(ada, smart);
  await toEndOf(ada, lines(ada).last());
  await ada.keyboard.type("The last words.");
  await saved(ada);
  await ada.close();
  const sql = createRequire(path.resolve("packages/db/package.json"))("postgres")(world.databaseUrl, { max: 2 });
  try {
    await expect.poll(async () => (await sql`select id from smart_versions where document_id = ${smart.id} and revision_id is not null`).length, { timeout: 30_000 }).toBeGreaterThan(0);
    let deleting!: Promise<unknown>;
    // What saving a version locks, in its order: the task, the version, the document. The delete comes in between.
    await sql.begin(async (tx: typeof sql) => {
      await tx`select id from issues where id = ${smart.task.id} for no key update`;
      await tx`select id from smart_versions where document_id = ${smart.id} for update`;
      deleting = ask(world.api, world.origin, "DELETE", `issues/${smart.task.id}/documents/${smart.key}`);
      deleting.catch(() => {});
      await expect.poll(async () => (await sql`select pid from pg_stat_activity where datname = current_database() and wait_event_type = 'Lock'`).length, { timeout: 15_000 }).toBeGreaterThan(0);
      await tx`update documents set updated_at = updated_at where id = ${smart.id}`;
    });
    await deleting;
  } finally {
    await sql.end();
  }
});

test("without a connection, and with the database away for a moment, nobody is thrown out", async ({ world, smart, open }) => {
  const ben = await open(world.ben);
  await openSmart(ben, smart);
  await toEndOf(ben, lines(ben).last());
  await ben.keyboard.type("Before.");
  await saved(ben);
  const answers = new Set<number>();
  ben.on("response", one => { if (new URL(one.url()).pathname === `/api/smarts/${smart.id}`) answers.add(one.status()); });
  await ben.cut(true);
  await expect(ben.getByTestId("smart-save")).toHaveAttribute("data-state", "offline");
  const database = new URL(world.databaseUrl), name = database.pathname.slice(1);
  database.pathname = "/postgres";
  const sql = createRequire(path.resolve("packages/db/package.json"))("postgres")(database.href, { max: 1 });
  try {
    await sql.unsafe(`alter database "${name}" allow_connections false`);
    await sql`select pg_terminate_backend(pid) from pg_stat_activity where datname = ${name}`;
    await ben.keyboard.type(" And meanwhile.");
    await expect.poll(() => [...answers], { message: "neither yes nor no", timeout: 20_000 }).toContain(503);
  } finally {
    await sql.unsafe(`alter database "${name}" allow_connections true`);
    await sql.end();
  }
  await smartsAre(world, "ready");
  await ben.cut(false);
  await saved(ben);
  expect(await written(ben)).toEqual(["Before. And meanwhile."]);
  expect([...answers].filter(status => ![200, 503].includes(status))).toEqual([]);
});

test("a card, a table or a piece of HTML with pictures of another site asks nobody for them", async ({ world, smart, open }) => {
  const ada = await open(world.ada);
  const outside: string[] = [];
  // Whatever would leave is written down and stopped here.
  await ada.route(url => url.protocol.startsWith("http") && url.origin !== world.origin, route => { outside.push(route.request().url()); return route.abort(); });
  await openSmart(ada, smart);
  // No menu here makes them. A document that was brought over from AFFiNE may have them.
  await ada.locator(".smarts .live editor-host").evaluate(host => {
    const { store } = host as unknown as { store: { getBlocksByFlavour(kind: string): { model: { id: string } }[]; addBlock(kind: string, props: object, parent: string): string; updateBlock(id: string, props: object): void } };
    const note = store.getBlocksByFlavour("affine:note")[0]!.model.id, at = "https://pictures.invalid/";
    store.addBlock("affine:bookmark", { url: `${at}card`, title: "A card", icon: `${at}icon.png`, image: `${at}image.png` }, note);
    store.addBlock("affine:bookmark", { url: `${at}other`, title: "Another card", icon: `${at}api/worker/image-proxy?url=icon`, image: `${at}api/worker/image-proxy?url=image` }, note);
    store.addBlock("affine:embed-github", { url: "https://github.com/made-up/thing/pull/1", owner: "made-up", repo: "thing", githubType: "pr", githubId: "1", title: "A change", image: `${at}change.png` }, note);
    store.addBlock("affine:embed-html", { html: `<h1>A page</h1><img src="${at}html.png">` }, note);
    const table = store.addBlock("affine:database", { views: [], columns: [], cells: {} }, note), row = store.addBlock("affine:paragraph", {}, table);
    store.updateBlock(table, {
      columns: [{ id: "name", type: "title", name: "Name", data: {} }, { id: "face", type: "image", name: "Face", data: {} }],
      cells: { [row]: { face: { columnId: "face", value: `${at}face.png` } } },
      views: [{ id: "all", name: "All", mode: "table", columns: [{ id: "name" }, { id: "face" }], filter: { type: "group", op: "and", conditions: [] }, header: { titleColumn: "name", iconColumn: "face" } }],
    });
  });
  await saved(ada);
  const pictures = ada.locator(".smarts .live").locator("affine-bookmark, affine-embed-github-block").locator("img");
  await expect(pictures).toHaveCount(5);
  await expect.poll(() => pictures.evaluateAll(all => all.every(one => (one as HTMLImageElement).complete))).toBe(true);
  await expect(ada.locator(".smarts .live affine-database affine-database-image-cell").first()).toHaveText("https://pictures.invalid/face.png");
  const html = ada.locator(".smarts .live affine-embed-html-block");
  await html.scrollIntoViewIfNeeded();
  await expect(html).toContainText("A piece of HTML. It isn’t shown here.");
  // Such a frame is a process of its own in the browser, and what it asks for isn't seen here. So there must be none.
  await expect(html.locator("iframe")).toHaveCount(0);
  expect(outside).toEqual([]);
});

test("an older version opens from the history and comes back", async ({ world, smart, open }) => {
  const ada = await open(world.ada), ben = await open(world.ben);
  await openSmart(ada, smart);
  await toEndOf(ada, lines(ada).last());
  await ada.keyboard.type("The plan.");
  await saved(ada);
  await madeAWhileAgo(world, smart);
  await openSmart(ben, smart);
  await toEndOf(ben, lines(ben).last());
  await ben.keyboard.type(" Changed by Ben.");
  await saved(ben);
  await expect.poll(() => written(ada)).toEqual(["The plan. Changed by Ben."]);

  await ada.getByTestId("smart-history").click();
  const versions = ada.locator(".smarts .version");
  await expect(versions.first()).toContainText("Now");
  await expect(versions).toHaveCount(2);
  await expect(versions.first()).toContainText("Ben Example");
  await versions.last().click();
  await expect(ada.locator(".smarts .past")).toContainText("The plan.");
  await expect(ada.locator(".smarts .past")).not.toContainText("Changed by Ben.");
  await ada.getByTestId("smart-restore").click();
  for (const tab of [ada, ben]) await expect.poll(() => written(tab)).toEqual(["The plan."]);
  await saved(ada);
});

const versionsOf = (tab: Page) => tab.locator(".smarts .version");
async function openHistory(tab: Page) {
  const panel = tab.locator(".smarts .panel");
  if (await panel.count()) await panel.getByRole("button", { name: "Close" }).click();
  await tab.getByTestId("smart-history").click();
  await expect(versionsOf(tab).first()).toContainText("Now");
}
/** The bar over an older version leaves its title free. */
const titleIsFree = (tab: Page) => expect.poll(async () => {
  const [bar, title] = await Promise.all([tab.locator(".smarts .oldbar"), tab.locator(".smarts .past doc-title rich-text")].map(part => part.boundingBox()));
  return Math.round(title!.y - bar!.y - bar!.height);
}).toBeGreaterThan(0);
/** The words on the page that carry a comment. */
const wordsWithComment = (tab: Page) => tab.locator(".smarts .live editor-host").evaluate(host =>
  (host as unknown as { store: { getAllModels(): { text?: { toDelta(): { insert: string; attributes?: object }[] } }[] } }).store.getAllModels()
    .flatMap(model => model.text?.toDelta() ?? []).filter(part => Object.keys(part.attributes ?? {}).some(key => key.startsWith("comment-"))).map(part => part.insert));
async function commentOn(tab: Page, line: Locator, words: string, comment: string) {
  const from = (await line.innerText()).indexOf(words);
  await line.click();
  await tab.keyboard.press("Home");
  await cursorAt(line, 0);
  for (let n = 1; n <= from; n += 1) {
    await tab.keyboard.press("ArrowRight");
    await cursorAt(line, n);
  }
  for (let n = 1; n <= words.length; n += 1) {
    await tab.keyboard.press("Shift+ArrowRight");
    await cursorAt(line, from, n);
  }
  await tab.locator("editor-toolbar editor-icon-button[aria-label*='omment' i]").first().click();
  await tab.getByTestId("smart-comment-text").last().fill(comment);
  await tab.keyboard.press("Enter");
  await expect(tab.locator(".smarts .panel")).toContainText(comment);
}

test("an older version and the one it replaced can both come back within the same minutes, with each comment on its words", async ({ world, smart, open }) => {
  const ada = await open(world.ada), ben = await open(world.ben);
  await openSmart(ada, smart);
  await openHistory(ada);
  await expect(versionsOf(ada), "a new document has only what is there now").toHaveCount(1);
  await ada.locator(".smarts .panel").getByRole("button", { name: "Close" }).click();
  await toEndOf(ada, lines(ada).last());
  await ada.keyboard.type("The plan is for Tuesday.");
  await commentOn(ada, lines(ada).first(), "plan", "Which one?");
  await saved(ada);
  await madeAWhileAgo(world, smart);

  await openSmart(ben, smart);
  await toEndOf(ben, lines(ben).last());
  await ben.keyboard.type(" The party is on Friday.");
  await commentOn(ben, lines(ben).first(), "party", "Who comes?");
  await saved(ben);
  const old = ["The plan is for Tuesday."], both = ["The plan is for Tuesday. The party is on Friday."];
  await expect.poll(() => written(ada)).toEqual(both);

  await openHistory(ada);
  await expect(versionsOf(ada)).toHaveCount(2);
  await versionsOf(ada).last().click();
  await expect(ada.locator(".smarts .past")).not.toContainText("party");
  await titleIsFree(ada);
  await ada.getByTestId("smart-restore").click();
  for (const tab of [ada, ben]) {
    await expect.poll(() => written(tab)).toEqual(old);
    await expect.poll(() => wordsWithComment(tab)).toEqual(["plan"]);
  }
  await expect(ben.locator(".smarts .panel"), "a comment whose words are gone stays in the list").toContainText("Who comes?");
  await saved(ada);

  await openHistory(ada);
  await expect(versionsOf(ada), "what it replaced has a place of its own").toHaveCount(3);
  await expect(versionsOf(ada).nth(1)).toContainText("Ben Example");
  await versionsOf(ada).nth(1).click();
  await expect(ada.locator(".smarts .past")).toContainText("The party is on Friday.");
  await ada.getByTestId("smart-restore").click();
  for (const tab of [ada, ben]) {
    await expect.poll(() => written(tab)).toEqual(both);
    await expect.poll(() => wordsWithComment(tab), "both are on their words again").toEqual(["plan", "party"]);
  }
  await openHistory(ada);
  await versionsOf(ada).last().click();
  await ada.getByTestId("smart-restore").click();
  await expect.poll(() => written(ben)).toEqual(old);
  await saved(ada);

  // Whoever may only read sees the versions, and can't bring one back.
  const vera = await open(world.vera);
  await openSmart(vera, smart);
  await openHistory(vera);
  await versionsOf(vera).nth(1).click();
  await expect(vera.locator(".smarts .past")).toContainText("The party is on Friday.");
  await expect(vera.getByRole("button", { name: "Back to now" })).toBeVisible();
  await expect(vera.getByTestId("smart-restore")).toHaveCount(0);

  // Everybody goes. What agents and the ordinary view read is the older version, and what it replaced is there too.
  for (const tab of [ada, ben, vera]) await tab.goto("about:blank");
  const revisions = async () => (await ask(world.api, world.origin, "GET", `issues/${smart.task.id}/documents/${smart.key}/revisions`)).map((one: { body: string }) => one.body.trim());
  await expect.poll(revisions, { timeout: 20_000 }).toEqual([old[0], both[0], old[0], both[0], ""]);
});

test("without a connection nothing is restored, and the page says so; what is typed meanwhile stays", async ({ world, smart, open }) => {
  const ada = await open(world.ada);
  await openSmart(ada, smart);
  await toEndOf(ada, lines(ada).last());
  await ada.keyboard.type("One.");
  await saved(ada);
  await madeAWhileAgo(world, smart);
  await ada.keyboard.type(" Two.");
  await saved(ada);
  await openHistory(ada);
  await versionsOf(ada).last().click();
  await expect(ada.locator(".smarts .past")).toContainText("One.");

  await ada.cut(true);
  await expect(ada.getByTestId("smart-save")).toHaveAttribute("data-state", "offline");
  await ada.getByTestId("smart-restore").click();
  await expect(ada.locator(".smarts .toast")).toContainText("nothing was restored");
  await ada.getByRole("button", { name: "Back to now" }).click();
  await toEndOf(ada, lines(ada).last());
  await ada.keyboard.type(" Three.");
  await ada.cut(false);
  await saved(ada);
  const ben = await open(world.ben);
  await openSmart(ben, smart);
  for (const tab of [ada, ben]) expect(await written(tab)).toEqual(["One. Two. Three."]);

  await openHistory(ada);
  await versionsOf(ada).last().click();
  await ada.getByTestId("smart-restore").click();
  for (const tab of [ada, ben]) await expect.poll(() => written(tab), "with a connection it comes back").toEqual(["One."]);
});

test("a connection that breaks around Restore brings nothing back later: before anybody noticed, and just as it is saved", async ({ world, smart, open }) => {
  const ada = await open(world.ada);
  await openSmart(ada, smart);
  await toEndOf(ada, lines(ada).last());
  await ada.keyboard.type("One.");
  await saved(ada);
  await madeAWhileAgo(world, smart);
  await ada.keyboard.type(" Two.");
  await saved(ada);
  const look = async () => {
    await openHistory(ada);
    await versionsOf(ada).last().click();
    await expect(ada.locator(".smarts .past")).not.toContainText("Two.");
  };
  const comesBack = async (arrives: (() => void)[]) => {
    await ada.cut(true);
    await expect(ada.getByTestId("smart-save")).toHaveAttribute("data-state", "offline");
    for (const arrive of arrives) arrive(); // the line is gone, so this reaches nobody
    await ada.context().setOffline(false);
    await ada.cut(false);
    await saved(ada);
    const ben = await open(world.ben);
    await openSmart(ben, smart);
    for (const tab of [ada, ben]) expect(await written(tab)).toEqual(["One. Two."]);
    await ben.close();
  };

  // The network is dead, and the page still takes its connection for open.
  await look();
  const dead = [ada.hold("push"), ada.hold("ping")];
  await ada.context().setOffline(true);
  await ada.getByTestId("smart-restore").click();
  await expect(ada.getByTestId("smart-restore")).toBeDisabled();
  await expect(ada.locator(".smarts .toast")).toContainText("nothing was restored");
  expect(await written(ada)).toEqual(["One. Two."]);
  await comesBack(dead);

  // The service has just answered, and then the line breaks with the older version on it.
  await look();
  const push = ada.hold("push");
  ada.sent.length = 0;
  await ada.getByTestId("smart-restore").click();
  await expect.poll(() => ada.sent.includes("push")).toBe(true);
  expect(await written(ada), "nobody sees it before it is saved").toEqual(["One. Two."]);
  await ada.context().setOffline(true);
  await ada.cut(true);
  await expect(ada.locator(".smarts .toast")).toContainText("isn’t certain");
  await comesBack([push]);

  await look();
  await ada.getByTestId("smart-restore").click();
  await expect.poll(() => written(ada), "with a connection it comes back").toEqual(["One."]);
  await ada.keyboard.press("Escape");
  await lines(ada).last().click();
  await ada.keyboard.press("ControlOrMeta+z");
  await expect.poll(() => written(ada), "and can be undone").toEqual(["One. Two."]);
  await saved(ada);
});

/** How often an older version was brought back. */
async function restoresOf(world: World, smart: Smart): Promise<number> {
  const sql = createRequire(path.resolve("packages/db/package.json"))("postgres")(world.databaseUrl, { max: 1 });
  try {
    return (await sql`select count(*)::int as n from smart_updates where document_id = ${smart.id} and op_id like 'restore:%'`)[0].n;
  } finally {
    await sql.end();
  }
}

test("an older version is saved and its page never hears of it: the comments are on their words all the same, and it doesn't come back twice", async ({ world, smart, open }) => {
  const ada = await open(world.ada), ben = await open(world.ben);
  await openSmart(ada, smart);
  await toEndOf(ada, lines(ada).last());
  await ada.keyboard.type("One is here. Gone soon.");
  await saved(ada);
  await madeAWhileAgo(world, smart);
  for (let n = 0; n < " Gone soon.".length; n += 1) await ada.keyboard.press("Backspace");
  await ada.keyboard.type(" Two.");
  await commentOn(ada, lines(ada).first(), "One", "Which one?");
  await saved(ada);
  await openSmart(ben, smart);
  await expect.poll(() => wordsWithComment(ben)).toEqual(["One"]);
  const old = ["One is here. Gone soon."], newer = ["One is here. Two."];
  const restores = async (tab: Tab, version: number) => {
    await openHistory(tab);
    await versionsOf(tab).nth(version).click();
    await expect(tab.locator(".smarts .past")).toBeVisible();
    tab.loseAnswerTo("restore:");
    await tab.getByTestId("smart-restore").click();
  };
  const everybodySees = async (text: string[], tabs: Tab[]) => {
    for (const tab of tabs) {
      await expect.poll(() => written(tab)).toEqual(text);
      await expect.poll(() => wordsWithComment(tab)).toEqual(["One"]);
    }
  };

  // The answer is lost with the line.
  await restores(ada, 1);
  await everybodySees(old, [ben]);
  await ada.cut(true);
  await expect(ada.locator(".smarts .toast")).toContainText("isn’t certain");
  ada.loseAnswerTo("nothing");
  const edits = () => restoresOf(world, smart);
  expect(await edits()).toBe(1);
  await ada.cut(false);
  await expect(ada.getByTestId("smart-save")).not.toHaveAttribute("data-state", "offline");
  await ada.getByTestId("smart-restore").click(); // at once, perhaps before the page has caught up
  await expect(ada.locator(".smarts .oldbar")).toHaveCount(0);
  await saved(ada);
  await everybodySees(old, [ada, ben]);
  expect(await edits(), "it was there already").toBe(1);

  // The tab is closed before the answer.
  await restores(ada, 1);
  await everybodySees(newer, [ben]);
  await ada.close();
  await toEndOf(ben, lines(ben).last());
  await ben.keyboard.type(" Three.");
  await saved(ben);
  const fresh = await open(world.ada);
  await openSmart(fresh, smart);
  await everybodySees([`${newer[0]} Three.`], [ben, fresh]);
});

test("a NUL character out of an odd paste, in the text that an older version replaced, keeps nothing from agents and no lock from closing", async ({ world, smart, open }) => {
  const ada = await open(world.ada);
  await openSmart(ada, smart);
  await toEndOf(ada, lines(ada).last());
  await ada.keyboard.type("One.");
  await saved(ada);
  await madeAWhileAgo(world, smart);
  await ada.keyboard.insertText(" Two\u0000.");
  await saved(ada);
  await openHistory(ada);
  await versionsOf(ada).last().click();
  await ada.getByTestId("smart-restore").click();
  await expect.poll(() => written(ada)).toEqual(["One."]);
  await ada.locator(".smarts .panel").getByRole("button", { name: "Close" }).click();
  await toEndOf(ada, lines(ada).last());
  await ada.keyboard.type(" Clean.");
  await saved(ada);
  await lock(world, smart, true);
  const { body } = await ask(world.api, world.origin, "GET", `issues/${smart.task.id}/documents/${smart.key}`);
  expect(body.trim()).toBe("One. Clean.");
});

test("with the switch off, documents open as before and nothing of the editor is loaded", async ({ world, smart, open }) => {
  await ask(world.api, world.origin, "PUT", `issues/${smart.task.id}/documents/notes`, { title: "Notes", format: "markdown", body: "# Notes\n\nAn ordinary document." });
  const ada = await open(world.ada);
  const editorFiles: string[] = [];
  ada.on("request", request => { if (/smarts-editor|open-smart/.test(request.url())) editorFiles.push(request.url()); });
  const openNotes = async () => {
    await ada.goto(smart.url);
    await ada.getByRole("link", { name: "Open notes.md" }).first().click();
    await expect(ada.getByText("An ordinary document.").first()).toBeVisible();
    await expect(smartIn(ada)).toHaveCount(0);
  };
  await openNotes();
  expect(editorFiles, "an ordinary document needs no editor, with the switch on").toEqual([]);

  await openSmart(ada, smart);
  expect(editorFiles.length, "it comes with the first Smart").toBeGreaterThan(0);
  const settings = await open(world.ada);
  await settings.goto(`${world.origin}/${world.company.issuePrefix}/company/settings/instance/experimental`);
  const toggle = settings.getByRole("switch", { name: "Toggle Smarts experimental setting" });
  await expect(toggle).toHaveAttribute("aria-checked", "true");
  await toggle.click();
  await smartsAre(world, "off");
  try {
    await expect(smartIn(ada), "an open one closes and says so").toContainText("Smarts are off", { timeout: 15_000 });
    await openNotes();
    editorFiles.length = 0;
    await ada.goto(smart.url);
    await ada.getByRole("link", { name: `Open ${smart.key}.md` }).first().click();
    await expect(ada.getByText("Revision 1", { exact: false }).first(), "today's view").toBeVisible();
    await expect(smartIn(ada)).toHaveCount(0);
    expect(editorFiles).toEqual([]);
    // Somebody with an old link, in a browser that has never seen the switch on.
    const other = await open(world.ben);
    other.on("request", request => { if (/smarts-editor|open-smart/.test(request.url())) editorFiles.push(request.url()); });
    await other.goto(`${smart.url}?smart=${smart.id}`);
    await expect(other.getByRole("link", { name: `Open ${smart.key}.md` }).first()).toBeVisible();
    await expect(smartIn(other)).toHaveCount(0);
    expect(editorFiles).toEqual([]);
  } finally {
    await switchSmarts(world, true);
  }
});

test("in the app's classic frame a document opens too, on a phone and by its address", async ({ world, smart, open }) => {
  const phone = await open(world.ada, iphone), ben = await open(world.ben);
  const streamlined = async (on: boolean) => {
    await ask(world.api, world.origin, "PATCH", "instance/settings/experimental", { enableStreamlinedUi: on });
    for (const tab of [phone, ben]) await ask(tab.request, world.origin, "PUT", `companies/${world.company.id}/workspace-preferences/me`, { coordinatorWorkspaceEnabled: on });
  };
  await streamlined(false);
  try {
    await phone.goto(smart.url);
    await phone.getByRole("link", { name: `Open ${smart.key}.md` }).first().tap();
    await ready(phone);
    await expect.poll(() => smartIn(phone).boundingBox()).toEqual({ x: 0, y: 0, ...iphone.viewport });
    await phone.getByRole("button", { name: "Back", exact: true }).tap();
    await expect(smartIn(phone)).toHaveCount(0);

    await ben.goto(`${world.origin}/${world.company.issuePrefix}/issues?smart=${smart.id}`);
    await ready(ben);
    await expect.poll(() => smartIn(ben).boundingBox()).toEqual({ x: 0, y: 0, width: 1440, height: 900 });
  } finally {
    await streamlined(true);
  }
});

const phones: [string, BrowserContextOptions][] = [
  ["an Android phone", { ...android, viewport: { width: 440, height: 800 }, screen: { width: 440, height: 800 } }],
  ["an Android phone with its keyboard open", { ...android, viewport: { width: 412, height: 480 }, screen: { width: 412, height: 480 } }],
  ["an iPhone", iphone],
];
for (const [phone, options] of [phones[0]!, phones[2]!]) {
  test(`on ${phone} an older version comes back from the menu, and so does the one it replaced`, async ({ world, smart, open }) => {
    const ben = await open(world.ben);
    await openSmart(ben, smart);
    await toEndOf(ben, lines(ben).last());
    await ben.keyboard.type("Before.");
    await saved(ben);
    await madeAWhileAgo(world, smart);
    await ben.keyboard.type(" And after.");
    await saved(ben);

    const ada = await open(world.ada, options);
    await ada.goto(smart.url);
    await ada.getByRole("link", { name: `Open ${smart.key}.md` }).first().tap();
    await ready(ada);
    const bringBack = async (version: number, text: string) => {
      await ada.getByRole("button", { name: "More", exact: true }).tap();
      await ada.getByRole("menuitem", { name: "History" }).tap();
      await versionsOf(ada).nth(version).tap();
      await expect.poll(() => written(ada, ".past")).toEqual([text]);
      await titleIsFree(ada);
      await expect(ada.locator(".smarts .panel"), "the list makes room").toHaveCount(0);
      await ada.getByTestId("smart-restore").tap();
      for (const tab of [ada, ben]) await expect.poll(() => written(tab)).toEqual([text]);
      await saved(ada);
    };
    await bringBack(1, "Before.");
    await bringBack(1, "Before. And after.");
  });
}
for (const [phone, options] of phones) {
  test(`on ${phone} a document covers the conversation, and every word and "/" arrives`, async ({ world, smart, open }) => {
    const ada = await open(world.ada, options);
    await ada.goto(smart.url);
    await ada.getByRole("link", { name: `Open ${smart.key}.md` }).first().tap();
    await ready(ada);
    await expect.poll(() => smartIn(ada).boundingBox()).toEqual({ x: 0, y: 0, ...options.viewport });

    // An iPhone puts in letter by letter. An Android keyboard keeps the word open while its letters come, and then puts it in as a whole.
    const keyboard = await ada.context().newCDPSession(ada);
    const type = async (word: string) => {
      if (phone === "an iPhone") {
        for (const letter of word) await keyboard.send("Input.insertText", { text: letter });
        return;
      }
      for (let n = 1; n <= word.length; n += 1) await keyboard.send("Input.imeSetComposition", { text: word.slice(0, n), selectionStart: n, selectionEnd: n });
      await keyboard.send("Input.insertText", { text: word });
    };
    await lines(ada).last().tap();
    await cursorAt(lines(ada).last(), 0);
    await type("Hello");
    await expect.poll(() => written(ada), "the first word of an empty line").toEqual(["Hello"]);
    await cursorAt(lines(ada).last(), 5);
    for (const at of [4, 3]) {
      await ada.keyboard.press("ArrowLeft");
      await cursorAt(lines(ada).last(), at);
    }
    await type("XY");
    await expect.poll(() => written(ada), "a word in the middle takes nothing away").toEqual(["HelXYlo"]);

    const title = ada.locator(".smarts .live doc-title rich-text");
    await title.tap();
    await ada.keyboard.press("End");
    await expect.poll(() => title.evaluate(el => (el as unknown as { inlineEditor: { getInlineRange(): object | null } }).inlineEditor.getInlineRange())).toEqual({ index: smart.title.length, length: 0 });
    await type(" one");
    await expect(title).toHaveText(`${smart.title} one`);

    await newLine(ada);
    await type("/");
    await expect(slashMenu(ada).first()).toBeVisible();
    await expect.poll(() => written(ada)).toEqual(["HelXYlo", "/"]);
    await slashMenu(ada).filter({ hasText: "Heading 1" }).first().tap();
    await expect(ada.locator("affine-slash-menu")).toHaveCount(0);
    await expect(ada.locator(".smarts .live affine-paragraph .h1")).toHaveCount(1);
    await expect.poll(() => written(ada)).toEqual(["HelXYlo", ""]);
    await saved(ada);

    await ada.getByRole("button", { name: "Back", exact: true }).tap();
    await expect(smartIn(ada)).toHaveCount(0);
    await expect(ada).not.toHaveURL(/smart=/);
    await expect(ada.getByRole("link", { name: `Open ${smart.key}.md` }).first()).toBeVisible();
  });
}
