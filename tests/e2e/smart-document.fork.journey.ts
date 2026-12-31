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
type World = { origin: string; databaseUrl: string; endSmartsProcess: () => void; company: { id: string; issuePrefix: string }; ada: Account; ben: Account; vera: Account; api: APIRequestContext };
type Smart = { id: string; key: string; title: string; task: { id: string; identifier: string }; url: string };
type Tab = Page & {
  /** While it is cut, nothing of a document gets to the server or back. */
  cut: (on: boolean) => Promise<void>;
  /** What the page has sent over the live connection, by kind. */
  sent: string[];
  /** Keeps this kind of message back from here on, on its way to the server. The returned function lets them go. */
  hold: (kind: string) => () => void;
};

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
      PAPERCLIP_UI_DEV_MIDDLEWARE: "false", BETTER_AUTH_SECRET: randomUUID(),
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
      const world: World = { origin, databaseUrl, endSmartsProcess, company, ada, ben: await join("Ben Example", "operator"), vera: await join("Vera Example", "viewer"), api };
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
async function makeSmart(world: World): Promise<Smart> {
  const title = "Launch week";
  const task = await ask(world.api, world.origin, "POST", `companies/${world.company.id}/issues`, { title: `Plan ${randomUUID().slice(0, 8)}`, status: "backlog" });
  const made = await ask(world.api, world.origin, "POST", `issues/${task.id}/smarts`, { title });
  return { id: made.id, key: made.key, title, task, url: `${world.origin}/${world.company.issuePrefix}/issues/${task.identifier}` };
}

/** The live connection goes to the real server; only the wire can be cut. */
async function openTab(context: BrowserContext): Promise<Tab> {
  const tab = await context.newPage();
  let cut = false;
  const sent: string[] = [], held = new Map<string, (() => void)[]>();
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
    server.onMessage(message => { if (!cut) page.send(message); });
  });
  return Object.assign(tab, { sent, hold: (kind: string) => {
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
const written = (tab: Page) => tab.locator(".smarts .live editor-host").evaluate(host =>
  (host as unknown as { store: { getBlocksByFlavour(kind: string): { model: { text: object } }[] } }).store.getBlocksByFlavour("affine:paragraph").map(block => String(block.model.text)));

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
  await ben.evaluate(async () => {
    const canvas = new OffscreenCanvas(240, 120), brush = canvas.getContext("2d")!;
    brush.fillStyle = "#27a";
    brush.fillRect(0, 0, 240, 120);
    const clipboardData = new DataTransfer();
    clipboardData.items.add(new File([await canvas.convertToBlob()], "sea.png", { type: "image/png" }));
    document.activeElement!.dispatchEvent(new ClipboardEvent("paste", { clipboardData, bubbles: true, cancelable: true }));
  });
  await expect.poll(() => ada.locator(".smarts .live affine-image img").evaluateAll(all => all.map(one => (one as HTMLImageElement).naturalWidth)), { timeout: 20_000 }).toEqual([240]);
  const attached = await ask(world.api, world.origin, "GET", `issues/${smart.task.id}/attachments`);
  expect(attached.map((one: { contentType: string }) => one.contentType), "the picture is the task's attachment").toEqual(["image/png"]);

  await saved(ben);
  await ada.reload();
  await ready(ada);
  await expect.poll(async () => (await written(ada)).slice(0, 2), "after a reload it is all there").toEqual(both);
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
    const busy = () => {
      const turn = database.transaction("unsaved", "readwrite"), until = performance.now() + 150;
      const again = () => { if (performance.now() < until) turn.objectStore("unsaved").count().onsuccess = again; };
      again();
      turn.oncomplete = busy;
    };
    busy();
  });

  await toEndOf(ben, lines(ben).last());
  await ben.keyboard.type(` ${typed}`);
  await expect.poll(() => written(ben)).toEqual([`Before. ${typed}`]);
  const context = ben.context();
  await ben.waitForTimeout(600); // two such turns, and a little more
  await ben.close();
  await other.close();
  const again = await openTab(context);
  await openSmart(again, smart);
  await expect.poll(() => written(again), { timeout: 20_000 }).toEqual([`Before. ${typed}`]);
  await saved(again);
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
  const waiting = (tab: Page) => tab.evaluate(() => new Promise<number>((resolve, reject) => {
    const opening = indexedDB.open("paperclip-smarts");
    opening.onerror = () => reject(opening.error);
    opening.onsuccess = () => {
      const counting = opening.result.transaction("unsaved").objectStore("unsaved").count();
      counting.onsuccess = () => { opening.result.close(); resolve(counting.result); };
    };
  }));
  await openSmart(ben, smart);
  await toEndOf(ben, lines(ben).last());
  await ben.cut(true);
  await expect(ben.getByTestId("smart-save")).toHaveAttribute("data-state", "offline");
  await ben.keyboard.type("Forgotten.");
  await expect.poll(() => waiting(ben)).toBeGreaterThan(0);
  const context = ben.context();
  await ben.close();

  const DAY = 24 * 60 * 60 * 1000, now = Date.now();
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

test("an older version opens from the history and comes back", async ({ world, smart, open }) => {
  const ada = await open(world.ada), ben = await open(world.ben);
  await openSmart(ada, smart);
  await toEndOf(ada, lines(ada).last());
  await ada.keyboard.type("The plan.");
  await saved(ada);
  // Edits that follow each other closely are one version. So these were made a while ago.
  const sql = createRequire(path.resolve("packages/db/package.json"))("postgres")(world.databaseUrl, { max: 1 });
  try {
    await sql`update smart_updates set received_at = received_at - interval '1 hour' where document_id = ${smart.id}`;
  } finally {
    await sql.end();
  }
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
    await phone.getByRole("button", { name: "Back to the conversation" }).tap();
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

    await ada.getByRole("button", { name: "Back to the conversation" }).tap();
    await expect(smartIn(ada)).toHaveCount(0);
    await expect(ada).not.toHaveURL(/smart=/);
    await expect(ada.getByRole("link", { name: `Open ${smart.key}.md` }).first()).toBeVisible();
  });
}
