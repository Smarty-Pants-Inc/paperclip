import { execFileSync, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, readFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { devices, expect, test as base, type APIRequestContext, type Browser, type BrowserContext, type Page } from "@playwright/test";

// Ours. When a person opens a chat again, the text of their last screen stands there while the chat is still loading, and only
// after the server has confirmed the person, company, agent, chat, the right to read it and this sign-in. Every case drives
// the built page, a real server and real browser sessions. Only the page's own files or one answer are held back, never changed.
base.use({ screenshot: "off", video: "off", trace: "off", serviceWorkers: "block" });
base.setTimeout(180_000);

type Person = { request: APIRequestContext; context: BrowserContext; email: string; password: string };
type World = {
  origin: string;
  company: { id: string; issuePrefix: string };
  owner: Person;
  post: (request: APIRequestContext, route: string, data: object, method?: string, at?: string) => Promise<any>;
  /** Somebody with an account and a place in the company. */
  member: (browser: Browser) => Promise<Person & { membershipId: string }>;
  agent: (name?: string, adapterConfig?: object) => Promise<{ id: string; name: string }>;
  /** The database itself: what another server, or an operator, changes in it. This server isn't told. */
  sql: any;
  /** One more server on the same database, with the same sign-ins. On the same port it is the first one's restart. Without a word it has no setting. */
  beside: (setting?: string, port?: number) => Promise<{ origin: string; port: number; stop: () => Promise<void> }>;
};

const PASSWORD = randomUUID();

/** What a test's error may say: no invite, and no cookie, which Playwright's own error lists for a request without an answer. */
const withoutInvite = (route: string) => route.replace(/invites\/[^/]+\//, "invites/…/");
const quiet = (request: APIRequestContext) => new Proxy(request, {
  get(target, name) {
    const method = Reflect.get(target, name);
    return typeof method !== "function" ? method : async (...sent: unknown[]) => {
      try { return await method.apply(target, sent); } catch { throw new Error(`No answer: ${String(name)} ${withoutInvite(String(sent[0]))}`); }
    };
  },
});

const test = base.extend<object, { world: World }>({
  world: [async ({ browser }, use) => {
    const home = await mkdtemp(path.join(tmpdir(), "last-screen-"));
    const config = path.join(home, "config.json");
    const secret = randomUUID();
    const start = async (script: string, setting?: string, port?: number, more: NodeJS.ProcessEnv = {}) => {
      if (!port) {
        const socket = createServer().listen(0, "127.0.0.1");
        await once(socket, "listening");
        ({ port } = socket.address() as { port: number });
        socket.close();
        await once(socket, "close");
      }
      const origin = `http://127.0.0.1:${port}`;
      const server = spawn(process.execPath, ["--import", path.resolve("cli/node_modules/tsx/dist/loader.mjs"), script], {
        stdio: "ignore",
        env: {
          ...process.env, NODE_ENV: "test", PORT: String(port), PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: config,
          PAPERCLIP_API_URL: origin, PAPERCLIP_BIND: "loopback", PAPERCLIP_DEPLOYMENT_MODE: "authenticated",
          PAPERCLIP_DEPLOYMENT_EXPOSURE: "private", PAPERCLIP_E2E_BUILD_UI: "0", PAPERCLIP_OPEN_ON_LISTEN: "false",
          PAPERCLIP_UI_DEV_MIDDLEWARE: "false", BETTER_AUTH_SECRET: secret, PAPERCLIP_AUTH_RATE_LIMIT_ENABLED: "false",
          PAPERCLIP_CHAT_LAST_SCREEN: setting, ...more,
        },
      });
      const exited = once(server, "exit");
      const stop = async () => {
        server.kill("SIGTERM");
        await exited;
      };
      await expect.poll(async () => {
        if (server.exitCode !== null) throw new Error(`The server ended: ${server.exitCode}`);
        const response = await fetch(`${origin}/api/health`).catch(() => null);
        return response?.ok && (await response.json()).deploymentMode;
      }, { timeout: 90_000 }).toBe("authenticated").catch(async error => {
        await stop();
        throw error;
      });
      return { origin, port, stop };
    };
    const { origin, stop } = await start("tests/e2e/start-e2e-server.ts", "on");
    const { connectionString } = JSON.parse(await readFile(config, "utf8")).database;
    const sql = createRequire(path.resolve("packages/db/package.json"))("postgres")(connectionString, { max: 1 });
    try {
      const beside: World["beside"] = (setting, port) => start("server/src/index.ts", setting, port, { DATABASE_URL: connectionString });
      const post: World["post"] = async (request, route, data, method = "POST", at = origin) => {
        const response = await quiet(request).fetch(`${at}/api/${route}`, { method, headers: { Origin: at }, data });
        expect(response.ok(), `${method} ${withoutInvite(route)}: ${response.status()}`).toBe(true);
        return response.json();
      };
      const signUp = async () => {
        const context = await browser.newContext({ serviceWorkers: "block" });
        const email = `${randomUUID()}@example.invalid`;
        await post(context.request, "auth/sign-up/email", { name: "Example person", email, password: PASSWORD });
        return { context, request: quiet(context.request), email, password: PASSWORD };
      };
      const accept = (request: APIRequestContext, url: string) =>
        post(request, `invites/${new URL(url, origin).pathname.split("/").at(-1)}/accept`, { requestType: "human" });
      const owner = await signUp();
      await accept(owner.request, execFileSync("pnpm", [
        "--filter", "@paperclipai/db", "exec", "tsx", path.resolve("packages/db/scripts/create-auth-bootstrap-invite.ts"),
        "--config", config, "--base-url", origin,
      ], { encoding: "utf8" }).trim());
      const company = await post(owner.request, "companies", { name: "Last screen" });
      const agent: World["agent"] = async (name = `Agent ${randomUUID().slice(0, 8)}`, adapterConfig) => post(owner.request, `companies/${company.id}/agents`, {
        name, adapterType: "process", adapterConfig: adapterConfig ?? { command: "true" }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: Boolean(adapterConfig) } },
      });
      await agent("Owner's own");
      const member: World["member"] = async () => {
        const person = await signUp();
        const join = await post(owner.request, `companies/${company.id}/invites`, { allowedJoinTypes: "human", humanRole: "operator" });
        await accept(person.request, join.inviteUrl);
        const { members } = await (await owner.request.get(`${origin}/api/companies/${company.id}/members`)).json();
        return { ...person, membershipId: members.find((row: { user?: { email: string } }) => row.user?.email === person.email).id };
      };
      await use({ origin, company, owner, post, member, agent, beside, sql });
    } finally {
      await sql.end();
      await stop();
    }
  }, { scope: "worker", timeout: 180_000 }],
});

const LONG = "The shed keeps the ladder, the hose and the old tiles, and somebody has to count them again before the winter comes. ".repeat(3);

/** A person's chat with an agent. Its newest message holds a word that stands nowhere else. */
async function chat(world: World, person: Person, options: { card?: boolean; agent?: { id: string; name: string }; long?: boolean } = {}) {
  const agent = options.agent ?? await world.agent();
  const issue = await world.post(person.request, `companies/${world.company.id}/chats/${agent.id}`, {});
  const say = async (body: string) => (await world.post(person.request, `issues/${issue.id}/comments`, { body, clientRequestId: randomUUID() })).id as string;
  for (let i = 0; i < (options.long ? 60 : 6); i++) await say(`Message ${i}. ${LONG.repeat(options.long ? 12 : 1)}`);
  const word = `word${randomUUID().slice(0, 8)}`;
  await say(`Please count the tiles.\n\n- first the **north** side\n- then the south side\n\nThe word is ${word}`);
  const ask = () => world.post(person.request, `issues/${issue.id}/interactions`, {
    kind: "ask_user_questions", title: "Tiles", payload: { version: 1, title: "Tiles", questions: [{
      id: "side", prompt: `Which side first? ${word}`, selectionMode: "single",
      options: [{ id: "north", label: "North", description: "The side with the ladder." }, { id: "south", label: "South", description: "The side with the hose." }],
    }] },
  });
  const card = options.card ? await ask() : null;
  return { agent, issue, say, ask, word, card, url: `${world.origin}/${world.company.issuePrefix}/chats/${agent.id}` };
}
type Chat = Awaited<ReturnType<typeof chat>>;
/** The same chat at its other address: the agent's name. */
const byName = ({ url, agent }: Chat) => url.replace(agent.id, agent.name.toLowerCase().replaceAll(" ", "-"));

/** From now on the chat's agent runs this for every message. */
const works = (world: World, { agent }: Chat, command: string, args: string[] = []) => world.post(world.owner.request, `agents/${agent.id}`, {
  adapterConfig: { command, args }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
}, "PATCH");
/** Answers as an agent does, through the server and in its own run. */
const answers = (world: World, mine: Chat, body: string) => works(world, mine, "node", ["-e", `fetch(${JSON.stringify(`${world.origin}/api/issues/${mine.issue.id}/comments`)}, {
  method: "POST", body: ${JSON.stringify(JSON.stringify({ body }))}, headers: { "Content-Type": "application/json",
    Authorization: "Bearer " + process.env.PAPERCLIP_API_KEY, "X-Paperclip-Run-Id": process.env.PAPERCLIP_RUN_ID } })
  .then(response => { process.exitCode = response.ok ? 0 : 1; })`]);

const FACTS = /\/chats\/[^/]+\/facts$/;
const APP = /\/assets\/.*\.js$/;
const shown = (page: Page) => page.locator('[data-testid="task-chat-history-content"]:not([inert])');
const picture = (page: Page) => page.locator("#last-screen");
const saved = (page: Page, word: string) => page.evaluate(text => Object.keys(localStorage)
  .some(key => key.startsWith("paperclip:last-screen:") && localStorage.getItem(key)!.includes(text)), word);

/** Notes in the tab itself what decides whether the text is drawn, so that a missing one can say why. */
const tell = (context: BrowserContext) => context.addInitScript(() => {
  if (window !== top || "told" in window) return;
  Object.assign(window, { told: true });
  const note = (what: string) => {
    const story = JSON.parse(sessionStorage.getItem("story") ?? "[]") as string[];
    sessionStorage.setItem("story", JSON.stringify([...story, `${new Date().toISOString().slice(14, 23)} ${what}`].slice(-30)));
  };
  const isRecord = (key: string) => key.startsWith("paperclip:last-screen:");
  note(`page ${location.pathname.split("/")[2] ?? ""}, ${document.visibilityState}, ${innerWidth} wide, texts saved: ${Object.keys(localStorage).filter(isRecord).length}`);
  const { setItem, removeItem } = Storage.prototype;
  Storage.prototype.setItem = function (key, value) {
    if (isRecord(key)) { note("text saved"); Object.assign(window, { savedAt: Date.now() }); }
    setItem.call(this, key, value);
  };
  Storage.prototype.removeItem = function (key) { if (isRecord(key)) note("text deleted"); removeItem.call(this, key); };
  const ask = window.fetch;
  window.fetch = async (...request) => {
    if (!String(request[0]).endsWith("/facts")) return ask(...request);
    note("asks the server");
    return ask(...request).then(answer => { note(`answer ${answer.status}`); return answer; }, error => { note(`no answer: ${error.name}`); throw error; });
  };
  for (const change of ["pagehide", "resize"]) addEventListener(change, () => note(`${change}, ${innerWidth} wide`));
  document.addEventListener("visibilitychange", () => note(document.visibilityState));
  let was = "";
  const look = () => {
    const text = document.getElementById("last-screen")
      ?? document.querySelector('[data-testid="task-chat-last-screen"]')?.shadowRoot?.getElementById("last-screen");
    const chat = document.querySelector('[data-testid="task-chat-history-content"]:not([inert])');
    const now = `text ${text ? "stands" : "doesn't stand"}, chat ${chat ? "shown" : "not shown"}`;
    if (now !== was) note(was = now);
    requestAnimationFrame(look);
  };
  look();
});
/** The saved text stands there. */
async function stands(page: Page, text: string) {
  await expect(picture(page).getByText(text).first()).toBeVisible({ timeout: 20_000 }).catch(async error => {
    const story = await page.evaluate(() => sessionStorage.getItem("story")).catch(() => null);
    throw new Error(`No text was drawn. What happened in the tab:\n${story ? JSON.parse(story).join("\n") : "nothing was noted"}`, { cause: error });
  });
}

/** Not one more letter goes into the browser's storage. */
const FILL = () => {
  for (let size = 1 << 20; size > 0; size >>= 1) {
    try { for (let i = 0; ; i++) localStorage.setItem(`paperclip.theme.filler:${size}:${i}`, "x".repeat(size)); } catch { /* Full at this size. */ }
  }
};
async function fill(page: Page, withoutRecords = false) {
  if (withoutRecords) await page.evaluate(() => { for (const key of Object.keys(localStorage)) if (key.startsWith("paperclip:last-screen:")) localStorage.removeItem(key); });
  await page.evaluate(FILL);
}
const unfill = (page: Page) => page.evaluate(() => { for (const key of Object.keys(localStorage)) if (key.startsWith("paperclip.theme.filler:")) localStorage.removeItem(key); });
/** Whatever of ours stands in the browser's storage. */
const ours = (page: Page) => page.evaluate(() => Object.keys(localStorage).filter(key => key.startsWith("paperclip:last-screen")));
/** Opens the address without its app. The server says no, and the page has dealt with that. */
async function refusedAt(page: Page, url: string) {
  const answered = page.waitForResponse(response => FACTS.test(new URL(response.url()).pathname));
  await page.goto(url, { waitUntil: "commit" });
  const no = await answered;
  expect(no.status()).toBe(404);
  await no.finished();
  await page.evaluate(() => new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve))));
}
/** A tab that is busy and has not come to the browser's news of the storage yet. */
const unaware = (page: Page) => page.addInitScript(() => addEventListener("storage", event => event.stopImmediatePropagation(), { capture: true }));

/**
 * One long task in this tab. It ends when told to, and then saves, as a page does that is left. The browser tells a tab only
 * between its tasks what another one has written: `unheard` says that this one knew of nothing at its end.
 */
async function keepBusy(tab: Page) {
  const { open: end, opened } = gate();
  await tab.route("**/busy", async route => {
    await opened;
    await route.fulfill({ status: 200, body: "" });
  });
  const started = tab.waitForRequest("**/busy");
  await tab.evaluate(() => setTimeout(() => {
    const task = new XMLHttpRequest();
    task.open("GET", "/busy", false);
    task.send();
    const there = ["companies", "refused", "ended"].filter(note => localStorage.getItem(`paperclip:last-screen-${note}`) !== null);
    Object.assign(window, { unheard: there.join() === "companies" });
    dispatchEvent(new Event("pagehide"));
  }));
  await started;
  return end;
}
/** From here on this tab notes when another one saves this text. */
const listenFor = (tab: Page, text: string) => tab.evaluate(text =>
  addEventListener("storage", ({ newValue }) => { if (newValue?.includes(text)) Object.assign(window, { savedAgain: true }); }), text);
async function endsUnaware(end: () => void, busy: Page, other: Page) {
  end();
  await other.waitForFunction(() => "savedAgain" in window, undefined, { timeout: 20_000 });
  expect(await busy.evaluate(() => (window as unknown as { unheard: boolean }).unheard)).toBe(true);
}

const inbox = async (page: Page, world: World) => {
  await page.goto(`${world.origin}/${world.company.issuePrefix}/inbox`);
  await expect(page.getByRole("button", { name: "Open account menu" })).toBeVisible({ timeout: 45_000 });
};

/** Opens the chat and leaves it, so that its last screen is saved. */
async function visit(page: Page, world: World, { url, word }: Chat) {
  await tell(page.context());
  // As after a sign-in on the page, the browser knows whose data it holds before the chat is opened.
  await inbox(page, world);
  await page.goto(url);
  await expect(shown(page).getByText(word).first()).toBeVisible({ timeout: 45_000 });
  await expect.poll(() => saved(page, word)).toBe(true);
  await page.goto(`${world.origin}/favicon.svg`); // No app runs here, so nothing deletes or saves.
}

function gate() {
  let open!: () => void;
  const opened = new Promise<void>(resolve => { open = resolve; });
  return { open, opened };
}

/** Holds back the requests that match, until opened. */
async function hold(page: Page, match: RegExp) {
  const { open, opened } = gate();
  await page.route(url => match.test(url.pathname), async route => {
    await opened;
    await route.continue().catch(() => {}); // The page may be gone.
  });
  return open;
}

/** Wait for the answer consumed by this document, not network completion (which includes failed requests and earlier loads). */
async function expectOpeningYes(page: Page) {
  const yes = await page.evaluate(async () => {
    const opening = (window as unknown as { __PAPERCLIP_LAST_SCREEN__?: { first: Promise<unknown> } }).__PAPERCLIP_LAST_SCREEN__;
    return Boolean(await opening?.first);
  });
  expect(yes, "the server confirmed this opening").toBe(true);
}

/** Let the first picture stand. On automatic reloads hold the answer until the error itself is visible. */
async function holdLaterAnswers(page: Page, word: string) {
  const later = gate();
  let first = true;
  await page.route(url => FACTS.test(url.pathname), async route => {
    if (!first) await later.opened;
    first = false;
    await route.continue().catch(() => {}); // A previous load can be gone.
  });
  return async () => {
    later.open();
    await expectOpeningYes(page);
    expect(await saved(page, word), "there is still a record that could be drawn").toBe(true);
    await page.evaluate(() => new Promise(done => requestAnimationFrame(() => requestAnimationFrame(done))));
  };
}

/** Notes every picture that ever enters the page, and every text with the word, in the page itself. */
async function watch(context: BrowserContext, word: string) {
  await context.addInitScript(text => {
    const seen = { pictures: 0, words: 0 };
    Object.assign(window, { seen });
    new MutationObserver(changes => {
      for (const { addedNodes } of changes) for (const node of addedNodes) {
        if (node.textContent?.includes(text)) seen.words++;
        if (node instanceof Element && (node.id === "last-screen" || node.querySelector("#last-screen"))) seen.pictures++;
      }
    }).observe(document, { childList: true, subtree: true });
  }, word);
}
const seen = (page: Page) => page.evaluate(() => (window as unknown as { seen: { pictures: number; words: number } }).seen);

/** Every word with its place, in the picture while it stands and in the first frame without it. */
async function watchPlaces(context: BrowserContext) {
  await context.addInitScript(() => {
    const places: { picture: Word[][]; app?: Word[]; faintest: number } = { picture: [], faintest: 1 };
    Object.assign(window, { places });
    const words = (root: Element) => {
      const found: Word[] = [], range = document.createRange(), texts = document.createTreeWalker(root, NodeFilter.SHOW_TEXT);
      for (let node = texts.nextNode() as Text | null; node; node = texts.nextNode() as Text | null) {
        if (!node.parentElement!.checkVisibility({ opacityProperty: true, visibilityProperty: true })) continue;
        for (const match of node.data.matchAll(/\S+/g)) {
          range.setStart(node, match.index);
          range.setEnd(node, match.index + match[0].length);
          const rect = range.getBoundingClientRect();
          if (rect.width) found.push([match[0], rect.left, rect.top, getComputedStyle(node.parentElement!).color]);
        }
      }
      return found;
    };
    // After the frame is drawn: the thread finds its place at the bottom in the frame itself.
    const { port1, port2 } = new MessageChannel();
    port1.onmessage = () => {
      const picture = document.getElementById("last-screen")
        ?? document.querySelector('[data-testid="task-chat-last-screen"]')?.shadowRoot?.getElementById("last-screen");
      if (picture) places.picture.push(words(picture));
      const app = document.querySelector('[data-testid="task-chat-history-content"]:not([inert])')?.closest('[data-testid="task-chat-thread"]');
      // From here on the message box and an open card are the app's own.
      const dock = app && !(picture && picture.childElementCount > 1) ? app.querySelectorAll('[data-testid="task-chat-composer-dock"] *') : [];
      for (const part of dock) places.faintest = Math.min(places.faintest, Number(getComputedStyle(part).opacity));
      if (app && !picture) places.app = words(app);
      else requestAnimationFrame(() => port2.postMessage(0));
    };
    requestAnimationFrame(() => port2.postMessage(0));
  });
}

type Word = [text: string, left: number, top: number, color: string];
/** The words of the first list that the second doesn't have in the same place and colour, to half a pixel. */
const moved = (from: Word[], to: Word[]) => from.filter(([text, left, top, color]) => !to.some(word =>
  word[0] === text && word[3] === color && Math.abs(word[1] - left) < 0.5 && Math.abs(word[2] - top) < 0.5));

// First, because it needs a second server, and the first one grows with every case.
test("switched off for the server: a restart deletes what was saved, in an open chat, on any page and at a chat's opening, and nothing is saved again", async ({ world, browser }) => {
  test.setTimeout(480_000);
  const person = await world.member(browser);
  const chats = [await chat(world, person), await chat(world, person)];
  const count = (page: Page) => page.evaluate(() => Object.keys(localStorage).filter(key => key.startsWith("paperclip:last-screen:")).length);
  let server = await world.beside("on");
  const here = { ...world, origin: server.origin };
  const [mine, second] = chats.map(one => ({ ...one, url: one.url.replace(world.origin, server.origin) }));
  const say = async () => {
    const word = `later${randomUUID().slice(0, 8)}`;
    await world.post(person.request, `issues/${mine.issue.id}/comments`, { body: `One more: ${word}`, clientRequestId: randomUUID() }, "POST", server.origin);
    return word;
  };
  try {
    const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
    const open = await context.newPage();
    await visit(open, here, second);
    await visit(open, here, mine);
    expect(await count(open)).toBe(2);
    const before = await context.storageState();
    await open.goto(mine.url);
    await expect(shown(open).getByText(mine.word).first()).toBeVisible({ timeout: 45_000 });

    await server.stop();
    server = await world.beside("off", server.port);
    // A chat that stands open the whole time, and nobody touches it.
    await expect.poll(() => count(open), { timeout: 45_000 }).toBe(0);
    const word = await say();
    await expect(shown(open).getByText(word)).toBeVisible({ timeout: 45_000 });
    await open.evaluate(() => new Promise(resolve => setTimeout(resolve, 3_000))); // A still chat is saved after one second.
    expect(await count(open)).toBe(0);
    await open.goto(`${here.origin}/favicon.svg`);
    expect(await count(open)).toBe(0);
    await context.close();

    // A server without the setting has it off, too.
    await server.stop();
    server = await world.beside(undefined, server.port);
    for (const [where, url] of [["another page", `${here.origin}/${world.company.issuePrefix}/inbox`], ["the chat", mine.url]] as const) {
      const later = await browser.newContext({ storageState: before, serviceWorkers: "block" });
      const page = await later.newPage();
      await page.goto(`${here.origin}/favicon.svg`);
      expect(await count(page)).toBe(2);
      await watch(later, mine.word);
      const start = where === "the chat" ? await hold(page, APP) : null;
      await page.goto(url, { waitUntil: "commit" });
      await expect.poll(() => count(page), { message: `${where}: both chats' texts are deleted`, timeout: 45_000 }).toBe(0);
      if (start) expect(await seen(page)).toEqual({ pictures: 0, words: 0 });
      start?.();
      await expect(page.getByRole("button", { name: "Open account menu" })).toBeVisible({ timeout: 45_000 });
      if (start) await expect(shown(page).getByText(mine.word).first()).toBeVisible({ timeout: 45_000 });
      expect((await seen(page)).pictures).toBe(0);
      await later.close();
    }
    // So has every word but one.
    for (const word of ["false", "no", "0", "true"]) {
      await server.stop();
      server = await world.beside(word, server.port);
      expect(await (await person.request.get(`${here.origin}/${world.company.issuePrefix}/inbox`)).text(), word).toContain('<meta name="paperclip-last-screen" content="off"');
    }
    // The one answer that nobody at all gets, so it says nothing about a chat.
    const facts = `${here.origin}/api/companies/by-prefix/${world.company.issuePrefix}/chats/${mine.agent.id}/facts`;
    const nobody = await browser.newContext();
    const [signedIn, signedOut] = await Promise.all([person.request, nobody.request].map(async request => {
      const response = await request.get(facts);
      const { date, ...headers } = response.headers();
      return { status: response.status(), body: await response.text(), headers };
    }));
    expect(signedIn.status).toBe(401);
    expect(signedIn).toEqual(signedOut);
    await nobody.close();
  } finally { await server.stop(); }
});

test("two people have their own last screen at the same address, and neither gets the other's", async ({ world, browser }) => {
  const people = [await world.member(browser), await world.member(browser)];
  const first = await chat(world, people[0], { long: true });
  const chats = [first, await chat(world, people[1], { long: true, agent: first.agent })];
  expect(chats[0].url).toBe(chats[1].url);
  // Each in a browser of their own.
  for (const [i, person] of people.entries()) {
    const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
    const page = await context.newPage();
    await visit(page, world, chats[i]);
    expect(await saved(page, chats[1 - i].word)).toBe(false);
    await hold(page, APP);
    await page.goto(chats[i].url, { waitUntil: "commit" });
    await stands(page, chats[i].word);
    await expect(page.getByText(chats[1 - i].word)).toHaveCount(0);
    await context.close();
  }
  // Both in one browser, one after the other, and nobody clicks "Sign out".
  const shared = await browser.newContext({ storageState: await people[0].context.storageState(), serviceWorkers: "block" });
  const page = await shared.newPage();
  await visit(page, world, chats[0]);
  await shared.clearCookies(); // The first sign-in has ended.
  await watch(shared, chats[0].word);
  await page.goto(chats[1].url);
  await page.getByLabel("Email").fill(people[1].email, { timeout: 45_000 });
  await page.getByLabel("Password").fill(people[1].password);
  await page.getByRole("button", { name: "Sign In", exact: true }).click();
  await expect(shown(page).getByText(chats[1].word).first()).toBeVisible({ timeout: 45_000 });
  expect(await seen(page)).toEqual({ pictures: 0, words: 0 });
  expect(await saved(page, chats[0].word)).toBe(false);
  await expect.poll(() => saved(page, chats[1].word), { timeout: 20_000 }).toBe(true);
  await page.goto(`${world.origin}/favicon.svg`);
  await hold(page, APP);
  await page.goto(chats[1].url, { waitUntil: "commit" });
  await stands(page, chats[1].word);
  expect((await seen(page)).words).toBe(0);
  await shared.close();
});

// Keeps a slow opening from coming back unseen. The app's code is held back, so no time is measured.
test("a long chat opened again: its newest messages can be read before any of the app's own code has come", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person, { long: true });
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
  const page = await context.newPage();
  await inbox(page, world);
  await page.goto(mine.url);
  await expect(shown(page).getByText(mine.word).first()).toBeVisible({ timeout: 45_000 });
  // Only a wait. Without a saved last screen the reading below says what is missing.
  await expect.poll(() => saved(page, mine.word)).toBe(true).catch(() => {});
  await page.goto(`${world.origin}/favicon.svg`);
  const start = await hold(page, APP);
  await page.goto(mine.url, { waitUntil: "commit" });
  await expect(page.getByText(mine.word), "the newest message can be read").toBeVisible({ timeout: 20_000 });
  await expect(page.getByText("The shed keeps the ladder").last(), "and what stands above it").toBeInViewport();
  await expect(shown(page), "the app is not there yet").toHaveCount(0);
  start();
  await expect(shown(page).getByText(mine.word)).toBeVisible({ timeout: 45_000 });
  await context.close();
});

for (const screen of ["desktop", "phone"] as const) for (const card of [false, true]) {
  test(`${screen}, ${card ? "with an open question" : "messages only"}: the last screen stands there before the app, can't be pressed, and nothing moves`, async ({ world, browser }) => {
    const person = await world.member(browser);
    const mine = await chat(world, person, { card });
    const { defaultBrowserType: _, ...phone } = devices["Pixel 7"];
    const context = await browser.newContext({ ...(screen === "phone" ? phone : { viewport: { width: 1440, height: 900 } }),
      storageState: await person.context.storageState(), serviceWorkers: "block" });
    const page = await context.newPage();
    await visit(page, world, mine);
    await watchPlaces(context);
    const start = await hold(page, APP);
    const sent: string[] = [];
    page.on("request", request => { if (request.method() !== "GET") sent.push(request.url()); });
    await page.goto(mine.url, { waitUntil: "commit" });
    const text = picture(page).getByText(card ? "Which side first?" : mine.word).last();
    await expect(text).toBeVisible();
    expect(await page.locator("#root").evaluate(root => root.childElementCount), "the app has not started").toBe(0);
    // Pressing, Tab and typing do nothing.
    const { x, y } = (await text.boundingBox())!;
    await page.mouse.click(x + 5, y + 5);
    if (card) await page.mouse.click(x + 5, y + 60);
    await page.keyboard.press("Tab");
    await page.keyboard.type("nobody hears this");
    await page.keyboard.press("Enter");
    expect(await page.evaluate(() => document.activeElement === document.body)).toBe(true);
    expect(sent, "nothing is written while only the text stands there, no read receipt either").toEqual([]);
    start();
    await expect(shown(page).getByText(mine.word).first()).toBeVisible({ timeout: 45_000 });
    await expect(picture(page)).toHaveCount(0);
    const { picture: frames, app } = await page.evaluate(() => (window as unknown as { places: { picture: Word[][]; app: Word[] } }).places);
    expect(frames.length).toBeGreaterThan(0);
    expect(frames[0].length).toBeGreaterThan(40);
    for (const frame of [frames[0], frames.at(-1)!]) expect(moved(frame, app), "no word moves or changes its colour").toEqual([]);
    if (card) await expect(page.getByTestId("task-chat-composer-takeover").getByText("Which side first?")).toBeVisible();
    await expect(page.getByTestId("task-chat-composer-input").getByText("nobody hears this")).toHaveCount(0);
    expect(sent.filter(url => /\/(comments|respond)$/.test(url))).toEqual([]);
    await context.close();
  });
}

for (const screen of ["desktop", "phone"] as const) {
  test(`${screen}: the server's yes comes while the app already waits for the chat: the text stands under the page's own layers, and nothing moves or fades in`, async ({ world, browser }) => {
    const person = await world.member(browser);
    const mine = await chat(world, person, { card: true });
    const { defaultBrowserType: _, ...device } = devices[screen === "phone" ? "Pixel 7" : "Desktop Chrome"];
    const context = await browser.newContext({ ...device, storageState: await person.context.storageState(), serviceWorkers: "block" });
    const page = await context.newPage();
    await visit(page, world, mine);
    await watchPlaces(context);
    const answer = await hold(page, FACTS);
    const reads = await hold(page, /^\/api\/issues\/[^/]+\/runs$/);
    await page.goto(mine.url);
    // The thread is there and still waits for one of its reads.
    await expect(page.getByTestId("task-chat-thread").getByTestId("task-chat-history-loading")).toBeVisible({ timeout: 45_000 });
    await expect(picture(page)).toHaveCount(0);
    answer();
    await stands(page, mine.word);
    // What the app lays over the chat lies over the text too.
    await page.getByRole("button", { name: screen === "phone" ? "Open sidebar" : "Global search" }).first().click();
    const layer = screen === "phone" ? page.getByRole("button", { name: "Close sidebar" }) : page.getByRole("dialog");
    await expect(layer).toBeInViewport({ ratio: 1 });
    const { x, y, width, height } = (await layer.boundingBox())!;
    expect(await picture(page).evaluate((text, [left, top]) => {
      Object.assign(text, { inert: false });
      text.style.pointerEvents = "auto";
      const above = document.elementFromPoint(left, top);
      Object.assign(text, { inert: true });
      return Boolean(above) && !text.contains(above) && above !== (text.getRootNode() as ShadowRoot).host;
    }, [x + width / 2, y + height / 2])).toBe(true);
    if (screen === "phone") await layer.click({ position: { x: width - 10, y: 300 } });
    else await page.keyboard.press("Escape");
    await expect(layer).not.toBeInViewport();
    await stands(page, mine.word);
    reads();
    await expect(shown(page).getByText(mine.word).first()).toBeVisible({ timeout: 45_000 });
    await expect(picture(page)).toHaveCount(0);
    const { picture: frames, app, faintest } = await page.evaluate(() => (window as unknown as { places: { picture: Word[][]; app: Word[]; faintest: number } }).places);
    for (const frame of [frames[0], frames.at(-1)!]) expect(moved(frame, app)).toEqual([]);
    expect(faintest, "the card doesn't fade in").toBe(1);
    await context.close();
  });
}

for (const screen of ["desktop", "phone"] as const) {
  test(`${screen}: nothing of the app's own loading pages shows while the text stands there`, async ({ world, browser }) => {
    const person = await world.member(browser);
    const mine = await chat(world, person);
    const { defaultBrowserType: _, ...device } = devices[screen === "phone" ? "Pixel 7" : "Desktop Chrome"];
    const context = await browser.newContext({ ...device, storageState: await person.context.storageState(), serviceWorkers: "block" });
    const page = await context.newPage();
    await visit(page, world, mine);
    await context.addInitScript(() => {
      const loading = { shown: new Set<string>(), there: new Set<string>() };
      Object.assign(window, { loading });
      const { port1, port2 } = new MessageChannel();
      port1.onmessage = () => {
        // The app's loading pages: the large paperclip, and words in the chat's place.
        for (const part of document.getElementById("last-screen") ? document.querySelectorAll("main svg.paperclip-thinking-icon, main p") : []) {
          const what = part.localName === "svg" ? "paperclip" : part.textContent!;
          if (what !== "paperclip" && what !== "Loading conversation\u2026") continue;
          loading.there.add(what);
          if (part.checkVisibility({ visibilityProperty: true, opacityProperty: true })) loading.shown.add(what);
        }
        requestAnimationFrame(() => port2.postMessage(0));
      };
      requestAnimationFrame(() => port2.postMessage(0));
    });
    const loading = () => page.evaluate(() => {
      const { there, shown } = (window as unknown as { loading: { there: Set<string>; shown: Set<string> } }).loading;
      return { there: [...there].sort(), shown: [...shown] };
    });
    // First the text, then the app without the chat page's code, then that page without its reads.
    const app = await hold(page, APP);
    const code = await hold(page, /\/assets\/(AgentChat|issue-detail)-[^/]*\.js$/);
    const reads = await hold(page, /^\/api\/(?!.*\/facts$)/);
    await page.goto(mine.url, { waitUntil: "commit" });
    await stands(page, mine.word);
    app();
    await expect.poll(async () => (await loading()).there, { timeout: 45_000 }).toContain("paperclip");
    code();
    await expect.poll(async () => (await loading()).there, { timeout: 45_000 }).toEqual(["Loading conversation\u2026", "paperclip"]);
    await stands(page, mine.word);
    expect((await loading()).shown).toEqual([]);
    reads();
    await expect(shown(page).getByText(mine.word).first()).toBeVisible({ timeout: 45_000 });
    await context.close();
  });
}

type Case = { saysNo: number | null; arrange: (given: { world: World; person: Person & { membershipId: string }; mine: Chat; context: BrowserContext; page: Page; browser: Browser }) => Promise<unknown> };
const signIn = (world: World, context: BrowserContext, { email, password }: Person) => world.post(context.request, "auth/sign-in/email", { email, password });
const REFUSALS: Record<string, Case> = {
  "the sign-in has ended": { saysNo: 401, arrange: async ({ world, context }) => {
    const cookies = await context.cookies();
    await world.post(context.request, "auth/sign-out", {});
    await context.addCookies(cookies);
  } },
  "nobody is signed in": { saysNo: 401, arrange: async ({ context }) => { await context.clearCookies(); } },
  "the same person has signed in again": { saysNo: 200, arrange: async ({ world, context, person }) => {
    await context.clearCookies();
    await signIn(world, context, person);
  } },
  "another person has signed in": { saysNo: 200, arrange: async ({ world, context, browser, mine }) => {
    const other = await world.member(browser);
    await chat(world, other, { agent: mine.agent });
    await context.clearCookies();
    await signIn(world, context, other);
  } },
  "the person may no longer enter the company": { saysNo: 404, arrange: async ({ world, person }) => {
    await world.post(world.owner.request, `companies/${world.company.id}/members/${person.membershipId}`, { status: "suspended" }, "PATCH");
  } },
  "the chat is gone": { saysNo: 404, arrange: async ({ world, person, mine }) => {
    await world.post(person.request, `issues/${mine.issue.id}`, {}, "DELETE");
  } },
  "the server is broken": { saysNo: 500, arrange: ({ page }) => page.route(url => FACTS.test(url.pathname), route => route.fulfill({ status: 500, json: { error: "Internal" } })) },
  "the line is cut": { saysNo: null, arrange: ({ page }) => page.route(url => FACTS.test(url.pathname), route => route.abort()) },
};
for (const [name, { saysNo, arrange }] of Object.entries(REFUSALS)) {
  test(`${name}: nothing is drawn in any frame, and the saved text is gone before the app starts`, async ({ world, browser }) => {
    const person = await world.member(browser);
    const mine = await chat(world, person);
    const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
    const page = await context.newPage();
    await visit(page, world, mine);
    await arrange({ world, person, mine, context, page, browser });
    await watch(context, mine.word);
    const start = await hold(page, APP);
    const answer = saysNo === null ? page.waitForEvent("requestfailed", request => FACTS.test(new URL(request.url()).pathname))
      : page.waitForResponse(response => FACTS.test(new URL(response.url()).pathname)).then(response => expect(response.status()).toBe(saysNo));
    await page.goto(mine.url, { waitUntil: "commit" });
    await answer;
    await expect.poll(() => saved(page, mine.word)).toBe(false);
    expect(await seen(page)).toEqual({ pictures: 0, words: 0 });
    start();
    // The person's own chat may open the ordinary way.
    const own = name === "the same person has signed in again" || (saysNo ?? 500) === 500;
    if (own) await expect(shown(page).getByText(mine.word).first()).toBeVisible({ timeout: 45_000 });
    else await expect(page.getByRole("heading", { name: "Sign in to Paperclip" }).or(page.getByText("No organization access", { exact: true }))
      .or(page.getByTestId("task-chat-composer-input")).first()).toBeVisible({ timeout: 45_000 });
    const end = await seen(page);
    expect(end.pictures).toBe(0);
    if (!own) expect(end.words).toBe(0);
    await context.close();
  });
}

for (const [name, change] of Object.entries({
  "the person is suspended": (world: World, person: Person & { membershipId: string }) =>
    world.post(world.owner.request, `companies/${world.company.id}/members/${person.membershipId}`, { status: "suspended" }, "PATCH"),
  "the chat is deleted": (world: World, person: Person, mine: Chat) => world.post(person.request, `issues/${mine.issue.id}`, {}, "DELETE"),
})) {
  test(`${name} and one tab is refused: another tab that still has the chat open doesn't save its text again`, async ({ world, browser }) => {
    const person = await world.member(browser);
    const [mine, beside] = [await chat(world, person), await chat(world, person)];
    const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
    const [open, other, bystander] = [await context.newPage(), await context.newPage(), await context.newPage()];
    await visit(bystander, world, beside);
    await bystander.goto(beside.url);
    await expect(shown(bystander).getByText(beside.word).first()).toBeVisible({ timeout: 45_000 });
    await visit(other, world, mine);
    await open.goto(byName(mine));
    await expect(shown(open).getByText(mine.word).first()).toBeVisible({ timeout: 45_000 });
    const later = `later${randomUUID().slice(0, 8)}`;
    await mine.say(`The open tab has the server's yes: ${later}`);
    await expect.poll(() => saved(open, later), { timeout: 20_000 }).toBe(true);
    // From here on both open tabs hear of nothing but what the refused one leaves in the browser's storage.
    const asked = { open: 0, bystander: 0 };
    for (const [name, tab] of [["open", open], ["bystander", bystander]] as const) {
      await tab.route(url => url.pathname.startsWith("/api/"), () => {});
      tab.on("request", request => { if (FACTS.test(new URL(request.url()).pathname)) asked[name]++; });
    }
    await change(world, person, mine);
    // Only the server's answer refuses it: the app, which would hear the same from its own reads, doesn't start.
    await hold(other, APP);
    const no = other.waitForResponse(response => FACTS.test(new URL(response.url()).pathname));
    await other.goto(mine.url, { waitUntil: "commit" });
    expect((await no).status()).toBe(404);
    await expect.poll(() => saved(other, mine.word)).toBe(false);
    await expect.poll(() => asked.open).toBe(1);
    await open.goto(`${world.origin}/favicon.svg`);
    expect(await saved(open, mine.word), "the open tab is left, which saves").toBe(false);
    expect(asked, "one refusal is one question, and only about that chat").toEqual({ open: 1, bystander: 0 });
    await context.close();
  });
}

// A name is found however it is written: "Agent%20Smith" is "agent-smith".
for (const [held, refused] of [["id", "name"], ["name", "id"], ["id", "name, typed by hand"]] as const) {
  test(`a chat known by its agent's ${held} is refused at its agent's ${refused}, never saved here: the text goes in every tab, and none saves it again`, async ({ world, browser }) => {
    const person = await world.member(browser);
    const mine = await chat(world, person);
    const at = { id: mine.url, name: byName(mine), "name, typed by hand": mine.url.replace(mine.agent.id, encodeURIComponent(mine.agent.name)) };
    const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
    const [open, busy, loading, other] = [await context.newPage(), await context.newPage(), await context.newPage(), await context.newPage()];
    await unaware(busy);
    await visit(busy, world, { ...mine, url: at[held] });
    for (const tab of [open, busy]) {
      await tab.goto(at[held]);
      await expect(shown(tab).getByText(mine.word).first()).toBeVisible({ timeout: 45_000 });
      const later = `later${randomUUID().slice(0, 8)}`;
      await mine.say(`This tab has the server's yes: ${later}`);
      await expect.poll(() => saved(tab, later), { timeout: 20_000 }).toBe(true);
    }
    // From here on the open tabs hear of nothing but what the refused one leaves in the browser's storage.
    let asked = 0;
    open.on("request", request => { if (FACTS.test(new URL(request.url()).pathname)) asked++; });
    for (const tab of [open, busy]) await tab.route(url => url.pathname.startsWith("/api/"), () => {});
    // A text that is replaced before the server's yes is there isn't drawn. A chat at rest is saved after a second, then no more.
    for (const tab of [open, busy]) await tab.waitForFunction(() => Date.now() - (window as unknown as { savedAt: number }).savedAt > 2_000);
    await hold(loading, APP);
    await loading.goto(at[held], { waitUntil: "commit" });
    await stands(loading, mine.word);
    await world.post(person.request, `issues/${mine.issue.id}`, {}, "DELETE");
    // Only the server's answer refuses it, before any app has started.
    await hold(other, APP);
    await refusedAt(other, at[refused]);
    await expect.poll(() => saved(other, mine.word), "the record at the other address").toBe(false);
    await expect(picture(loading), "the text in a tab that still loads").toHaveCount(0);
    await expect.poll(() => asked, "one refusal is one question").toBe(1);
    for (const tab of [busy, open]) {
      await tab.goto(`${world.origin}/favicon.svg`);
      expect(await saved(tab, mine.word), "a tab is left, which saves").toBe(false);
    }
    expect(asked).toBe(1);
    await context.close();
  });
}

test("one tab is refused a chat again and again while the server still says yes: the others ask once a minute, and save it again once that ends", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
  await context.clock.install();
  const [refused, still, back] = [await context.newPage(), await context.newPage(), await context.newPage()];
  await visit(refused, world, mine);
  let cutLine = () => {};
  await back.routeWebSocket(/\/events\/ws/, socket => {
    const server = socket.connectToServer();
    cutLine = () => { void socket.close(); void server.close(); };
  });
  const asked = { still: 0, back: 0 };
  for (const [tab, url] of [[refused, mine.url], [still, mine.url], [back, byName(mine)]] as const) {
    await tab.goto(url);
    await expect(shown(tab).getByText(mine.word).first()).toBeVisible({ timeout: 45_000 });
    const later = `later${randomUUID().slice(0, 8)}`;
    await mine.say(`This tab has the server's yes: ${later}`);
    await expect.poll(() => saved(tab, later), { timeout: 20_000 }).toBe(true);
  }
  for (const [name, tab] of [["still", still], ["back", back]] as const) {
    tab.on("request", request => { if (FACTS.test(new URL(request.url()).pathname)) asked[name]++; });
  }
  // Something between this tab and the server refuses the chat's messages, and nothing else.
  let refusals = 0;
  await refused.route(url => url.pathname.includes(`/${mine.issue.id}/`) && url.pathname.includes("comments"), route => {
    if (route.request().method() !== "GET") return route.fallback();
    refusals++;
    return route.fulfill({ status: 403, json: { error: "Forbidden" } });
  });
  const refuse = (times: number) => expect.poll(async () => { await mine.say("One more message."); return refusals; }, { timeout: 60_000 }).toBeGreaterThan(times);
  await refuse(30);
  expect(asked).toEqual({ still: 1, back: 1 });
  expect(await saved(still, mine.word), "nothing is saved on a yes from before a refusal").toBe(false);
  await still.clock.fastForward(60_000);
  await refuse(refusals + 30);
  expect(asked, "a minute later").toEqual({ still: 2, back: 2 });
  await refused.close();
  // The live line of one of the tabs breaks and is back: that tab asks at once.
  cutLine();
  await expect.poll(() => asked.back, { timeout: 20_000 }).toBe(3);
  const records = () => still.evaluate(() => Object.keys(localStorage).filter(key => key.startsWith("paperclip:last-screen:")).length);
  await expect.poll(records, { timeout: 20_000 }).toBe(1);
  expect(asked.still, "the other one waits for its minute").toBe(2);
  // Nothing happens in the chat meanwhile, and nobody touches the page.
  await still.clock.fastForward(60_000);
  await expect.poll(records, { timeout: 20_000 }).toBe(2);
  expect(asked).toEqual({ still: 3, back: 3 });
  await context.close();
});

test("a refusal counts although fifty more came after it, or the storage was too full for a note", async ({ world, browser }) => {
  test.setTimeout(300_000);
  const person = await world.member(browser);
  for (const how of ["fifty more", "full storage", "full storage, for the second time"]) {
    const mine = await chat(world, person);
    const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
    const [busy, other] = [await context.newPage(), await context.newPage()];
    await unaware(busy);
    await inbox(busy, world);
    await hold(other, APP);
    await other.goto(`${world.origin}/favicon.svg`);
    if (how.endsWith("second time")) {
      // The first time comes while this chat still loads: before its own question, and after the app's start, which may make some room.
      const reads = await hold(busy, /^\/api\/issues\/[^/]+\/runs$/);
      let answered = 0;
      busy.on("response", response => { if (FACTS.test(new URL(response.url()).pathname)) answered++; });
      await busy.goto(mine.url);
      await expect(busy.getByTestId("task-chat-thread").getByTestId("task-chat-history-loading")).toBeVisible({ timeout: 45_000 });
      await expect.poll(() => ours(other)).toEqual(["paperclip:last-screen-companies"]);
      // The app may make room meanwhile: a longer note each time, until one doesn't fit.
      for (let i = 0; (await ours(other)).includes("paperclip:last-screen-companies"); i++) {
        expect(i).toBeLessThan(20);
        await fill(other);
        await refusedAt(other, `${world.origin}/${world.company.issuePrefix}/chats/nobody-${i}`);
      }
      await fill(other);
      reads();
      await expect.poll(() => answered, { timeout: 45_000 }).toBe(2);
      await busy.evaluate(() => new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve))));
    } else {
      await busy.goto(mine.url);
      await expect.poll(() => saved(busy, mine.word), { timeout: 45_000, message: how }).toBe(true);
    }
    await busy.route(url => url.pathname.startsWith("/api/"), () => {});
    await world.post(person.request, `issues/${mine.issue.id}`, {}, "DELETE");
    if (how !== "fifty more") await fill(other, true); // No record is left whose deletion would make room.
    await refusedAt(other, mine.url);
    if (how === "fifty more") {
      for (let i = 0; i < 50; i++) await refusedAt(other, `${world.origin}/${world.company.issuePrefix}/chats/nobody-${i}`);
      expect(await other.evaluate(() => (localStorage.getItem("paperclip:last-screen-refused")!.match(/nobody-/g) ?? []).length)).toBe(50);
    }
    await other.goto(`${world.origin}/favicon.svg`);
    await unfill(other);
    // Another page reads the same list of companies again.
    if (how !== "fifty more") await inbox(await context.newPage(), world);
    // Leaving is the moment at which the busy tab would save.
    await busy.goto(`${world.origin}/favicon.svg`);
    expect(await saved(busy, mine.word), how).toBe(false);
    await context.close();
  }
});

for (const then of ["goes on", "is closed"]) for (const what of ["a refusal", "a refusal that a full storage takes no note of", "a sign-out"]) {
  test(`a busy tab saves once more before it hears of ${what} in another tab, then ${then}: that text goes too`, async ({ world, browser }) => {
    const person = await world.member(browser);
    const mine = await chat(world, person);
    const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
    const [busy, other] = [await context.newPage(), await context.newPage()];
    if (then === "is closed") await unaware(busy);
    await visit(busy, world, mine);
    await busy.goto(mine.url);
    await expect(shown(busy).getByText(mine.word).first()).toBeVisible({ timeout: 45_000 });
    const later = `later${randomUUID().slice(0, 8)}`;
    await mine.say(`This tab has the server's yes: ${later}`);
    await expect.poll(() => saved(busy, later), { timeout: 20_000 }).toBe(true);
    await inbox(other, world);
    await busy.route(url => url.pathname.startsWith("/api/"), () => {});
    if (what === "a sign-out") await other.getByRole("button", { name: "Open account menu" }).click();
    else await world.post(person.request, `issues/${mine.issue.id}`, {}, "DELETE");
    await hold(other, what === "a sign-out" ? /\/auth\/sign-out$/ : APP);
    if (what.includes("full storage")) await other.goto(`${world.origin}/favicon.svg`);
    const end = await keepBusy(busy);
    // Only now: a tab that already knew of the full storage couldn't save.
    if (what.includes("full storage")) await fill(other, true);
    if (what === "a sign-out") await other.getByRole("button", { name: "Sign out" }).click();
    else {
      await refusedAt(other, mine.url);
      await unfill(other);
      // As many more as the note holds, the way the app notes them.
      if (then === "goes on" && what === "a refusal") await other.evaluate(() => {
        for (let i = 0; i < 50; i++) {
          const note = Object.entries(JSON.parse(localStorage.getItem("paperclip:last-screen-refused")!));
          localStorage.setItem("paperclip:last-screen-refused", JSON.stringify(Object.fromEntries([...note, [`task-${i}`, Date.now() + Math.random()]].slice(-50))));
        }
      });
    }
    await expect.poll(() => saved(other, mine.word)).toBe(false);
    await listenFor(other, mine.word);
    await endsUnaware(end, busy, other);
    // Its own question gets no answer for ten seconds, and couldn't be what deletes it.
    if (then === "goes on") await expect.poll(() => saved(busy, mine.word), { timeout: 5_000 }).toBe(false);
    else {
      expect(await saved(other, mine.word), "saved once more").toBe(true);
      await busy.close();
      await hold(other, APP);
      await other.goto(`${world.origin}/${world.company.issuePrefix}/inbox`, { waitUntil: "commit" });
      await expect.poll(() => saved(other, mine.word), "gone before the next page's app starts").toBe(false);
    }
    await context.close();
  });
}

for (const [who, then] of [["the same person", "goes on"], ["another person", "is closed"]] as const) {
  test(`a busy tab hears nothing of a sign-out and of ${who} signing in, saves once more and ${then}: that text goes too`, async ({ world, browser }) => {
    const person = await world.member(browser);
    const mine = await chat(world, person);
    const next = who === "the same person" ? person : await world.member(browser);
    const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
    const [busy, other] = [await context.newPage(), await context.newPage()];
    if (then === "is closed") await unaware(busy);
    await visit(busy, world, mine);
    await busy.goto(mine.url);
    await expect(shown(busy).getByText(mine.word).first()).toBeVisible({ timeout: 45_000 });
    const later = `later${randomUUID().slice(0, 8)}`;
    await mine.say(`This tab has the server's yes: ${later}`);
    await expect.poll(() => saved(busy, later), { timeout: 20_000 }).toBe(true);
    await inbox(other, world);
    await busy.route(url => url.pathname.startsWith("/api/"), () => {});
    const end = await keepBusy(busy);
    await other.getByRole("button", { name: "Open account menu" }).click();
    await other.getByRole("button", { name: "Sign out" }).click();
    await expect(other.getByRole("heading", { name: "Sign in to Paperclip" })).toBeVisible({ timeout: 45_000 });
    await expect.poll(() => ours(other)).toEqual([]);
    await signIn(world, context, next);
    await inbox(other, world);
    await expect.poll(() => ours(other)).toEqual(["paperclip:last-screen-companies"]);
    await listenFor(other, later);
    await endsUnaware(end, busy, other);
    if (then === "is closed") {
      expect(await saved(other, later), "saved once more").toBe(true);
      await busy.close();
      await hold(other, APP);
      await other.goto(`${world.origin}/${world.company.issuePrefix}/inbox`, { waitUntil: "commit" });
    }
    await expect.poll(() => saved(other, later), { timeout: 5_000 }).toBe(false);
    await context.close();
  });
}

test("a note that a tab wrote as somebody signed out goes with the next page, before its app starts", async ({ world, browser }) => {
  const context = await browser.newContext({ serviceWorkers: "block" });
  const page = await context.newPage();
  await page.goto(`${world.origin}/favicon.svg`);
  await page.evaluate(() => localStorage.setItem("paperclip:last-screen-refused", JSON.stringify({ "a chat": Date.now() })));
  expect(await ours(page)).toHaveLength(1);
  await hold(page, APP);
  await page.goto(world.origin, { waitUntil: "commit" });
  await expect.poll(() => ours(page)).toEqual([]);
  await context.close();
});

test("after a sign-out nothing of ours is left in the storage, also when a chat was refused meanwhile", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
  const [open, other] = [await context.newPage(), await context.newPage()];
  await visit(open, world, mine);
  for (const tab of [open, other]) {
    await tab.goto(mine.url);
    await expect(shown(tab).getByText(mine.word).first()).toBeVisible({ timeout: 45_000 });
  }
  const answer = await hold(other, /\/auth\/sign-out$/);
  await other.getByRole("button", { name: "Open account menu" }).click();
  await other.getByRole("button", { name: "Sign out" }).click();
  await expect.poll(() => saved(open, mine.word)).toBe(false);
  let refusals = 0;
  await open.route(url => url.pathname.includes(mine.issue.id), route => { refusals++; return route.fulfill({ status: 403, json: { error: "Forbidden" } }); });
  await expect.poll(async () => { await mine.say("One more message."); return refusals; }, { timeout: 60_000 }).toBeGreaterThan(5);
  answer();
  for (const tab of [open, other]) await expect(tab.getByRole("heading", { name: "Sign in to Paperclip" })).toBeVisible({ timeout: 45_000 });
  await expect.poll(() => ours(open)).toEqual([]);
  await context.close();
});

test("the sign-in ends on the server, and only another read hears of it: every saved text goes then", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const { user } = await (await person.request.get(`${world.origin}/api/auth/get-session`)).json();
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
  const page = await context.newPage();
  await visit(page, world, mine);
  await page.goto(mine.url);
  await expect(shown(page).getByText(mine.word).first()).toBeVisible({ timeout: 45_000 });
  // Neither the question nor a read of this chat gets an answer.
  await page.route(url => FACTS.test(url.pathname) || url.pathname.includes(mine.issue.id), () => {});
  const refused = page.waitForResponse(response => response.status() === 401);
  await world.sql`delete from session where user_id = ${user.id}`;
  await world.agent(); // The page reads the list of agents again.
  await refused;
  await expect.poll(() => saved(page, mine.word)).toBe(false);
  await page.goto(`${world.origin}/favicon.svg`);
  expect(await saved(page, mine.word), "the page is left, which saves").toBe(false);
  await context.close();
});

test("a question without an answer: the open chat asks again after a minute, not before, and is saved", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
  await context.clock.install();
  const page = await context.newPage();
  await inbox(page, world);
  let asked = 0, lost = true;
  await page.route(url => FACTS.test(url.pathname), route => { asked++; return lost ? route.abort() : route.fallback(); });
  await page.goto(mine.url);
  await expect(shown(page).getByText(mine.word).first()).toBeVisible({ timeout: 45_000 });
  await expect.poll(() => asked, { timeout: 20_000 }).toBe(2);
  lost = false;
  for (let i = 0; i < 3; i++) {
    const word = `later${randomUUID().slice(0, 8)}`;
    await mine.say(`One more: ${word}`);
    await expect(shown(page).getByText(word)).toBeVisible({ timeout: 20_000 });
    await page.evaluate(() => new Promise(resolve => setTimeout(resolve, 1_500))); // A still chat is saved after one second.
  }
  expect(asked).toBe(2);
  expect(await saved(page, mine.word)).toBe(false);
  await page.clock.fastForward(60_000);
  await expect.poll(() => saved(page, mine.word), { timeout: 20_000 }).toBe(true);
  await context.close();
});

test("the clock is put back while an open chat waits to ask again: it waits no longer than its minute", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
  await context.clock.install();
  const page = await context.newPage();
  await inbox(page, world);
  let asked = 0, lost = true;
  await page.route(url => FACTS.test(url.pathname), route => { asked++; return lost ? route.abort() : route.fallback(); });
  await page.goto(mine.url);
  await expect(shown(page).getByText(mine.word).first()).toBeVisible({ timeout: 45_000 });
  await expect.poll(() => asked, { timeout: 20_000 }).toBe(2);
  lost = false;
  const word = `later${randomUUID().slice(0, 8)}`;
  await mine.say(`It would be saved now: ${word}`);
  await expect(shown(page).getByText(word)).toBeVisible({ timeout: 20_000 });
  await page.evaluate(() => new Promise(resolve => setTimeout(resolve, 1_500))); // A still chat is saved after one second.
  expect(asked, "its minute has begun").toBe(2);
  await page.clock.setSystemTime(Date.now() - 3_600_000);
  await page.clock.fastForward(60_000);
  await expect.poll(() => saved(page, word), { timeout: 20_000 }).toBe(true);
  await context.close();
});

for (const [what, note, status] of [["the chat is refused", "refused", 404], ["the server says that nobody is signed in", "ended", 401]] as const) {
  test(`${what} while the clock is ahead: once the clock is put right, the chat is saved again`, async ({ world, browser }) => {
    const person = await world.member(browser);
    const mine = await chat(world, person);
    const membership = (status: string) => world.post(world.owner.request, `companies/${world.company.id}/members/${person.membershipId}`, { status }, "PATCH");
    const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
    const cookies = await context.cookies();
    await context.clock.install({ time: Date.now() + 2 * 24 * 3_600_000 });
    const [page, other] = [await context.newPage(), await context.newPage()];
    await visit(page, world, mine);
    await hold(other, APP);
    if (status === 401) await context.clearCookies();
    else await membership("suspended");
    const no = other.waitForResponse(response => FACTS.test(new URL(response.url()).pathname));
    await other.goto(mine.url, { waitUntil: "commit" });
    expect((await no).status()).toBe(status);
    await expect.poll(() => saved(other, mine.word)).toBe(false);
    await other.close();
    if (status === 401) await context.addCookies(cookies);
    else await membership("active");
    await context.clock.setSystemTime(Date.now());
    await visit(page, world, mine);
    expect(await ours(page), "the note still stands there").toContain(`paperclip:last-screen-${note}`);
    await context.close();
  });
}

test("a chat is refused while a question about it is under way: that yes saves nothing, and the next one a minute later does", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
  await context.clock.install();
  const [page, other] = [await context.newPage(), await context.newPage()];
  await visit(page, world, mine);
  await page.goto(mine.url);
  const later = `later${randomUUID().slice(0, 8)}`;
  await expect(shown(page).getByText(mine.word).first()).toBeVisible({ timeout: 45_000 });
  await mine.say(`This tab has the server's yes: ${later}`);
  await expect.poll(() => saved(page, later), { timeout: 20_000 }).toBe(true);
  let asked = 0;
  const [answered, deliver] = [gate(), gate()];
  await page.route(url => FACTS.test(url.pathname), async route => {
    if (++asked > 1) return route.fallback();
    const response = await route.fetch();
    expect(response.status()).toBe(200);
    answered.open();
    await deliver.opened;
    await route.fulfill({ response });
  });
  // Something between the other tab and the server refuses its question.
  await hold(other, APP);
  await other.route(url => FACTS.test(url.pathname), route => route.fulfill({ status: 404, json: { error: "Not found" } }));
  await refusedAt(other, mine.url);
  await answered.opened;
  const noted = () => page.evaluate(() => localStorage.getItem("paperclip:last-screen-refused"));
  const first = await noted();
  await refusedAt(other, mine.url);
  await expect.poll(noted).not.toBe(first);
  // From here on nothing happens in the chat.
  const heard = page.waitForEvent("requestfinished", request => FACTS.test(new URL(request.url()).pathname));
  deliver.open();
  await heard;
  await page.evaluate(() => new Promise(resolve => setTimeout(resolve, 1_500))); // A yes that counts would save at once.
  expect(await saved(page, mine.word)).toBe(false);
  expect(asked).toBe(1);
  await page.clock.fastForward(60_000);
  await expect.poll(() => saved(page, mine.word), { timeout: 20_000 }).toBe(true);
  expect(asked).toBe(2);
  await context.close();
});

test("the server's answer: six facts, and a no at once when rights or sign-in end outside this server", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const { user } = await (await person.request.get(`${world.origin}/api/auth/get-session`)).json();
  const at = (agent: string, company = world.company.issuePrefix) => `${world.origin}/api/companies/by-prefix/${company}/chats/${agent}`;
  const ask = async (request: APIRequestContext, address = at(mine.agent.id)) => {
    const response = await request.get(`${address}/facts`);
    const { date, ...headers } = response.headers();
    return { status: response.status(), body: await response.text(), headers };
  };
  const yes = await ask(person.request);
  expect(yes.status).toBe(200);
  expect(yes.headers["cache-control"]).toBe("private, no-store");
  expect(Object.keys(yes.headers).filter(name => ["etag", "server-timing"].includes(name))).toEqual([]);
  const { signIn, ...facts } = JSON.parse(yes.body);
  expect(facts).toEqual({ userId: user.id, companyId: world.company.id, agentId: mine.agent.id, conversationId: mine.issue.id, mayRead: true });
  expect(signIn).toMatch(/^[\w-]{43}$/);

  // One and the same no, whatever is missing.
  const no = await ask(person.request, at("nobody-here"));
  expect(no.status).toBe(404);
  const admin = await world.member(browser);
  const { user: outsider } = await (await admin.request.get(`${world.origin}/api/auth/get-session`)).json();
  await chat(world, admin, { agent: mine.agent });
  expect((await ask(admin.request)).status).toBe(200);
  await world.sql`insert into instance_user_roles (user_id, role) values (${outsider.id}, 'instance_admin')`;
  await world.sql`delete from company_memberships where principal_id = ${outsider.id}`;
  expect(await ask(admin.request), "an instance admin who is no member").toEqual(no);
  expect(await ask(person.request, at(mine.agent.id, "NOPE")), "no such company").toEqual(no);
  expect(await ask(person.request, at(mine.agent.id, "%00")), "no company's prefix").toEqual(no);

  // What this server remembers of the person's rights still says yes.
  await person.request.get(`${at(mine.agent.id)}/bootstrap`);
  await world.sql`update company_memberships set status = 'suspended' where principal_id = ${user.id}`;
  expect(await ask(person.request), "suspended").toEqual(no);
  await world.sql`update company_memberships set status = 'active' where principal_id = ${user.id}`;
  expect((await ask(person.request)).body, "and active again").toBe(yes.body);
  const nobody = await browser.newContext();
  await world.sql`update session set expires_at = now() - interval '1 minute' where user_id = ${user.id}`;
  const ended = await ask(person.request);
  expect(ended.status, "the sign-in has run out").toBe(401);
  expect(ended.body).toBe((await ask(nobody.request)).body);
  await nobody.close();
});

test("a record that can't be read stops no deletion: a text older than 24 hours is never drawn", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
  const page = await context.newPage();
  await visit(page, world, mine);
  const state = await context.storageState();
  const count = () => page.evaluate(() => Object.keys(localStorage).filter(key => key.startsWith("paperclip:last-screen:")).length);
  /** Before and behind every chat of the company, in whatever order the browser lists them, and as young as can be. */
  const spoil = (page: Page, at: number) => page.evaluate(at => {
    for (const place of ["0", "zzz"]) for (const [i, text] of ["null", "5", "no record", "{}"].entries()) {
      localStorage.setItem(`paperclip:last-screen:v1:/${place}/chats/${i}`, `${at}\n${text}`);
    }
  }, at);
  const later = Date.now() + 30 * 3_600_000;
  await spoil(page, later);
  await context.clock.install({ time: later });
  await watch(context, mine.word);
  const start = await hold(page, APP);
  const answered = page.waitForResponse(response => FACTS.test(new URL(response.url()).pathname));
  await page.goto(mine.url, { waitUntil: "commit" });
  await (await answered).finished();
  await expect.poll(count).toBe(0);
  expect(await seen(page)).toEqual({ pictures: 0, words: 0 });
  start();
  await context.close();

  // The click on "Sign out" deletes beside such records too, before the server has answered.
  const beside = await browser.newContext({ storageState: state, serviceWorkers: "block" });
  const tab = await beside.newPage();
  await inbox(tab, world);
  await spoil(tab, Date.now());
  expect(await saved(tab, mine.word)).toBe(true);
  const answer = await hold(tab, /\/auth\/sign-out$/);
  await tab.getByRole("button", { name: "Open account menu" }).click();
  await tab.getByRole("button", { name: "Sign out" }).click();
  await expect.poll(() => tab.evaluate(() => Object.keys(localStorage).filter(key => key.startsWith("paperclip:last-screen:")).length)).toBe(0);
  answer();
  await beside.close();
});

test("a company the person has lost: its chats' texts go when they open another company, also after a new build", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const other = await world.post(world.owner.request, "companies", { name: "Another company" });
  const { inviteUrl } = await world.post(world.owner.request, `companies/${other.id}/invites`, { allowedJoinTypes: "human", humanRole: "operator" });
  await world.post(person.request, `invites/${new URL(inviteUrl, world.origin).pathname.split("/").at(-1)}/accept`, { requestType: "human" });
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
  const page = await context.newPage();
  await visit(page, world, mine);
  await world.post(world.owner.request, `companies/${world.company.id}/members/${person.membershipId}`, { status: "suspended" }, "PATCH");
  // A new build doesn't read what the one before it had kept of the company, and removes it.
  await page.evaluate(() => { for (const key of Object.keys(localStorage)) if (key.startsWith("paperclip:query-cache:")) localStorage.removeItem(key); });
  await inbox(page, { ...world, company: other });
  await expect.poll(() => saved(page, mine.word), { timeout: 20_000 }).toBe(false);
  await context.close();
});

test("a first sign-out with a full storage: no other tab saves the text again", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
  const [first, second] = [await context.newPage(), await context.newPage()];
  await visit(first, world, mine);
  for (const tab of [first, second]) {
    await tab.goto(mine.url);
    await expect(shown(tab).getByText(mine.word).first()).toBeVisible({ timeout: 45_000 });
  }
  const word = `later${randomUUID().slice(0, 8)}`;
  await mine.say(`Both tabs have the server's yes: ${word}`);
  await expect.poll(() => saved(second, word), { timeout: 20_000 }).toBe(true);
  const answer = await hold(first, /\/auth\/sign-out$/);
  await first.getByRole("button", { name: "Open account menu" }).click();
  await fill(first);
  await first.getByRole("button", { name: "Sign out" }).click();
  await expect.poll(() => saved(first, mine.word)).toBe(false);
  await second.goto(`${world.origin}/favicon.svg`);
  expect(await saved(second, mine.word)).toBe(false);
  answer();
  await context.close();
});

test("a page without a build's stamp saves nothing", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
  const page = await context.newPage();
  await inbox(page, world);
  const stamp = /<meta name="paperclip-build-commit"[^>]*>/;
  await page.route(mine.url, async route => {
    const response = await route.fetch(), body = await response.text();
    expect(body).toMatch(stamp);
    await route.fulfill({ response, body: body.replace(stamp, "") });
  });
  await page.goto(mine.url);
  await expect(shown(page).getByText(mine.word).first()).toBeVisible({ timeout: 45_000 });
  await page.evaluate(() => new Promise(resolve => setTimeout(resolve, 3_000))); // A still chat is saved after one second.
  await page.goto(`${world.origin}/favicon.svg`);
  expect(await saved(page, mine.word)).toBe(false);
  await context.close();
});

test("the opening's first question gets no answer: the open chat asks again and is saved", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
  const page = await context.newPage();
  await inbox(page, world);
  await page.route(url => FACTS.test(url.pathname), route => route.abort(), { times: 1 });
  await page.goto(mine.url);
  await expect(shown(page).getByText(mine.word).first()).toBeVisible({ timeout: 45_000 });
  await expect.poll(() => saved(page, mine.word), { timeout: 20_000 }).toBe(true);
  await context.close();
});

test("an answer that is chosen but not sent is never saved, whichever of the card's questions is open", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const option = (id: string) => ({ id, label: `Option ${id}`, description: `What ${id} means.` });
  await world.post(person.request, `issues/${mine.issue.id}/interactions`, {
    kind: "ask_user_questions", title: "Tiles", payload: { version: 1, title: "Tiles", questions: [
      { id: "side", prompt: "Which side first?", selectionMode: "single", options: [option("north"), option("south")] },
      { id: "day", prompt: "Which day?", selectionMode: "single", options: [option("monday"), option("friday")] },
    ] },
  });
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
  const page = await context.newPage();
  await visit(page, world, mine);
  const card = page.getByTestId("task-chat-composer-takeover");
  const reopen = async () => {
    const opened = Date.now();
    const start = await hold(page, APP);
    await page.goto(mine.url, { waitUntil: "commit" });
    await stands(page, mine.word);
    const inCard = await picture(page).evaluate(text => {
      const box = (text.lastElementChild!.firstElementChild as HTMLElement).getBoundingClientRect();
      return { words: text.lastElementChild!.textContent, parts: text.lastElementChild!.querySelectorAll("div").length, height: Math.round(box.height) };
    });
    start();
    await expect(shown(page).getByText(mine.word).first()).toBeVisible({ timeout: 45_000 });
    await expect(card).toBeVisible();
    // From now on leaving saves: the server has said yes to this visit.
    await expect.poll(() => page.evaluate(() => Math.max(...Object.keys(localStorage).filter(key => key.startsWith("paperclip:last-screen:v1:"))
      .map(key => parseInt(localStorage.getItem(key)!, 10)))), { timeout: 20_000 }).toBeGreaterThan(opened + 1);
    return inCard;
  };
  const untouched = await reopen();
  expect(untouched.words).toContain("Option south");
  await card.getByRole("radio", { name: "Option south" }).click();
  await expect(card.getByRole("radio", { name: "Option south" })).toBeChecked();
  await page.goto(`${world.origin}/favicon.svg`);
  const chosen = await reopen();
  expect(chosen, "only the card's empty box").toEqual({ words: "", parts: 1, height: untouched.height });
  // On the second question nothing looks chosen, but the first one has its answer.
  await expect(card.getByRole("radio", { name: "Option south" })).toBeChecked();
  await card.getByRole("button", { name: "Next", exact: true }).click();
  await expect(card.getByText("Which day?")).toBeVisible();
  await page.goto(`${world.origin}/favicon.svg`);
  expect(await reopen()).toMatchObject({ words: "", parts: 1 });
  await context.close();
});

test("another question of the open card is turned to: the saved card shows that one", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const question = (id: string) => ({ id, prompt: `Which ${id}?`, answerMode: "single_select", required: false,
    options: ["one", "two"].map(option => ({ id: `${id}-${option}`, label: `${id} ${option}`, description: "Either will do." })) });
  await world.post(person.request, `issues/${mine.issue.id}/interactions`, { kind: "ask_user_questions", title: "Tiles",
    payload: { version: 1, title: "Tiles", questionSet: { schema: "paperclip.question_set.v1", title: "Tiles", questions: [question("side"), question("day")] } } });
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
  const page = await context.newPage();
  await inbox(page, world);
  await page.goto(mine.url);
  await expect.poll(() => saved(page, "side one"), { timeout: 45_000 }).toBe(true);
  const card = page.getByTestId("task-chat-composer-takeover");
  await card.getByRole("radio", { name: "side two" }).click();
  await card.getByRole("button", { name: "Skip", exact: true }).click();
  await expect.poll(() => saved(page, "day one"), { timeout: 20_000 }).toBe(true);
  expect(await saved(page, "side one")).toBe(false);
  await context.close();
});

for (const left of ["at once", "a while later"]) {
  test(`phone: an answer is chosen and the page left ${left}: no word stands elsewhere on the next opening`, async ({ world, browser }) => {
    const person = await world.member(browser);
    const mine = await chat(world, person, { card: true });
    const context = await browser.newContext({ viewport: { width: 390, height: 844 }, deviceScaleFactor: 3, isMobile: true, hasTouch: true,
      storageState: await person.context.storageState(), serviceWorkers: "block" });
    const page = await context.newPage();
    await tell(context);
    await page.goto(mine.url);
    await expect.poll(() => saved(page, "Which side first?"), { timeout: 45_000 }).toBe(true);
    await page.getByTestId("task-chat-composer-takeover").getByRole("radio", { name: "South" }).tap();
    if (left !== "at once") await expect.poll(() => saved(page, "Which side first?"), { timeout: 20_000 }).toBe(false);
    await page.goto(`${world.origin}/favicon.svg`);
    expect(await saved(page, "Which side first?")).toBe(false);
    await watchPlaces(context);
    const start = await hold(page, APP);
    await page.goto(mine.url, { waitUntil: "commit" });
    await expect(picture(page).getByText("tiles").last()).toBeVisible();
    start();
    await expect(shown(page).getByText(mine.word).first()).toBeAttached({ timeout: 45_000 });
    await expect(picture(page)).toHaveCount(0);
    const { picture: frames, app } = await page.evaluate(() => (window as unknown as { places: { picture: Word[][]; app: Word[] } }).places);
    expect(frames[0].length).toBeGreaterThan(10);
    expect(moved(frames[0], app)).toEqual([]);
    await context.close();
  });
}

test("an agent's reasoning is never saved, its messages are", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const { user } = await (await person.request.get(`${world.origin}/api/auth/get-session`)).json();
  // A reply that still runs, as a runner writes it: a thought, a thought with headlines, and a message in between.
  const runId = randomUUID(), questionId = randomUUID(), asked = new Date(Date.now() + 60_000), at = new Date(+asked + 1_000);
  const items = [{ kind: "reasoning", text: "Plain thought about the shed." }, { kind: "agentMessage", channel: "progress", text: "I am opening the plan." },
    { kind: "reasoning", text: "**Weighing the sides**\n\nThe thought below a headline." }];
  await world.sql`update agents set adapter_type = 'paperclip_runner' where id = ${mine.agent.id}`;
  await world.sql`insert into issue_comments (id, company_id, issue_id, author_type, author_user_id, body, created_at, updated_at)
    values (${questionId}, ${world.company.id}, ${mine.issue.id}, 'user', ${user.id}, 'What does the plan say?', ${asked}, ${asked})`;
  await world.sql`insert into heartbeat_runs (id, company_id, agent_id, issue_id, native_issue_id, runtime_mode, status, created_at, started_at, updated_at, context_snapshot)
    values (${runId}, ${world.company.id}, ${mine.agent.id}, ${mine.issue.id}, ${mine.issue.id}, 'native', 'running', ${at}, ${at}, ${at},
      ${world.sql.json({ issueId: mine.issue.id, conversationSessionGeneration: mine.issue.conversationSessionGeneration, wakeCommentId: questionId })})`;
  for (const [seq, payload] of items.entries()) await world.sql`insert into heartbeat_run_events (company_id, agent_id, run_id, seq, event_type, created_at, payload)
    values (${world.company.id}, ${mine.agent.id}, ${runId}, ${seq + 1}, 'item.completed', ${at}, ${world.sql.json({ prpEvent: {
      schema: "paperclip.prp.event.v1", schemaVersion: 1, eventType: "item.completed", runId, emittedAt: at.toISOString(), itemId: `item-${seq}`, payload } })})`;
  try {
    const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
    const page = await context.newPage();
    await inbox(page, world);
    await page.goto(mine.url);
    for (const text of ["Plain thought about the shed.", "The thought below a headline.", "I am opening the plan."]) {
      await expect(shown(page).getByText(text).first(), "it stands in the chat, and nobody opened anything").toBeVisible({ timeout: 45_000 });
    }
    await expect.poll(() => saved(page, "I am opening the plan."), { timeout: 20_000 }).toBe(true);
    await page.goto(`${world.origin}/favicon.svg`);
    for (const text of ["Plain thought", "Weighing the sides", "below a headline"]) expect(await saved(page, text), text).toBe(false);
    await context.close();
  } finally { await world.sql`update heartbeat_runs set status = 'cancelled', finished_at = now() where id = ${runId}`; }
});

test("the opened details under a failed reply are never saved, the line above them is", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const { user } = await (await person.request.get(`${world.origin}/api/auth/get-session`)).json();
  // A reply that failed, as a runner leaves it. It stays the chat's newest.
  const runId = randomUUID(), questionId = randomUUID(), asked = new Date(Date.now() + 60_000), ended = new Date(+asked + 15_000);
  await world.sql`update agents set adapter_type = 'paperclip_runner' where id = ${mine.agent.id}`;
  await world.sql`insert into issue_comments (id, company_id, issue_id, author_type, author_user_id, body, created_at, updated_at)
    values (${questionId}, ${world.company.id}, ${mine.issue.id}, 'user', ${user.id}, 'How many tiles are there?', ${asked}, ${asked})`;
  await world.sql`insert into heartbeat_runs (id, company_id, agent_id, issue_id, native_issue_id, runtime_mode, status, error, error_code, created_at, started_at, finished_at, updated_at, context_snapshot)
    values (${runId}, ${world.company.id}, ${mine.agent.id}, ${mine.issue.id}, ${mine.issue.id}, 'native', 'failed', 'What the provider wrote about it.', 'native_provider_model_rejected',
      ${asked}, ${asked}, ${ended}, ${ended}, ${world.sql.json({ issueId: mine.issue.id, conversationSessionGeneration: mine.issue.conversationSessionGeneration, wakeCommentId: questionId })})`;
  await world.sql`insert into heartbeat_run_events (company_id, agent_id, run_id, seq, event_type, created_at, payload)
    values (${world.company.id}, ${mine.agent.id}, ${runId}, 1, 'item.completed', ${ended}, ${world.sql.json({ prpEvent: {
      schema: "paperclip.prp.event.v1", schemaVersion: 1, eventType: "item.completed", runId, emittedAt: ended.toISOString(), itemId: "item-1",
      payload: { kind: "agentMessage", channel: "progress", text: "I am counting them." } } })})`;
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block", viewport: { width: 1280, height: 1300 } });
  const page = await context.newPage();
  await inbox(page, world);
  await page.goto(mine.url);
  await shown(page).getByRole("button", { name: /^Model unavailable/ }).click({ timeout: 45_000 });
  await expect(shown(page).getByText("What the provider wrote about it.")).toBeVisible();
  const later = `later${randomUUID().slice(0, 8)}`;
  await mine.say(`It is saved with the details open: ${later}`);
  await expect(shown(page).getByText(later)).toBeAttached({ timeout: 20_000 });
  await page.getByTestId("task-chat-scroller").hover();
  await page.mouse.wheel(0, 3_000);
  await expect.poll(() => saved(page, later), { timeout: 20_000 }).toBe(true);
  await page.goto(`${world.origin}/favicon.svg`);
  expect(await saved(page, "Model unavailable")).toBe(true);
  for (const text of ["What the provider wrote", "View run"]) expect(await saved(page, text), text).toBe(false);
  await context.close();
});

test("the agent's name now belongs to another agent: nothing is drawn", async ({ world, browser }) => {
  const person = await world.member(browser);
  const name = `Reused ${randomUUID().slice(0, 8)}`;
  const agent = await world.agent(name);
  const mine = await chat(world, person, { agent });
  mine.url = `${world.origin}/${world.company.issuePrefix}/chats/${name.toLowerCase().replace(" ", "-")}`;
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
  const page = await context.newPage();
  await visit(page, world, mine);
  await world.post(world.owner.request, `agents/${agent.id}`, { name: `${name} old` }, "PATCH");
  await chat(world, person, { agent: await world.agent(name) });
  await watch(context, mine.word);
  await page.goto(mine.url);
  await expect(shown(page).getByText("The word is").first()).toBeVisible({ timeout: 45_000 });
  expect(await seen(page)).toEqual({ pictures: 0, words: 0 });
  expect(await saved(page, mine.word)).toBe(false);
  await context.close();
});

test("a sign-out in another tab takes the text away at once, and keeps an answer on its way from drawing it", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
  const open = async (held: RegExp) => {
    const page = await context.newPage();
    const release = await hold(page, held);
    await page.goto(mine.url, { waitUntil: "commit" });
    return { page, release };
  };
  const signOut = async (tab: Page) => {
    await tab.getByRole("button", { name: "Open account menu" }).click();
    await tab.getByRole("button", { name: "Sign out" }).click();
    await expect(tab.getByRole("heading", { name: "Sign in to Paperclip" })).toBeVisible({ timeout: 20_000 });
  };
  const other = await context.newPage();
  await visit(other, world, mine);
  await inbox(other, world);
  const standing = await open(APP);
  await stands(standing.page, mine.word);
  await signOut(other);
  await expect(picture(standing.page)).toHaveCount(0);
  expect(await saved(standing.page, mine.word)).toBe(false);
  await standing.page.close();

  // Again, with the server's yes on its way while the other tab signs out.
  await signIn(world, context, person);
  await visit(other, world, mine);
  await inbox(other, world);
  await watch(context, mine.word);
  const waiting = await context.newPage();
  const { open: deliver, opened } = gate();
  const answered = gate();
  await waiting.route(url => FACTS.test(url.pathname), async route => {
    const response = await route.fetch();
    expect(response.status()).toBe(200);
    answered.open();
    await opened;
    await route.fulfill({ response }).catch(() => {}); // The page no longer waits for it.
  });
  await hold(waiting, APP);
  await waiting.goto(mine.url, { waitUntil: "commit" });
  await answered.opened;
  const ended = waiting.waitForEvent("requestfailed", request => FACTS.test(new URL(request.url()).pathname));
  await signOut(other);
  await ended;
  deliver();
  await waiting.evaluate(() => new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve))));
  expect(await seen(waiting)).toEqual({ pictures: 0, words: 0 });
  await context.close();
});

test("a sign-out deletes the saved text, and no open tab saves it again", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
  const [first, second] = [await context.newPage(), await context.newPage()];
  await visit(first, world, mine);
  for (const tab of [first, second]) {
    await tab.goto(mine.url);
    await expect(shown(tab).getByText(mine.word).first()).toBeVisible({ timeout: 45_000 });
  }
  await first.getByRole("button", { name: "Open account menu" }).click();
  await first.getByRole("button", { name: "Sign out" }).click();
  await expect(first.getByRole("heading", { name: "Sign in to Paperclip" })).toBeVisible({ timeout: 20_000 });
  expect(await saved(first, mine.word)).toBe(false);
  // Leaving the second tab is the moment at which it would save.
  await second.goto(`${world.origin}/favicon.svg`);
  expect(await saved(second, mine.word)).toBe(false);
  await context.close();
});

test("after 24 hours the saved text is gone: on any page's load, and in a tab that stays open", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
  const page = await context.newPage();
  await visit(page, world, mine);
  const state = await context.storageState();
  await context.close();
  const HOUR = 3_600_000;
  for (const [hours, url, young] of [[23.5, mine.url, true], [24, mine.url, false], [24, `${world.origin}/${world.company.issuePrefix}/inbox`, false]] as const) {
    const later = await browser.newContext({ storageState: state, serviceWorkers: "block" });
    await later.clock.install({ time: Date.now() + hours * HOUR });
    const tab = await later.newPage();
    await watch(later, mine.word);
    await hold(tab, APP);
    await tab.goto(url, { waitUntil: "commit" });
    if (young) await stands(tab, mine.word);
    else {
      await expect.poll(() => saved(tab, mine.word)).toBe(false);
      expect((await seen(tab)).pictures).toBe(0);
    }
    await later.close();
  }
  // Young when the page begins, too old when the server has answered. The page's clock stands still in between.
  const limit = 23 * HOUR + 50 * 60_000 + parseInt(state.origins.flatMap(origin => origin.localStorage).find(({ name }) => name.startsWith("paperclip:last-screen:"))!.value, 10);
  const between = await browser.newContext({ storageState: state, serviceWorkers: "block" });
  await between.clock.install({ time: limit - 60_000 });
  await between.clock.pauseAt(limit - 1_000);
  const slow = await between.newPage();
  await watch(between, mine.word);
  await hold(slow, APP);
  const answer = await hold(slow, FACTS);
  await slow.goto(mine.url, { waitUntil: "commit" });
  expect(await saved(slow, mine.word)).toBe(true);
  await slow.clock.fastForward(2_000);
  answer();
  await expect.poll(() => saved(slow, mine.word)).toBe(false);
  expect((await seen(slow)).pictures).toBe(0);
  await between.close();
  // A tab on another page, open the whole time.
  const open = await browser.newContext({ storageState: state, serviceWorkers: "block" });
  await open.clock.install();
  const tab = await open.newPage();
  await tab.goto(`${world.origin}/${world.company.issuePrefix}/inbox`);
  await expect(tab.getByRole("button", { name: "Open account menu" })).toBeVisible({ timeout: 45_000 });
  expect(await saved(tab, mine.word)).toBe(true);
  await tab.clock.fastForward(24 * HOUR);
  await expect.poll(() => saved(tab, mine.word)).toBe(false);
  await open.close();
});

for (const reopened of ["the chat", "another page"]) {
  test(`the browser is closed for more than 24 hours, then opens ${reopened}: the text is never drawn and is gone before the app starts`, async ({ world, browser }) => {
    const person = await world.member(browser);
    const mine = await chat(world, person);
    const profile = await mkdtemp(path.join(tmpdir(), "last-screen-profile-"));
    // A real browser on a real profile: closing it ends its process, and only what is on the disk comes back.
    const open = async (hours: number) => {
      const context = await browser.browserType().launchPersistentContext(profile, {
        channel: test.info().project.use.channel, serviceWorkers: "block", viewport: { width: 1440, height: 900 },
      });
      if (hours) await context.clock.install({ time: Date.now() + hours * 3_600_000 });
      await watch(context, mine.word);
      return { context, page: context.pages()[0] ?? await context.newPage() };
    };
    const first = await open(0);
    await signIn(world, first.context, person);
    await visit(first.page, world, mine);
    await first.context.close();

    // Closing deletes nothing: an hour later the text still stands there.
    const soon = await open(1);
    await hold(soon.page, APP);
    await soon.page.goto(mine.url, { waitUntil: "commit" });
    await stands(soon.page, mine.word);
    await soon.context.close();

    const late = await open(25);
    const start = await hold(late.page, APP);
    await late.page.goto(reopened === "the chat" ? mine.url : `${world.origin}/${world.company.issuePrefix}/inbox`, { waitUntil: "commit" });
    await expect(late.page.locator("#root")).toBeAttached();
    expect(await saved(late.page, mine.word), "gone before the app starts").toBe(false);
    expect(await seen(late.page)).toEqual({ pictures: 0, words: 0 });
    start();
    if (reopened === "the chat") await expect(shown(late.page).getByText(mine.word).first()).toBeVisible({ timeout: 45_000 });
    else await expect(late.page.getByRole("button", { name: "Open account menu" })).toBeVisible({ timeout: 45_000 });
    expect((await seen(late.page)).pictures).toBe(0);
    await late.context.close();
  });
}

test("the click on Sign out counts, not the server's answer: no tab saves or keeps the text", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
  const [first, second] = [await context.newPage(), await context.newPage()];
  await visit(first, world, mine);
  for (const tab of [first, second]) {
    await tab.goto(mine.url);
    await expect(shown(tab).getByText(mine.word).first()).toBeVisible({ timeout: 45_000 });
  }
  const answer = await hold(first, /\/auth\/sign-out$/);
  await first.getByRole("button", { name: "Open account menu" }).click();
  await first.getByRole("button", { name: "Sign out" }).click();
  await expect.poll(() => saved(first, mine.word)).toBe(false);
  // Leaving is the moment at which a tab would save. The server still knows nothing of the sign-out.
  await second.goto(`${world.origin}/favicon.svg`);
  expect(await saved(second, mine.word)).toBe(false);
  await first.goto(`${world.origin}/favicon.svg`);
  expect(await saved(first, mine.word)).toBe(false);
  answer();
  await context.close();
});

test("the app never starts: a tab left on the startup error still deletes the text after 24 hours", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
  const page = await context.newPage();
  await visit(page, world, mine);
  await context.clock.install();
  const fail = gate();
  await page.route(url => APP.test(url.pathname), async route => { await fail.opened; await route.abort(); });
  await page.goto(mine.url, { waitUntil: "commit" });
  await stands(page, mine.word);
  fail.open();
  await expect(page.getByRole("heading", { name: "Paperclip couldn’t start" })).toBeVisible();
  await expect(picture(page)).toHaveCount(0);
  expect(await saved(page, mine.word)).toBe(true);
  await context.clock.fastForward(24 * 3_600_000);
  await context.clock.runFor(11_000); // One wake check even if the computer slept.
  expect(await saved(page, mine.word)).toBe(false);
  await context.close();
});

for (const replaced of [false, true]) {
  test(`the stylesheet arrives after ten seconds: a timely yes draws nothing and ${replaced ? "leaves a newer record alone" : "deletes its record"}`, async ({ world, browser }) => {
    const person = await world.member(browser);
    const mine = await chat(world, person);
    const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
    const page = await context.newPage();
    await visit(page, world, mine);
    await context.clock.install();
    await watch(context, mine.word);
    await hold(page, APP);
    const style = await hold(page, /\/assets\/.*\.css$/);
    const answer = page.waitForResponse(response => FACTS.test(new URL(response.url()).pathname));
    await page.goto(mine.url, { waitUntil: "commit" });
    expect((await answer).status()).toBe(200);
    await expectOpeningYes(page);
    expect(await page.evaluate(() => document.body === null)).toBe(true);
    expect(await saved(page, mine.word)).toBe(true);
    await context.clock.fastForward(11_000);
    const later = `later${randomUUID().slice(0, 8)}`;
    if (replaced) {
      await mine.say(later);
      const other = await context.newPage();
      await visit(other, world, { ...mine, word: later });
      await other.close();
    }
    style();
    await page.locator("body").waitFor({ state: "attached" });
    expect((await seen(page)).pictures).toBe(0);
    expect(await saved(page, replaced ? later : mine.word)).toBe(replaced);
    await context.close();
  });
}

test("a message still on its way to the server is not copied into another tab's last screen", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
  const page = await context.newPage();
  await tell(context);
  await inbox(page, world);
  await page.goto(mine.url);
  await expect.poll(() => saved(page, mine.word)).toBe(true);
  const pending = `sending${randomUUID().slice(0, 8)}`;
  const send = gate();
  const started = gate();
  await page.route(url => /\/api\/issues\/[^/]+(\/comments)?$/.test(url.pathname), async route => {
    const request = route.request();
    if (request.method() !== "POST" || !request.postData()?.includes(pending)) return route.continue();
    started.open();
    await send.opened;
    await route.continue();
  });
  await page.getByTestId("task-chat-composer-input").first().click();
  await page.keyboard.type(pending);
  await page.keyboard.press("Enter");
  await started.opened;
  await expect(shown(page).getByText(pending)).toBeVisible();
  // Observe a new save with the pending bubble on screen, not the old record from before the send.
  const lastSave = () => page.evaluate(() => (window as unknown as { savedAt: number }).savedAt);
  const before = await lastSave();
  await expect.poll(lastSave).toBeGreaterThan(before);
  const other = await context.newPage();
  await hold(other, APP);
  await other.goto(mine.url, { waitUntil: "commit" });
  await stands(other, mine.word);
  await expect(picture(other).getByText(pending)).toHaveCount(0);
  expect(await saved(other, pending)).toBe(false);
  send.open();
  await expect.poll(() => saved(page, pending)).toBe(true);
  await context.close();
});

for (const screen of ["desktop", "phone"]) {
  test(`${screen}: a message the server holds for the agent's next turn stays in the last screen, and after Stop it doesn't`, async ({ world, browser }) => {
    const { defaultBrowserType: _, ...device } = devices[screen === "phone" ? "Pixel 7" : "Desktop Chrome"];
    const person = await world.member(browser);
    const mine = await chat(world, person);
    await works(world, mine, "sleep", ["600"]);
    const say = (body: string, attachmentIds: string[] = []) => world.post(person.request, `issues/${mine.issue.id}/comments`, { body, attachmentIds, clientRequestId: randomUUID() });
    const running = async () => (await (await person.request.get(`${world.origin}/api/issues/${mine.issue.id}/live-runs`)).json()).filter((run: { status: string }) => run.status === "running").length;
    await say("Please begin.");
    await expect.poll(running, { timeout: 30_000 }).toBe(1);
    const upload = await person.request.post(`${world.origin}/api/companies/${world.company.id}/issues/${mine.issue.id}/attachments`, {
      headers: { Origin: world.origin }, multipart: { file: { name: "tiles.txt", mimeType: "text/plain", buffer: Buffer.from("made-up numbers") } },
    });
    expect(upload.ok()).toBe(true);
    const held = `held${randomUUID().slice(0, 8)}`;
    await say(held, [(await upload.json()).id]);

    const context = await browser.newContext({ ...device, storageState: await person.context.storageState(), serviceWorkers: "block" });
    const page = await context.newPage();
    await tell(context);
    await inbox(page, world);
    await page.goto(mine.url);
    const message = shown(page).locator('[data-conversation-message="human"]').filter({ hasText: held });
    await expect(message.getByText("Waiting", { exact: true })).toBeVisible({ timeout: 45_000 });
    await expect.poll(() => saved(page, held), { timeout: 20_000 }).toBe(true);
    await page.goto(`${world.origin}/favicon.svg`);
    await watchPlaces(context);
    const start = await hold(page, APP);
    await page.goto(mine.url, { waitUntil: "commit" });
    await stands(page, held);
    start();
    await expect(message.getByText("Waiting", { exact: true })).toBeVisible({ timeout: 45_000 });
    await expect(picture(page)).toHaveCount(0);
    const { picture: frames, app } = await page.evaluate(() => (window as unknown as { places: { picture: Word[][]; app: Word[] } }).places);
    expect(frames.length).toBeGreaterThan(0);
    expect(moved(frames.at(-1)!, app)).toEqual([]);

    // Now it waits for the person. Without its "Send now" it would look sent.
    await page.getByRole("button", { name: "Stop", exact: true }).click();
    await expect(message.getByRole("button", { name: "Send queued messages" })).toBeVisible({ timeout: 45_000 });
    await expect.poll(() => saved(page, held), { timeout: 20_000 }).toBe(false);
    expect(await saved(page, mine.word)).toBe(true);
    await context.close();
  });
}

test("the server's yes takes longer than ten seconds: nothing is drawn and the text is deleted", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
  const page = await context.newPage();
  await visit(page, world, mine);
  await watch(context, mine.word);
  await hold(page, APP);
  const answer = await hold(page, FACTS);
  const ended = page.waitForEvent("requestfailed", { predicate: request => FACTS.test(new URL(request.url()).pathname), timeout: 30_000 });
  await page.goto(mine.url, { waitUntil: "commit" });
  await ended;
  await expect.poll(() => saved(page, mine.word)).toBe(false);
  answer();
  expect(await seen(page)).toEqual({ pictures: 0, words: 0 });
  await context.close();
});

test("the person loses access after the server's yes: the app's refusal takes the text away and deletes it", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
  const page = await context.newPage();
  await visit(page, world, mine);
  const start = await hold(page, APP);
  const reads = await hold(page, /^\/api\/(?!.*\/facts$)/);
  await page.goto(mine.url, { waitUntil: "commit" });
  await stands(page, mine.word);
  await world.post(world.owner.request, `companies/${world.company.id}/members/${person.membershipId}`, { status: "suspended" }, "PATCH");
  start();
  reads();
  await expect(page.getByText("No organization access", { exact: true })).toBeVisible({ timeout: 45_000 });
  await expect(picture(page)).toHaveCount(0);
  await expect(page.getByText(mine.word)).toHaveCount(0);
  expect(await saved(page, mine.word)).toBe(false);
  await context.close();
});

test("a chat opened inside the app is saved too, and the next opening shows it", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
  const page = await context.newPage();
  await inbox(page, world);
  await page.getByRole("link", { name: mine.agent.name }).first().click();
  await expect(shown(page).getByText(mine.word).first()).toBeVisible({ timeout: 45_000 });
  await expect.poll(() => saved(page, mine.word)).toBe(true);
  const address = page.url();
  await hold(page, APP);
  await page.goto(address, { waitUntil: "commit" });
  await stands(page, mine.word);
  await context.close();
});

for (const started of [false, true]) {
  test(`Back to the page the browser kept, left ${started ? "with the chat open" : "while the text stood there"}: the text does not come back with it`, async ({ world, browser }) => {
    const person = await world.member(browser);
    const mine = await chat(world, person);
    // Playwright turns off the memory in which a browser keeps the page a person has left. People have it on.
    const keeping = await browser.browserType().launch({ channel: test.info().project.use.channel, ignoreDefaultArgs: ["--disable-back-forward-cache"] });
    try {
      const context = await keeping.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
      const page = await context.newPage();
      await visit(page, world, mine);
      await context.addInitScript(() => addEventListener("pageshow", event => {
        // The very first moment: what the browser may draw before any other code of the page has run.
        const { notRestoredReasons: why } = performance.getEntriesByType("navigation")[0] as unknown as { notRestoredReasons?: object };
        const stands = document.getElementById("last-screen")
          ?? document.querySelector('[data-testid="task-chat-last-screen"]')?.shadowRoot?.getElementById("last-screen");
        console.log(`back ${event.persisted ? "kept" : `new, ${JSON.stringify(why)}`} ${stands ? 1 : 0}`);
      }, { capture: true }));
      const told: string[] = [];
      page.on("console", message => { if (message.text().startsWith("back ")) told.push(message.text()); });
      // The app has started and still waits for the chat: the text stands in the chat's own place.
      const reads = started ? null : await hold(page, /^\/api\/(?!.*\/facts$)/);
      await page.goto(mine.url);
      await expect((started ? shown(page) : picture(page)).getByText(mine.word).first()).toBeVisible({ timeout: 45_000 });
      await page.goto(`${world.origin}/favicon.svg`);
      // The sign-in ends elsewhere: this browser hasn't noticed.
      await world.post(context.request, "auth/sign-out", {});
      told.length = 0;
      await page.goBack({ waitUntil: "commit" });
      // Chrome first repeats the page's older lines.
      await expect.poll(() => told.at(-1), { timeout: 20_000 }).toBe("back kept 0");
      reads?.();
      await expect(page.getByRole("heading", { name: "Sign in to Paperclip" })).toBeVisible({ timeout: 45_000 });
      await expect(picture(page)).toHaveCount(0);
      expect(await saved(page, mine.word)).toBe(false);
    } finally { await keeping.close(); }
  });
}

test("Back after a sign-out in another tab: the text is in no frame", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const keeping = await browser.browserType().launch({ channel: test.info().project.use.channel, ignoreDefaultArgs: ["--disable-back-forward-cache"] });
  try {
    const context = await keeping.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
    const page = await context.newPage();
    await visit(page, world, mine);
    const start = await hold(page, APP);
    await page.goto(mine.url, { waitUntil: "commit" });
    await stands(page, mine.word);
    const other = await context.newPage();
    await inbox(other, world);
    await page.goto(`${world.origin}/favicon.svg`);
    await other.getByRole("button", { name: "Open account menu" }).click();
    await other.getByRole("button", { name: "Sign out" }).click();
    await expect(other.getByRole("heading", { name: "Sign in to Paperclip" })).toBeVisible({ timeout: 20_000 });
    await watch(context, mine.word);
    await page.goBack({ waitUntil: "commit" });
    start();
    await expect(page.getByRole("heading", { name: "Sign in to Paperclip" })).toBeVisible({ timeout: 45_000 });
    expect(await seen(page)).toEqual({ pictures: 0, words: 0 });
    await context.close();
  } finally { await keeping.close(); }
});

test("another window width or theme, or a record over 48 KB: nothing is drawn and the chat opens the ordinary way", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block", viewport: { width: 1440, height: 900 }, colorScheme: "light" });
  const page = await context.newPage();
  await watch(context, mine.word);
  const grow = () => page.evaluate(() => {
    const key = Object.keys(localStorage).find(key => key.startsWith("paperclip:last-screen:"))!;
    const [at, data] = localStorage.getItem(key)!.split("\n");
    const screen = JSON.parse(data);
    screen.lines.push({ ...screen.lines[0], text: "x".repeat(48 * 1024) });
    localStorage.setItem(key, `${at}\n${JSON.stringify(screen)}`);
  });
  for (const change of [() => page.setViewportSize({ width: 1200, height: 900 }), () => page.emulateMedia({ colorScheme: "dark" }), grow]) {
    await visit(page, world, mine);
    await change();
    await page.goto(mine.url);
    await expect(shown(page).getByText(mine.word).first()).toBeVisible({ timeout: 45_000 });
    expect((await seen(page)).pictures).toBe(0);
  }
  await context.close();
});

test("the window turns or the app fails while the text stands there: the text goes", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block", viewport: { width: 412, height: 839 } });
  const page = await context.newPage();
  await visit(page, world, mine);
  await hold(page, APP);
  await page.goto(mine.url, { waitUntil: "commit" });
  await stands(page, mine.word);
  await page.setViewportSize({ width: 839, height: 412 });
  await expect(picture(page)).toHaveCount(0);
  await page.setViewportSize({ width: 412, height: 839 });

  const failing = await context.newPage();
  await failing.setViewportSize({ width: 412, height: 839 });
  const { open: fail, opened } = gate();
  await failing.route(url => APP.test(url.pathname), async route => { await opened; await route.abort(); });
  await failing.goto(mine.url, { waitUntil: "commit" });
  await stands(failing, mine.word);
  fail();
  await expect(failing.getByRole("heading", { name: "Paperclip couldn’t start" })).toBeVisible();
  await expect(picture(failing)).toHaveCount(0);
  await context.close();
});

test("a part of the app is missing and the server is away: the page's own notice or error stands there without the text, and the chat once the server is back", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
  const page = await context.newPage();
  await visit(page, world, mine);
  let away = true;
  const { open: fail, opened } = gate();
  // The route and the app both import issue-detail. Failing it can let the route's own error boundary
  // remove the picture first. Keep the chat waiting and fail only the app's lazy child outside the route.
  const chatReady = await hold(page, /\/assets\/AgentChat-[^/]*\.js$/);
  await page.route(/\/assets\/replay-work-content-[^/]*\.js$/, async route => {
    await opened;
    return away ? route.abort() : route.continue();
  });
  await page.route("**/api/health", route => away ? route.fulfill({ status: 503, body: "" }) : route.fallback());
  const answeredAndDrawn = await holdLaterAnswers(page, mine.word);
  await page.goto(mine.url, { waitUntil: "commit" });
  // The shell is running, with a real picture and no chat to take it over yet.
  await expect(page.getByRole("button", { name: "Open account menu" })).toBeVisible({ timeout: 45_000 });
  await stands(page, mine.word);
  fail();
  // An app with a notice for it waits and opens by itself. One without loads itself anew a few times, then shows its error.
  const error = page.getByRole("heading", { name: "Paperclip hit an error" });
  await expect(page.getByRole("heading", { name: "We’ll be right back" }).or(error)).toBeVisible({ timeout: 45_000 });
  await answeredAndDrawn();
  await expect(picture(page)).toHaveCount(0);
  await expect(page.getByText(mine.word)).toHaveCount(0);
  away = false;
  chatReady();
  if (await error.isVisible()) await page.reload();
  await expect(shown(page).getByText(mine.word).first()).toBeVisible({ timeout: 45_000 });
  await context.close();
});

test("the code of the chat's page is missing: its error stands there without the text", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
  const page = await context.newPage();
  await visit(page, world, mine);
  const { open: fail, opened } = gate();
  await page.route(/\/assets\/AgentChat-[^/]*\.js$/, async route => { await opened; await route.abort(); });
  const answeredAndDrawn = await holdLaterAnswers(page, mine.word);
  await page.goto(mine.url, { waitUntil: "commit" });
  await expect(page.getByRole("button", { name: "Open account menu" })).toBeVisible({ timeout: 45_000 });
  await stands(page, mine.word);
  fail();
  await expect(page.getByRole("heading", { name: "This page hit an error" })).toBeVisible({ timeout: 45_000 });
  await answeredAndDrawn();
  await expect(picture(page)).toHaveCount(0);
  await expect(page.getByText(mine.word)).toHaveCount(0);
  await context.close();
});

test("what changed while the live line was down shows when it is back", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
  const page = await context.newPage();
  const changed = gate();
  let cut: (() => void) | undefined;
  await page.routeWebSocket(/\/events\/ws/, async socket => {
    if (cut) await changed.opened;
    const server = socket.connectToServer();
    server.onMessage(message => socket.send(message));
    cut ??= () => { void server.close(); void socket.close({ code: 1012, reason: "restart" }); };
  });
  await page.goto(mine.url);
  await expect(shown(page).getByText(mine.word).first()).toBeVisible({ timeout: 45_000 });
  await mine.say("The line is up.");
  await expect(shown(page).getByText("The line is up.")).toHaveCount(1);
  cut!();
  await mine.say("The line was down.");
  await mine.ask();
  changed.open();
  await expect(shown(page).getByText("The line was down.")).toHaveCount(1, { timeout: 30_000 });
  await expect(page.getByTestId("task-chat-composer-takeover").getByText("Which side first?")).toBeVisible();
  await context.close();
});

test("the browser's storage is full: the chat opens by the server's answer", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
  await context.addInitScript(FILL);
  const page = await context.newPage();
  const errors: string[] = [];
  page.on("pageerror", error => errors.push(error.message));
  for (let i = 0; i < 2; i++) {
    await page.goto(mine.url);
    await expect(shown(page).getByText(mine.word).first()).toBeVisible({ timeout: 45_000 });
    await expect(picture(page)).toHaveCount(0);
    await page.goto(`${world.origin}/favicon.svg`);
    expect(await saved(page, mine.word)).toBe(false);
  }
  expect(errors).toEqual([]);
  await context.close();
});

test("what came, went or was answered while the chat was closed is right when the app takes over, each once and in order", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person, { card: true });
  const doomed = await mine.say("This message is taken back.");
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
  const page = await context.newPage();
  await visit(page, world, mine);
  const start = await hold(page, APP);
  await world.post(person.request, `issues/${mine.issue.id}/comments/${doomed}`, {}, "DELETE");
  await mine.say("Came first.");
  await mine.say("Came second.");
  await world.post(person.request, `issues/${mine.issue.id}/interactions/${mine.card.id}/respond`, { answers: [{ questionId: "side", optionIds: ["north"] }] });
  await page.goto(mine.url, { waitUntil: "commit" });
  await expect(picture(page).getByText("This message is taken back.")).toBeVisible();
  await expect(picture(page).getByText("Which side first?").last()).toBeVisible();
  start();
  await expect(shown(page).getByText("Came second.")).toBeVisible({ timeout: 45_000 });
  await expect(picture(page)).toHaveCount(0);
  await expect(shown(page).getByText("This message is taken back.")).toHaveCount(0);
  await expect(page.getByTestId("task-chat-composer-takeover"), "the answered question is no longer offered").toHaveCount(0);
  const lines = await shown(page).locator("[data-conversation-text]").allInnerTexts();
  expect(lines.filter(line => line.includes("Came ")).map(line => line.trim())).toEqual(["Came first.", "Came second."]);
  await context.close();
});

test("only a message was taken back while the chat was closed: the text goes as the chat is shown", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const doomed = await mine.say("This message is taken back.");
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
  const page = await context.newPage();
  await visit(page, world, mine);
  await context.addInitScript(() => {
    const both = { frames: 0 };
    Object.assign(window, { both });
    const look = () => {
      const text = document.querySelector('[data-testid="task-chat-last-screen"]')?.shadowRoot?.getElementById("last-screen");
      if (text && document.querySelector('[data-testid="task-chat-history-content"]:not([inert])')) both.frames++;
      requestAnimationFrame(look);
    };
    look();
  });
  await world.post(person.request, `issues/${mine.issue.id}/comments/${doomed}`, {}, "DELETE");
  const start = await hold(page, APP);
  await page.goto(mine.url, { waitUntil: "commit" });
  await stands(page, "This message is taken back.");
  start();
  await expect(shown(page).getByText(mine.word).first()).toBeVisible({ timeout: 45_000 });
  await expect(picture(page)).toHaveCount(0);
  await expect(shown(page).getByText("This message is taken back.")).toHaveCount(0);
  // It would stay for a second and a half if nothing were new.
  expect(await page.evaluate(() => (window as unknown as { both: { frames: number } }).both.frames)).toBeLessThan(5);
  await context.close();
});

test("more messages came while the chat was closed than one read holds: all are there, each once and in order", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
  const page = await context.newPage();
  await visit(page, world, mine);
  const came = Array.from({ length: 70 }, (_, i) => `Came as number ${String(i).padStart(2, "0")}.`);
  for (const text of came) await mine.say(text);
  await page.goto(mine.url);
  await expect(shown(page).getByText(came.at(-1)!)).toBeVisible({ timeout: 45_000 });
  await expect(picture(page)).toHaveCount(0);
  // Older ones load as the person scrolls up.
  const found = new Set<string>();
  await expect.poll(async () => {
    const lines = (await shown(page).locator("[data-conversation-text]").allInnerTexts()).map(line => line.trim()).filter(line => line.startsWith("Came as"));
    expect(lines, "in order, each once").toEqual([...new Set(lines)].sort());
    for (const line of lines) found.add(line);
    await page.getByTestId("task-chat-scroller").evaluate(scroller => { scroller.scrollTop = 0; scroller.dispatchEvent(new WheelEvent("wheel", { deltaY: -200, bubbles: true })); });
    return found.size;
  }, { timeout: 45_000 }).toBe(came.length);
  await context.close();
});

test("a reply ended while the chat was closed: its Stop is not offered when the app takes over", async ({ world, browser }) => {
  const person = await world.member(browser);
  const agent = await world.agent(undefined, { command: "sleep", args: ["600"] });
  const issue = await world.post(person.request, `companies/${world.company.id}/chats/${agent.id}`, {});
  const word = `word${randomUUID().slice(0, 8)}`;
  await world.post(person.request, `issues/${issue.id}/comments`, { body: `Please count the tiles, ${word}`, clientRequestId: randomUUID() });
  const running = async () => (await (await person.request.get(`${world.origin}/api/issues/${issue.id}/live-runs`)).json()).filter((run: { status: string }) => run.status === "running");
  await expect.poll(async () => (await running()).length, { timeout: 30_000 }).toBe(1);
  const url = `${world.origin}/${world.company.issuePrefix}/chats/${agent.id}`;
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
  const page = await context.newPage();
  await inbox(page, world);
  await page.goto(url);
  await expect(page.getByRole("button", { name: "Stop" })).toBeVisible({ timeout: 45_000 });
  await expect.poll(() => saved(page, word), { timeout: 20_000 }).toBe(true);
  await page.goto(`${world.origin}/favicon.svg`);
  await world.post(person.request, `heartbeat-runs/${(await running())[0].id}/cancel`, {});
  await expect.poll(async () => (await running()).length, { timeout: 30_000 }).toBe(0);
  const start = await hold(page, APP);
  await page.goto(url, { waitUntil: "commit" });
  await stands(page, word);
  start();
  await expect(shown(page).getByText(/^Stopped/).first()).toBeVisible({ timeout: 45_000 });
  await expect(picture(page)).toHaveCount(0);
  await expect(page.getByTestId("task-chat-turn-stop")).toHaveCount(0);
  await context.close();
});

test("another person's chat, opened as its task, is never saved, and the own chat with that agent stays one's own", async ({ world, browser }) => {
  const person = await world.member(browser);
  const theirs = await chat(world, person);
  const context = await browser.newContext({ storageState: await world.owner.context.storageState(), serviceWorkers: "block" });
  const page = await context.newPage();
  const own = await chat(world, { ...world.owner, context }, { agent: theirs.agent });
  await inbox(page, world);
  await page.goto(`${world.origin}/${world.company.issuePrefix}/issues/${theirs.issue.id}`);
  await expect(page.getByText(theirs.word).first()).toBeVisible({ timeout: 45_000 });
  await page.goto(`${world.origin}/favicon.svg`);
  expect(await saved(page, theirs.word)).toBe(false);
  await visit(page, world, own);
  await hold(page, APP);
  await page.goto(own.url, { waitUntil: "commit" });
  await stands(page, own.word);
  await expect(picture(page).getByText(theirs.word)).toHaveCount(0);
  await context.close();
});

test("a tab comes back after more than a day in the background: the saved text goes at that moment", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
  const page = await context.newPage();
  await visit(page, world, mine);
  // The page's clock stands still, as in a tab the browser has frozen, and nobody looks at it.
  await context.clock.install();
  await inbox(page, world);
  const look = (state: "hidden" | "visible") => page.evaluate(now => {
    Object.defineProperty(document, "visibilityState", { configurable: true, get: () => now });
    Object.defineProperty(document, "hidden", { configurable: true, get: () => now === "hidden" });
    document.dispatchEvent(new Event("visibilitychange"));
  }, state);
  await look("hidden");
  expect(await saved(page, mine.word)).toBe(true);
  await context.clock.setSystemTime(Date.now() + 25 * 3_600_000);
  await look("visible");
  expect(await saved(page, mine.word)).toBe(false);
  await context.close();
});

test("the computer sleeps for more than a day with the tab in view: on waking the text goes from the window and from the storage", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
  const page = await context.newPage();
  await visit(page, world, mine);
  // Only the time of day jumps. The page isn't told: no event, and no timer that is due.
  await context.clock.install();
  await inbox(page, world);
  expect(await saved(page, mine.word)).toBe(true);
  await context.clock.setSystemTime(Date.now() + 25 * 3_600_000);
  await expect.poll(() => saved(page, mine.word), { timeout: 20_000 }).toBe(false);
  await context.clock.setSystemTime(Date.now());
  await visit(page, world, mine);
  await hold(page, APP);
  await page.goto(mine.url, { waitUntil: "commit" });
  await stands(page, mine.word);
  await context.clock.setSystemTime(Date.now() + 25 * 3_600_000);
  await expect(picture(page)).toHaveCount(0, { timeout: 5_000 });
  await context.close();
});

test("Back to an open chat that the browser kept: nothing more is saved until the server has said yes again", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const keeping = await browser.browserType().launch({ channel: test.info().project.use.channel, ignoreDefaultArgs: ["--disable-back-forward-cache"] });
  try {
    const context = await keeping.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
    const page = await context.newPage();
    await inbox(page, world);
    // Playwright doesn't see the requests of a page that the browser kept, so the page itself counts and holds this one.
    await context.addInitScript(() => {
      const kept = { back: false, asked: 0, answer: () => {} };
      Object.assign(window, { kept });
      let held = Promise.resolve();
      addEventListener("pagehide", () => { held = new Promise(resolve => { kept.answer = resolve; }); Object.assign(kept, { back: false, asked: 0 }); }, { capture: true });
      addEventListener("pageshow", event => { kept.back = event.persisted; });
      const ask = window.fetch;
      window.fetch = async (...request) => {
        if (!String(request[0]).endsWith("/facts")) return ask(...request);
        kept.asked++;
        await held;
        return ask(...request);
      };
    });
    const kept = () => page.evaluate(() => {
      const { back, asked } = (window as unknown as { kept: { back: boolean; asked: number } }).kept;
      return { back, asked };
    });
    await page.goto(mine.url);
    await expect.poll(() => saved(page, mine.word), { timeout: 45_000 }).toBe(true);
    await page.goto(`${world.origin}/favicon.svg`);
    for (const answered of [false, true]) {
      await page.goBack({ waitUntil: "commit" });
      const word = `later${randomUUID().slice(0, 8)}`;
      await mine.say(`It came after Back: ${word}`);
      await expect(shown(page).getByText(word)).toBeVisible({ timeout: 20_000 });
      await expect.poll(kept).toEqual({ back: true, asked: 1 });
      if (answered) {
        await page.evaluate(() => (window as unknown as { kept: { answer: () => void } }).kept.answer());
        await expect.poll(() => saved(page, word), { timeout: 20_000 }).toBe(true);
      }
      // Leaving saves too.
      await page.goto(`${world.origin}/favicon.svg`);
      expect(await saved(page, word)).toBe(answered);
    }
  } finally { await keeping.close(); }
});

test("a message comes while the person reads further up: it is saved once they are back at the chat's end", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person, { long: true });
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
  const page = await context.newPage();
  await inbox(page, world);
  await page.goto(mine.url);
  await expect.poll(() => saved(page, mine.word), { timeout: 45_000 }).toBe(true);
  const scroller = page.getByTestId("task-chat-scroller");
  const toEnd = () => scroller.evaluate(element => element.scrollHeight - element.scrollTop - element.clientHeight);
  await scroller.hover();
  await page.mouse.wheel(0, -1_500);
  await expect.poll(toEnd).toBeGreaterThan(500);
  const word = `later${randomUUID().slice(0, 8)}`;
  await mine.say(`It came while they read: ${word}`);
  await expect(shown(page).getByText(word)).toBeAttached({ timeout: 20_000 });
  await page.evaluate(() => new Promise(resolve => setTimeout(resolve, 1_500))); // A still chat is saved after one second, but not from here.
  expect(await saved(page, word)).toBe(false);
  await expect.poll(async () => { await page.mouse.wheel(0, 3_000); return toEnd(); }).toBeLessThan(2);
  await expect.poll(() => saved(page, word), { timeout: 20_000 }).toBe(true);
  await context.close();
});

for (const how of ["reloads", "leaves for another page and comes back"]) {
  test(`the person ${how} while a question is under way: that is no refusal, and the text stands there again`, async ({ world, browser }) => {
    const person = await world.member(browser);
    const mine = await chat(world, person);
    const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
    const page = await context.newPage();
    await visit(page, world, mine);
    const facts = (message: { url: () => string }) => FACTS.test(new URL(message.url()).pathname);
    const first = page.waitForResponse(facts);
    await page.goto(mine.url, { waitUntil: "commit" });
    await first;
    // The app's own question, when the chat stands there.
    const answer = await hold(page, FACTS);
    await page.waitForRequest(facts, { timeout: 45_000 });
    if (how === "reloads") await page.reload({ waitUntil: "commit" });
    else {
      await page.goto(`${world.origin}/favicon.svg`);
      expect(await saved(page, mine.word)).toBe(true);
      await page.goto(mine.url, { waitUntil: "commit" });
    }
    const start = await hold(page, APP);
    answer();
    await expect(page.getByText(mine.word).first()).toBeVisible({ timeout: 20_000 });
    expect(await saved(page, mine.word)).toBe(true);
    start();
    await context.close();
  });
}

for (const why of ["a sign-out in another tab", "another address"]) {
  test(`${why} ends the question that is still under way`, async ({ world, browser }) => {
    const person = await world.member(browser);
    const mine = await chat(world, person);
    const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
    const page = await context.newPage();
    await visit(page, world, mine);
    const other = await context.newPage();
    await inbox(other, world);
    await other.getByRole("button", { name: "Open account menu" }).click();
    await hold(page, FACTS);
    const at = { asked: 0, ended: 0 };
    const facts = (request: { url: () => string }) => FACTS.test(new URL(request.url()).pathname);
    page.on("request", request => { if (facts(request)) at.asked ||= Date.now(); });
    page.on("requestfailed", request => { if (facts(request)) at.ended ||= Date.now(); });
    await page.goto(mine.url, { waitUntil: "commit" });
    if (why === "another address") await page.getByRole("link", { name: "Inbox" }).first().click();
    else await other.getByRole("button", { name: "Sign out" }).click();
    await expect.poll(() => at.ended, { timeout: 20_000 }).toBeGreaterThan(0);
    expect(at.ended - at.asked, "not by its ten seconds").toBeLessThan(9_000);
    await context.close();
  });
}

test("a draft is kept, and a message whose answer is lost while the line is down is sent once and never shown as sent before", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
  const page = await context.newPage();
  await inbox(page, world);
  await page.goto(mine.url);
  const box = page.getByTestId("task-chat-composer-input").first();
  await expect(shown(page).getByText(mine.word).first()).toBeVisible({ timeout: 45_000 });
  const draft = `draft${randomUUID().slice(0, 8)}`;
  await expect(box).toBeVisible();
  await box.click();
  await page.keyboard.type(draft);
  await expect.poll(() => saved(page, mine.word)).toBe(true);
  await page.goto(`${world.origin}/favicon.svg`);
  expect(await saved(page, draft), "a draft is never copied").toBe(false);

  // From here on the live line is down, the server takes the message, and its answer is lost.
  let down = true;
  const posts: string[] = [];
  await page.routeWebSocket(/\/events\/ws/, socket => { if (!down) socket.connectToServer(); });
  await page.route(url => /\/api\/issues\/[^/]+(\/comments)?$/.test(url.pathname), async route => {
    const request = route.request();
    if (request.method() === "POST") {
      posts.push(request.postDataJSON().clientRequestId);
      if (down) {
        await route.fetch();
        return route.abort("connectionreset");
      }
    }
    return down && posts.length && request.method() === "GET" ? route.abort() : route.fallback();
  });
  let start = await hold(page, APP);
  await page.goto(mine.url, { waitUntil: "commit" });
  await stands(page, mine.word);
  await expect(picture(page).getByText(draft)).toHaveCount(0);
  start();
  await expect(shown(page).getByText(mine.word).first()).toBeVisible({ timeout: 45_000 });
  await expect(box).toHaveText(draft);
  await box.click();
  await page.keyboard.press("Enter");
  await expect(page.getByText("Your message is saved on this device.")).toBeVisible({ timeout: 20_000 });
  // The person reloads in that very moment.
  start = await hold(page, APP);
  await page.reload({ waitUntil: "commit" });
  await stands(page, mine.word);
  await expect(picture(page).getByText(draft), "not shown as if it had been sent").toHaveCount(0);
  down = false;
  start();
  await expect(shown(page).getByText(draft)).toHaveCount(1, { timeout: 45_000 });
  await expect(page.getByText("Your message is saved on this device.")).toHaveCount(0, { timeout: 45_000 });
  const taken = async () => (await (await person.request.get(`${world.origin}/api/issues/${mine.issue.id}/comments`)).json())
    .filter((comment: { body: string }) => comment.body.includes(draft)).length;
  expect(await taken()).toBe(1);
  expect(new Set(posts).size, "the same message each time").toBe(1);
  await expect(page.getByTestId("task-chat-thread").getByText(draft)).toHaveCount(1);
  await expect(box).not.toContainText(draft);
  await context.close();
});

test("a slow phone, put away and taken out, with its keyboard open: the text goes and comes back rightly and the message is sent once", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const { defaultBrowserType: _, ...phone } = devices["Pixel 7"];
  const context = await browser.newContext({ ...phone, storageState: await person.context.storageState(), serviceWorkers: "block" });
  const page = await context.newPage();
  await tell(context);
  await page.goto(`${world.origin}/${world.company.issuePrefix}/inbox`);
  await expect(page.getByTestId("task-chat-composer-input").or(page.getByRole("button", { name: /sidebar|menu/i })).first()).toBeVisible({ timeout: 45_000 });
  await page.goto(mine.url);
  await expect.poll(() => saved(page, mine.word), { timeout: 45_000 }).toBe(true);
  await page.goto(`${world.origin}/favicon.svg`);
  const device = await context.newCDPSession(page);
  await device.send("Emulation.setCPUThrottlingRate", { rate: 4 });
  await device.send("Network.emulateNetworkConditions", { offline: false, latency: 150, downloadThroughput: 200_000, uploadThroughput: 90_000 });
  await page.goto(mine.url, { waitUntil: "commit" });
  await stands(page, mine.word);
  const look = (state: "hidden" | "visible") => page.evaluate(now => {
    Object.defineProperty(document, "visibilityState", { configurable: true, get: () => now });
    Object.defineProperty(document, "hidden", { configurable: true, get: () => now === "hidden" });
    document.dispatchEvent(new Event("visibilitychange"));
  }, state);
  await look("hidden");
  await expect(picture(page)).toHaveCount(0);
  await look("visible");
  await expect(shown(page).getByText(mine.word).first()).toBeVisible({ timeout: 90_000 });
  await expect(picture(page)).toHaveCount(0);
  await device.send("Emulation.setCPUThrottlingRate", { rate: 1 });
  await device.send("Network.emulateNetworkConditions", { offline: false, latency: 0, downloadThroughput: -1, uploadThroughput: -1 });
  // The keyboard takes the lower part of the window. The person sends, and the agent answers.
  const reply = `reply${randomUUID().slice(0, 8)}`;
  await answers(world, mine, `I counted **40** tiles.\n\n- 22 in the north\n- 18 in the south\n\n${reply}`);
  const { width, height } = page.viewportSize()!;
  await page.getByTestId("task-chat-composer-input").first().tap();
  await page.setViewportSize({ width, height: height - 300 });
  const word = `typed${randomUUID().slice(0, 8)}`;
  await expect(page.getByTestId("task-chat-composer-input").first()).toBeVisible();
  await page.keyboard.type(`From the phone: ${word}`);
  await page.getByRole("button", { name: "Send", exact: true }).tap();
  await expect(shown(page).getByText(word)).toHaveCount(1);
  await expect(shown(page).getByText(reply)).toHaveCount(1, { timeout: 45_000 });
  await expect(page.getByTestId("task-chat-turn-stop")).toHaveCount(0, { timeout: 20_000 });
  await expect.poll(() => saved(page, reply), { timeout: 20_000 }).toBe(true);
  // Left with the keyboard open, opened again without it.
  await page.goto(`${world.origin}/favicon.svg`);
  await page.setViewportSize({ width, height });
  await watchPlaces(context);
  const start = await hold(page, APP);
  await page.goto(mine.url, { waitUntil: "commit" });
  await stands(page, reply);
  start();
  await expect(shown(page).getByText(word)).toHaveCount(1, { timeout: 45_000 });
  await expect(shown(page).getByText(reply)).toHaveCount(1);
  await expect(picture(page)).toHaveCount(0);
  const { picture: frames, app } = await page.evaluate(() => (window as unknown as { places: { picture: Word[][]; app: Word[] } }).places);
  expect(frames.length).toBeGreaterThan(0);
  expect(moved(frames.at(-1)!, app)).toEqual([]);
  await context.close();
});

for (const kind of ["a file and a failed reply", "a paused agent"]) {
  test(`a chat with ${kind}: no word moves when the app takes over`, async ({ world, browser }) => {
    const person = await world.member(browser);
    const failed = kind.includes("failed");
    const mine = await chat(world, person);
    if (failed) {
      await works(world, mine, "false");
      const upload = await person.request.post(`${world.origin}/api/companies/${world.company.id}/issues/${mine.issue.id}/attachments`, {
        headers: { Origin: world.origin }, multipart: { file: { name: "tiles.txt", mimeType: "text/plain", buffer: Buffer.from("made-up numbers") } },
      });
      expect(upload.ok()).toBe(true);
      await world.post(person.request, `issues/${mine.issue.id}/comments`, { body: "Here are my numbers.", attachmentIds: [(await upload.json()).id], clientRequestId: randomUUID() });
    } else await world.post(world.owner.request, `agents/${mine.agent.id}/pause`, {});
    const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
    const page = await context.newPage();
    await inbox(page, world);
    await page.goto(mine.url);
    const sign = page.getByText(failed ? /Press Retry to continue/ : /paused/i).first();
    await expect(sign).toBeVisible({ timeout: 60_000 });
    await expect.poll(() => saved(page, mine.word), { timeout: 20_000 }).toBe(true);
    await page.goto(`${world.origin}/favicon.svg`);
    await watchPlaces(context);
    const start = await hold(page, APP);
    await page.goto(mine.url, { waitUntil: "commit" });
    await stands(page, mine.word);
    start();
    await expect(sign).toBeVisible({ timeout: 45_000 });
    await expect(picture(page)).toHaveCount(0);
    const { picture: frames, app } = await page.evaluate(() => (window as unknown as { places: { picture: Word[][]; app: Word[] } }).places);
    for (const frame of [frames[0], frames.at(-1)!]) expect(moved(frame, app)).toEqual([]);
    await context.close();
  });
}

test("a page nobody looks at draws nothing, and turning away takes the text off the page", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
  const page = await context.newPage();
  await visit(page, world, mine);
  await hold(page, APP);
  await page.goto(mine.url, { waitUntil: "commit" });
  await stands(page, mine.word);
  await page.evaluate(() => {
    Object.defineProperty(document, "visibilityState", { configurable: true, get: () => "hidden" });
    document.dispatchEvent(new Event("visibilitychange"));
  });
  await expect(picture(page)).toHaveCount(0);
  await context.addInitScript(() => Object.defineProperty(document, "visibilityState", { configurable: true, get: () => "hidden" }));
  await watch(context, mine.word);
  const answered = page.waitForResponse(response => FACTS.test(new URL(response.url()).pathname));
  await page.goto(mine.url, { waitUntil: "commit" });
  await (await answered).finished();
  await page.evaluate(() => new Promise(resolve => setTimeout(resolve, 200)));
  expect(await seen(page)).toEqual({ pictures: 0, words: 0 });
  await context.close();
});

test("the server's yes comes after the app: no text is drawn over the chat, and a draft stays", async ({ world, browser }) => {
  const person = await world.member(browser);
  const mine = await chat(world, person);
  const context = await browser.newContext({ storageState: await person.context.storageState(), serviceWorkers: "block" });
  const page = await context.newPage();
  const input = page.getByTestId("task-chat-composer-input").locator('[contenteditable="true"]');
  await visit(page, world, mine);
  await page.goto(mine.url);
  // Until the chat is shown the box is there but hidden, and takes no keys.
  await expect(shown(page).getByText(mine.word).first()).toBeVisible({ timeout: 45_000 });
  await expect(input).toBeVisible();
  await input.pressSequentially("A draft of mine");
  await expect(input).toHaveText("A draft of mine");
  await page.goto(`${world.origin}/favicon.svg`);
  expect(await saved(page, "A draft of mine"), "what a person typed is not in the saved screen").toBe(false);
  await watch(context, mine.word);
  const answer = await hold(page, FACTS);
  await page.goto(mine.url);
  await expect(shown(page).getByText(mine.word).first()).toBeVisible({ timeout: 45_000 });
  await expect(input).toHaveText("A draft of mine");
  const late = page.waitForResponse(response => FACTS.test(new URL(response.url()).pathname));
  answer();
  expect((await late).status()).toBe(200);
  await page.evaluate(() => new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve))));
  expect((await seen(page)).pictures).toBe(0);
  await context.close();
});
