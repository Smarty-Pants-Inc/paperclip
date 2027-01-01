import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { createRequire } from "node:module";
import sandbox from "../../packages/plugins/paperclip-plugin-fake-sandbox/src/manifest";
import fs from "node:fs";
import { createServer, type Server } from "node:http";
import path from "node:path";
import { expect, test as base, type APIRequestContext, type APIResponse, type Page, type TestInfo } from "@playwright/test";
import { json } from "./agent-chat.shared";

// Fork journey, with its own config (upstream's *.spec.ts partition and the fork journeys' config do not list it).
// A chat message the server has received is drawn in the session as an ordinary message from the first frame,
// whatever it waits for: never in the tray above the composer, never gone for a frame, never drawn twice, and no
// unexpected reordering.
// Real server in authenticated mode with a signed-in person, real Runner, real browser; only the model and Pi's driver are
// scripted (tests/e2e/fixtures/chat-messages-keep-their-place-codex.mjs), and each turn works until this journey ends it.
// Run: pnpm exec playwright test --config tests/e2e/playwright-chat-messages-keep-their-place.config.ts
// Whether a message's bubble says that the agent does not have it yet is checked softly in the journeys, so a build without this behaviour still runs each to
// its end and reports what every frame drew.
const providerDir = process.env.PAPERCLIP_CHAT_WAITING_DIR!;
const control = (name: string) => path.join(providerDir, name);
const personFile = control("person.json");
const REPO = path.resolve(import.meta.dirname, "../..");

const FIRST = "Please check the launch checklist.";
const A = "Also compare the daily work with the plan.";
const B = "And keep the summary short.";
const C = "Then check the dates.";

interface Comment { id: string; body: string; authorAgentId: string | null }
interface Queue {
  state: string | null; queueId: string | null; revision: string; entries: Array<{ comment: Comment }>; executionWait?: { reason: string; message: string } | null;
}

/** The signed-in person of this throwaway server: signed up once, made instance admin by the bootstrap invite. */
async function signedInPerson(playwright: typeof import("@playwright/test"), baseURL: string) {
  if (fs.existsSync(personFile)) return personFile;
  const request = await playwright.request.newContext({ baseURL, extraHTTPHeaders: { Origin: baseURL } });
  await json(await request.post("/api/auth/sign-up/email", {
    data: { name: "Test Person", email: `person-${Date.now()}@example.invalid`, password: randomUUID() },
  }));
  const invite = execFileSync(process.execPath, ["../../cli/node_modules/tsx/dist/cli.mjs", "scripts/create-auth-bootstrap-invite.ts",
    "--config", process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "--base-url", baseURL],
    { cwd: path.join(REPO, "packages/db"), encoding: "utf8" }).trim();
  await json(await request.post(`/api/invites/${new URL(invite, baseURL).pathname.split("/").at(-1)}/accept`, { data: { requestType: "human" } }));
  await request.storageState({ path: personFile });
  await request.dispose();
  return personFile;
}

const test = base.extend<object, { person: string }>({
  person: [async ({ playwright }, use, info) => {
    await use(await signedInPerson(playwright as never, String(info.project.use.baseURL)));
  }, { scope: "worker" }],
  storageState: async ({ person }, use) => use(person),
});

let companyId = "";
const chatAgents: string[] = [];
let prefix = "";
let settingsBefore: Record<string, unknown> = {};
// The one lookup the stand-in provider asks for: the id of the person's message that a steered text starts with.
let lookupServer: Server | null = null;
let lookupRequest: APIRequestContext | null = null;
let lookupChatId = "";

async function comments(request: APIRequestContext, issueId: string): Promise<Comment[]> {
  const list = await json(await request.get(`/api/issues/${issueId}/comments`));
  return (Array.isArray(list) ? list : list.items ?? list.comments ?? []) as Comment[];
}
const settings = async (request: APIRequestContext, data: Record<string, unknown>) =>
  json(await request.fetch("/api/instance/settings/experimental", { method: "PATCH", data }));

test.beforeAll(async ({ playwright, person }, info) => {
  const baseURL = String(info.project.use.baseURL);
  const request = await playwright.request.newContext({ baseURL, storageState: person, extraHTTPHeaders: { Origin: baseURL } });
  settingsBefore = await json(await request.get("/api/instance/settings/experimental"));
  await settings(request, { enableAgentChat: true, enableClassicTaskInterface: false, enableNativeRunner: true });
  const company = await json(await request.post("/api/companies", { data: { name: `Waiting messages ${info.project.name} ${Date.now()}` } }));
  companyId = company.id;
  prefix = company.issuePrefix;
  // A company's first agent becomes the others' manager; keep that one out of the chats.
  await json(await request.post(`/api/companies/${companyId}/agents`, { data: { name: "First", adapterType: "process",
    adapterConfig: { command: "true" }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } } } }));
  lookupRequest = request;
  lookupServer = createServer((incoming, outgoing) => {
    const text = new URL(incoming.url ?? "/", "http://127.0.0.1").searchParams.get("text") ?? "";
    const find = async () => lookupChatId && text ? (await comments(request, lookupChatId))
      .filter(comment => !comment.authorAgentId && text.startsWith(comment.body))
      .sort((left, right) => right.body.length - left.body.length)[0]?.id ?? null : null;
    void find().catch(() => null).then(id => { outgoing.setHeader("content-type", "application/json"); outgoing.end(JSON.stringify({ id })); });
  });
  await new Promise<void>(done => lookupServer!.listen(Number(process.env.PAPERCLIP_CHAT_WAITING_LOOKUP_PORT), "127.0.0.1", done));
});

test.afterAll(async () => {
  await new Promise<void>(done => (lookupServer ? lookupServer.close(() => done()) : done()));
  if (lookupRequest) {
    await settings(lookupRequest, Object.fromEntries(["enableAgentChat", "enableClassicTaskInterface", "enableNativeRunner"]
      .map(key => [key, settingsBefore[key]])));
    await lookupRequest.dispose();
  }
});

test.beforeEach(() => {
  for (const name of ["ask", "say", "save", "command", "finish", "steer.hold", "steer.reject", "start.hold", "log", "pids", "turns"]) fs.rmSync(control(name), { force: true });
});

// A turn a case leaves held would take the next case's "finish": stop whatever still runs.
test.afterEach(async ({ page, request }) => {
  await page.close();
  for (const agentId of chatAgents.splice(0)) await request.post(`/api/agents/${agentId}/pause`, { data: {} });
  const live = await json(await request.get(`/api/companies/${companyId}/live-runs`)) as Array<{ id: string }>;
  for (const run of live) await request.post(`/api/heartbeat-runs/${run.id}/cancel`, { data: {} });
  await expect.poll(async () => (await json(await request.get(`/api/companies/${companyId}/live-runs`)) as unknown[]).length,
    { timeout: 60_000 }).toBe(0);
});

const providerLog = () => fs.existsSync(control("log")) ? fs.readFileSync(control("log"), "utf8") : "";
const turnsHeld = () => providerLog().match(/turn \d+ held/g)?.length ?? 0;
const turnsDone = () => providerLog().match(/turn \d+ done/g)?.length ?? 0;

/**
 * Reads the conversation on every painted frame: which of the watched texts it shows, how often, in what order from the
 * top, and whether any tray row exists. A frame that differs from the last is kept. The watched texts and the frames
 * stay in sessionStorage, so a reload continues the same record.
 */
async function sample(page: Page) {
  await page.addInitScript(() => {
    type Frame = { drawn: boolean; counts: Record<string, number>; order: string[]; trayRows: number; recovery: boolean; load: number };
    const store = window.sessionStorage;
    const state = window as unknown as { __frames: Frame[]; __watch: Record<string, string>; __atSave: Record<string, number> };
    state.__frames = JSON.parse(store.getItem("frames") ?? "[]");
    state.__watch = JSON.parse(store.getItem("watch") ?? "{}");
    state.__atSave = JSON.parse(store.getItem("atSave") ?? "{}");
    const load = Number(store.getItem("loads") ?? 0) + 1;
    store.setItem("loads", String(load));
    const textNodes = () => {
      const feed = document.querySelector('[data-testid="task-chat-history-content"]');
      const found: Text[] = [];
      if (!feed) return found;
      const walker = document.createTreeWalker(feed, NodeFilter.SHOW_TEXT);
      for (let node = walker.nextNode() as Text | null; node; node = walker.nextNode() as Text | null) {
        const parent = node.parentElement;
        if (!parent || parent.closest('[contenteditable="true"],.sr-only,[data-testid="task-chat-queued-messages"]')) continue;
        if (parent.checkVisibility({ visibilityProperty: true })) found.push(node);
      }
      return found;
    };
    const read = (): Frame => {
      const nodes = textNodes();
      const at: Array<{ key: string; top: number }> = [];
      const counts: Record<string, number> = {};
      for (const node of nodes) {
        const text = node.textContent ?? "";
        const top = node.parentElement!.getBoundingClientRect().top;
        for (const [key, watched] of Object.entries(state.__watch)) if (text.includes(watched)) {
          counts[key] = (counts[key] ?? 0) + 1;
          at.push({ key, top });
        }
        const work = /(Answer \d+): /.exec(text)?.[1] ?? /(part \d+)\./.exec(text)?.[1] ?? (text.startsWith("Note: ") ? text : null);
        if (work) at.push({ key: work, top });
      }
      return {
        drawn: nodes.length > 0, counts, load,
        order: [...new Set(at.sort((left, right) => left.top - right.top).map(row => row.key))],
        trayRows: document.querySelectorAll('[data-testid^="task-chat-queued-message-"]').length,
        recovery: /execution recovery|Your message is saved/i.test(document.body.innerText),
      };
    };
    const keep = () => {
      const frame = read();
      const last = state.__frames.at(-1);
      if (!last || JSON.stringify(last) !== JSON.stringify(frame)) {
        state.__frames.push(frame);
        store.setItem("frames", JSON.stringify(state.__frames));
      }
      return frame;
    };
    const tick = () => { keep(); requestAnimationFrame(tick); };
    requestAnimationFrame(tick);
    // The first frame after the server's receipt: how often the sent message is drawn then.
    const fetching = window.fetch.bind(window);
    window.fetch = async (...args) => {
      const response = await fetching(...args);
      const [input, init] = args;
      const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
      if (response.ok && (init?.method ?? "GET") === "POST" && /\/comments$/.test(url) && typeof init?.body === "string") {
        const body = String(JSON.parse(init.body).body ?? "");
        requestAnimationFrame(() => {
          const counts = keep().counts;
          for (const [key, watched] of Object.entries(state.__watch)) if (body.startsWith(watched)) state.__atSave[key] = counts[key] ?? 0;
          store.setItem("atSave", JSON.stringify(state.__atSave));
        });
      }
      return response;
    };
  });
}

interface Frames { frames: Array<{ drawn: boolean; counts: Record<string, number>; order: string[]; trayRows: number; recovery: boolean; load: number }>; atSave: Record<string, number> }
const readFrames = (page: Page): Promise<Frames> => page.evaluate(() => {
  const state = window as unknown as { __frames: Frames["frames"]; __atSave: Record<string, number> };
  return { frames: state.__frames, atSave: state.__atSave };
});

/** What must hold in every frame. `sent` are the messages the server received; `gone` those a person deleted. */
async function everyFrame(page: Page, info: TestInfo, sent: string[], options: { reordered?: boolean; recoveryWords?: boolean; gone?: string[] } = {}) {
  // Each sent message's answer has reached the page: the server has a message before the page hears so.
  await expect.poll(() => page.evaluate(keys => keys.every(key => key in (window as unknown as { __atSave: Record<string, number> }).__atSave), sent),
    { timeout: 30_000 }).toBe(true);
  const { frames, atSave } = await readFrames(page);
  fs.writeFileSync(info.outputPath("frames.json"), JSON.stringify({ atSave, frames }, null, 1));
  const failures: string[] = [];
  const fail = (frame: number, what: string) => { if (failures.length < 12) failures.push(`frame ${frame}: ${what} ${JSON.stringify(frames[frame])}`); };
  const appeared = new Set<string>();
  const above = new Map<string, boolean>();
  let load = 0;
  for (const [index, frame] of frames.entries()) {
    if (frame.trayRows) fail(index, "a tray row is drawn");
    if (!options.recoveryWords && frame.recovery) fail(index, "a recovery sentence is shown");
    // A reload starts with nothing drawn; once the conversation is drawn again, everything it had is in it.
    if (frame.load !== load) load = frame.load;
    for (const key of sent) {
      const count = frame.counts[key] ?? 0;
      if (count > 0) appeared.add(key);
      if (count > 1) fail(index, `${key} is drawn ${count} times`);
      if (count === 0 && appeared.has(key) && !options.gone?.includes(key) && (frame.counts.first ?? 0) > 0) fail(index, `${key} left the session`);
    }
    if (options.reordered) continue;
    for (let upper = 0; upper < frame.order.length; upper += 1) for (let lower = upper + 1; lower < frame.order.length; lower += 1) {
      const [x, y] = [frame.order[upper]!, frame.order[lower]!];
      if (above.get(`${y}|${x}`)) fail(index, `${x} moved above ${y}`);
      above.set(`${x}|${y}`, true);
    }
  }
  for (const key of sent) {
    expect.soft(atSave[key], `${key} is in the session in the first frame after the server has it`).toBe(1);
  }
  expect(failures, "every painted frame").toEqual([]);
}

interface Chat { agentId: string; chatId: () => Promise<string> }
async function openChat(page: Page, request: APIRequestContext, info: TestInfo, extra: Record<string, unknown> = {}): Promise<Chat> {
  const agent = await json(await request.post(`/api/companies/${companyId}/agents`, { data: {
    name: `Chat agent ${info.project.name} ${randomUUID().slice(0, 4)}`, role: "general", adapterType: "paperclip_runner",
    adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, ...extra } },
  } }));
  chatAgents.push(agent.id);
  await sample(page);
  await page.goto(`/${prefix}/chats/${agent.id}`);
  await expect(composer(page)).toBeVisible({ timeout: 60_000 });
  let chat = "";
  return { agentId: agent.id, chatId: async () => {
    await expect.poll(async () => chat = (await (await request.get(`/api/companies/${companyId}/chats/${agent.id}`)).json().catch(() => null))?.id ?? "",
      { timeout: 60_000 }).not.toBe("");
    lookupChatId = chat;
    return chat;
  } };
}

const composer = (page: Page) => page.getByRole("textbox", { name: "editable markdown" }).last();
const watch = (page: Page, key: string, text: string) => page.evaluate(([name, value]) => {
  const state = window as unknown as { __watch: Record<string, string> };
  state.__watch[name!] = value!;
  window.sessionStorage.setItem("watch", JSON.stringify(state.__watch));
}, [key, text]);

async function send(page: Page, info: TestInfo, key: string, text: string, options: { queue?: boolean; file?: boolean } = {}) {
  await watch(page, key, text);
  await composer(page).click();
  if (options.file) {
    await page.locator('input[type="file"]').first().setInputFiles({ name: "plan.txt", mimeType: "text/plain", buffer: Buffer.from("1. Press note\n2. Sign-off\n") });
    await expect(page.getByText("plan.txt").last()).toBeVisible();
  }
  await composer(page).fill(text);
  // Enter does nothing while the file is still uploading.
  if (options.file) await expect(page.getByTestId("task-chat-composer-send")).toBeEnabled();
  if (options.queue) {
    await page.getByTestId("task-chat-composer-send-menu").click();
    await page.getByTestId("task-chat-composer-send-mode-queue").or(page.getByTestId("task-chat-send-mode-queue")).click();
  } else if (info.project.name === "phone") await page.getByTestId("task-chat-composer-send").click();
  else await page.keyboard.press("Enter");
}

/** The person's first message starts a turn that works until the journey ends it. */
async function startReply(page: Page, request: APIRequestContext, info: TestInfo, chat: Chat) {
  await send(page, info, "first", FIRST);
  const id = await chat.chatId();
  await expect.poll(turnsHeld, { timeout: 120_000 }).toBe(1);
  await expect(page.getByText("Reading the plan, part 1.")).toBeVisible({ timeout: 30_000 });
  return id;
}
/** A progress note of the live turn, after which the page has drawn it: the page moved on while a message waited. */
async function say(page: Page, text: string) {
  fs.writeFileSync(control("say"), text);
  await expect(page.getByText(text)).toBeVisible({ timeout: 30_000 });
}
async function finishTurn(page: Page) {
  const done = turnsDone();
  fs.writeFileSync(control("finish"), "1");
  await expect.poll(turnsDone, { timeout: 60_000 }).toBeGreaterThan(done);
}
async function quiet(request: APIRequestContext, issueId: string) {
  const live = await json(await request.get(`/api/issues/${issueId}/live-runs`)) as unknown[];
  const queue = await json(await request.get(`/api/issues/${issueId}/queued-comments`)) as Queue;
  return live.length === 0 && queue.entries.length === 0;
}
/** Ends each turn as it comes until nothing runs and nothing waits. */
async function finishAll(page: Page, request: APIRequestContext, issueId: string) {
  let reads = 0;
  await expect.poll(async () => {
    if (turnsHeld() > turnsDone()) { reads = 0; await finishTurn(page); return reads; }
    reads = await quiet(request, issueId) ? reads + 1 : 0;
    return reads;
  }, { timeout: 150_000 }).toBeGreaterThanOrEqual(3);
  await expect(page.getByText(`Answer ${turnsDone()}: `).first()).toBeVisible({ timeout: 30_000 });
}
const queued = async (request: APIRequestContext, issueId: string) =>
  await json(await request.get(`/api/issues/${issueId}/queued-comments`)) as Queue;
const serverHas = (request: APIRequestContext, issueId: string, text: string) =>
  expect.poll(async () => (await comments(request, issueId)).some(comment => comment.body.startsWith(text)), { timeout: 30_000 }).toBe(true);
const bubble = (page: Page, text: string) => page.locator("[data-thread-anchor]").filter({ hasText: text }).last();
/** The mark of a message the agent does not have yet. */
const unheard = (page: Page, text: string) => page.locator('[data-delivery-state="unheard"]').filter({ hasText: text });
const shot = (page: Page, info: TestInfo, name: string) => page.screenshot({ path: info.outputPath(`${name}.png`) });
/** The last frame's order, from the top. */
const finalOrder = async (page: Page) => (await readFrames(page)).frames.at(-1)!.order;
const before = (order: string[], upper: string, lower: string) => {
  expect(order, "both texts are present").toEqual(expect.arrayContaining([upper, lower]));
  expect(order.indexOf(upper), `${upper} above ${lower} in ${order.join(" > ")}`).toBeLessThan(order.indexOf(lower));
};

/** The person's messages the server still stores. */
const stored = async (request: APIRequestContext, issueId: string) => (await comments(request, issueId) as Array<Comment & { deletedAt?: string | null }>)
  .filter(comment => !comment.authorAgentId && !comment.deletedAt).map(comment => comment.body)
  .filter(body => [A, B, C].includes(body)).sort();
const liveRunId = async (request: APIRequestContext, issueId: string) =>
  (await json(await request.get(`/api/issues/${issueId}/live-runs`)) as Array<{ id: string }>)[0]!.id;
const runRecord = async (request: APIRequestContext, runId: string) => {
  const response = await request.get(`/api/heartbeat-runs/${runId}`);
  return response.ok() ? `stored, ${(await response.json()).status}` : `missing (${response.status()})`;
};
const paints = (page: Page, count = 2) => page.evaluate(async frames => {
  for (let frame = 0; frame < frames; frame += 1) await new Promise(done => requestAnimationFrame(done));
}, count);

// The page reads the queue, the live runs and the run list apart, and they can disagree for seconds. Here one of those
// reads is held back, and the server's own answer is then passed on unchanged.
/** From `hold()` to `release()`, every answer to these reads is taken from the server but kept from the page. */
async function heldReads(page: Page, url: RegExp) {
  let held: Promise<void> | null = null;
  let release = () => {};
  let kept = 0;
  await page.route(url, async route => {
    if (route.request().method() !== "GET") return route.fallback();
    const response = await route.fetch().catch(() => null);
    if (!response) return; // the page is gone
    if (held) kept += 1;
    await held;
    await route.fulfill({ response }).catch(() => {});
  });
  return { hold: () => { held = new Promise<void>(done => { release = done; }); },
    release: () => { expect.soft(kept, "a real read was held back").toBeGreaterThan(0); held = null; release(); } };
}
/**
 * A and B are sent while the reply is still starting, and it will end before it takes them, so each gets a reply of its
 * own. Sent at that time, the queue lists them both.
 */
async function twoWaiting(page: Page, request: APIRequestContext, info: TestInfo) {
  const chat = await openChat(page, request, info);
  for (const name of ["start.hold", "steer.reject"]) fs.writeFileSync(control(name), "1");
  await send(page, info, "first", FIRST);
  const id = await chat.chatId();
  await expect.poll(() => fs.existsSync(control("pids")), { timeout: 120_000 }).toBe(true);
  for (const [key, text] of [["A", A], ["B", B]] as const) {
    await send(page, info, key, text);
    await serverHas(request, id, text);
    await expect(unheard(page, text)).toHaveCount(1);
  }
  await expect.poll(async () => (await queued(request, id)).entries.length, { timeout: 30_000 }).toBe(2);
  fs.rmSync(control("start.hold"));
  await expect.poll(turnsHeld, { timeout: 120_000 }).toBe(1);
  await expect(page.getByText("Reading the plan, part 1.")).toBeVisible({ timeout: 30_000 });
  return id;
}
/** Ends the turn and waits until the page draws the next one at work. */
async function nextReply(page: Page, part: number) {
  await finishTurn(page);
  await expect.poll(turnsHeld, { timeout: 60_000 }).toBe(part);
  await expect(page.getByText(`Reading the plan, part ${part}.`)).toBeVisible({ timeout: 30_000 });
}
async function answeredInOrder(page: Page, request: APIRequestContext, info: TestInfo, id: string) {
  await finishAll(page, request, id);
  await shot(page, info, "answered");
  await everyFrame(page, info, ["first", "A", "B"]);
  const order = await finalOrder(page);
  before(order, "Answer 1", "A");
  before(order, "A", "Answer 2");
  before(order, "Answer 2", "B");
  before(order, "B", "Answer 3");
}

test("a second waiting message stays out of the tray when the queue read is older than the run read", async ({ page, request }, info) => {
  const queueReads = await heldReads(page, /\/api\/issues\/[^/]+\/queued-comments(\?|$)/);
  let sawBoth = false;
  page.on("response", async response => {
    if (sawBoth || !/\/queued-comments$/.test(response.url()) || response.request().method() !== "GET") return;
    const queue = await response.json().catch(() => null) as Queue | null;
    if (queue?.entries[0]?.comment.body === A && queue.entries[1]?.comment.body === B) sawBoth = true;
  });
  const id = await twoWaiting(page, request, info);
  await expect.poll(() => sawBoth, { timeout: 30_000 }).toBe(true);
  const actions = (text: string) => bubble(page, text).getByRole("button", { name: /^(Edit|Delete) message$/ });
  // The page's last queue read is from while both waited for the same reply. What happens next it hears from the run reads.
  queueReads.hold();
  const second = (await comments(request, id)).find(comment => comment.body === B)!.id;
  const named = page.waitForResponse(async response => /\/runs$/.test(new URL(response.url()).pathname) &&
    (await response.text()).includes(second), { timeout: 90_000 });
  await nextReply(page, 2);
  expect(await actions(A).count(), "A is being answered").toBe(0);
  await nextReply(page, 3);
  await named;
  await paints(page, 30);
  await shot(page, info, "queue-read-held");
  for (const text of [A, B]) expect(await actions(text).count(), `no menu after delivery: ${text}`).toBe(0);
  queueReads.release();
  await answeredInOrder(page, request, info, id);
});

test("waiting messages keep their places when the run list is older than the live-run read", async ({ page, request }, info) => {
  const runList = await heldReads(page, /\/api\/issues\/[^/]+\/runs(\?|$)/);
  const id = await twoWaiting(page, request, info);
  // Only the live-run read can say which reply took A, and then B; A's reply ends before the run list has it.
  runList.hold();
  await nextReply(page, 2);
  await paints(page, 30);
  await shot(page, info, "run-list-held-A");
  await nextReply(page, 3);
  await paints(page, 30);
  await shot(page, info, "run-list-held-B");
  runList.release();
  await answeredInOrder(page, request, info, id);
});

async function disconnectEvents(page: Page) {
  let down = false;
  let close: () => Promise<void> = async () => {};
  await page.routeWebSocket(/\/events\/ws/, socket => {
    if (down) { void socket.close(); return; }
    close = () => socket.close();
    socket.connectToServer();
  });
  return async () => { down = true; await close(); };
}

const emptyLiveList = (page: Page) => page.waitForResponse(async response =>
  /\/api\/issues\/[^/]+\/live-runs$/.test(response.url()) && (await response.json()).length === 0, { timeout: 60_000 });

test("a live-only reply keeps its message below a saved note after the live list empties", async ({ page, request }, info) => {
  const disconnect = await disconnectEvents(page);
  const older = await heldReads(page, /\/api\/(issues\/[^/]+(\/(runs|active-run|queued-comments))?|companies\/[^/]+\/(chats\/[^/]+|issues\/chat-bootstrap))(\?|$)/);
  const id = await twoWaiting(page, request, info);
  const note = "Note: the checklist has nine steps.";
  fs.writeFileSync(control("save"), note);
  await expect.poll(async () => (await comments(request, id)).some(c => c.authorAgentId && c.body === note),
    { timeout: 30_000 }).toBe(true);
  await expect(bubble(page, note)).toBeVisible();
  await paints(page);
  for (const key of ["A", "B"]) before(await finalOrder(page), note, key);
  older.hold();
  await disconnect();
  const a = (await comments(request, id)).find(comment => comment.body === A)!.id;
  const live = page.waitForResponse(async response => /\/api\/issues\/[^/]+\/live-runs$/.test(response.url()) &&
    (await response.text()).includes(a), { timeout: 60_000 });
  await finishTurn(page);
  await expect.poll(turnsHeld, { timeout: 60_000 }).toBe(2);
  const [reply] = await (await live).json();
  expect(reply.contextWakeCommentId ?? reply.contextCommentId).toBe(a);
  await page.waitForResponse(async response => response.url().includes(`/heartbeat-runs/${reply.id}/`) &&
    (await response.text()).includes("Reading the plan, part 2."), { timeout: 30_000 });
  await paints(page);
  await finishTurn(page);
  await expect.poll(turnsHeld, { timeout: 60_000 }).toBe(3);
  const empty = emptyLiveList(page);
  await finishTurn(page);
  await empty;
  await paints(page);
  await shot(page, info, "live-list-empty");
  await everyFrame(page, info, ["first", "A", "B"]);
  for (const key of ["A", "B"]) before(await finalOrder(page), note, key);
  older.release();
});

test("a kept command does not restart when the last reply ends", async ({ page, request }, info) => {
  const disconnect = await disconnectEvents(page);
  const history = await heldReads(page, /\/api\/issues\/[^/]+\/runs(\?|$)/);
  const chat = await openChat(page, request, info);
  const id = await startReply(page, request, info, chat);
  await finishAll(page, request, id);
  history.hold();
  // Catch the page's first recent window at admission, not while A is still queued.
  // The other queries (including any by-ID reads) keep their own, later release.
  const admit = Promise.withResolvers<void>();
  await page.route(/\/api\/issues\/[^/]+\/runs\?view=recent$/, async route => {
    let window: APIResponse;
    await expect.poll(async () => {
      window = await route.fetch();
      return (await window.json()).some((row: { status: string }) => row.status === "running");
    }, { intervals: [10], timeout: 30_000 }).toBe(true);
    await admit.promise;
    await route.fulfill({ response: window! });
  }, { times: 1 });
  fs.writeFileSync(control("command"), "1");
  fs.writeFileSync(control("steer.reject"), "1");
  for (const n of [1, 2, 3]) await watch(page, `reply${n}`, `Answer ${n}: `);
  await watch(page, "command", "Bash");
  await watch(page, "expanded", "echo checklist");
  await send(page, info, "A", A);
  await expect.poll(turnsHeld, { timeout: 60_000 }).toBe(2);
  const running = page.locator('[data-conversation-tool-running="true"]');
  // The live verb can be in the status line or in the folded command row itself.
  const commandRow = page.getByTestId("task-chat-history-content").getByRole("button", { name: "Expand 1 activity" });
  const inlineCommand = commandRow.filter({ hasText: "Running a command" });
  await expect(page.getByRole("status", { name: "Running a command" }).or(inlineCommand).first()).toBeVisible({ timeout: 30_000 });
  await expect(commandRow.filter({ hasText: /echo checklist|Running a command/ })).toBeVisible();
  await send(page, info, "B", B, { queue: true });
  await expect(unheard(page, B)).toHaveCount(1);
  const run = await liveRunId(request, id);
  const earlier = await heldReads(page, new RegExp(`/heartbeat-runs/${run}(/|\\?|$)`));
  earlier.hold();
  await disconnect();
  await nextReply(page, 3);
  const empty = emptyLiveList(page);
  await finishTurn(page);
  await empty;
  await expect(page.getByText("Answer 3: ").first()).toBeVisible({ timeout: 30_000 });
  await paints(page);
  await shot(page, info, "after-last-reply");
  expect(await running.count(), "the ended command is not running").toBe(0);
  await expect(page.getByTestId("task-chat-history-content").getByText(/^(Bash|Echo checklist)$/)).toBeVisible();
  for (const n of [1, 2, 3]) await expect(page.getByText(`Answer ${n}: `)).toHaveCount(1);
  // The history can first return a pre-start row for A and only then its ending.
  // Keep sampling through both: neither the command nor its progress may reappear below B.
  before(await finalOrder(page), "command", "Answer 3");
  await watch(page, "restarted", "Running a command");
  const listing = (status: string) => page.waitForResponse(async response => /\/runs$/.test(new URL(response.url()).pathname) &&
    (await response.json()).some((row: { runId: string; status: string }) => row.runId === run && row.status === status),
  { timeout: 60_000 });
  const starting = listing("running");
  admit.resolve();
  await starting;
  await paints(page);
  await shot(page, info, "older-history");
  const ended = listing("succeeded");
  earlier.release();
  history.release();
  await ended;
  await paints(page);
  await shot(page, info, "after-history");
  await everyFrame(page, info, ["first", "A", "B"]);
  const { frames } = await readFrames(page);
  expect(frames.some(frame => frame.counts.restarted), "the command did not restart on release").toBe(false);
  for (const n of [1, 2, 3]) {
    await expect(page.getByText(`Answer ${n}: `)).toHaveCount(1);
    expect(frames.some(frame => (frame.counts[`reply${n}`] ?? 0) > 1)).toBe(false);
  }
});

// Save the three reads together, for the very same run. A different query (including a
// requestCommentIds or runIds batch) must wait for its own answer, never get the recent window.
async function freezeRunReads(page: Page, request: APIRequestContext, list: ReturnType<Page["waitForRequest"]>,
  status: "queued" | "running", start: () => Promise<void>) {
  const recent = await list;
  const issue = recent.url().split("/runs?")[0]!;
  const saved = new Map<string, APIResponse>();
  const given = new Set<string>();
  let release!: () => void;
  const untilRelease = new Promise<void>(done => { release = done; });
  let captured!: () => void;
  const ready = new Promise<void>(done => { captured = done; });
  let frozen = true;
  await page.route(/\/api\/issues\/[^/]+\/(runs|active-run|live-runs)(\?|$)/, async route => {
    if (!frozen || route.request().method() !== "GET") return route.fallback();
    await ready;
    const url = route.request().url();
    const response = saved.get(url);
    if (!response) { await untilRelease; return route.fallback(); }
    await route.fulfill({ response });
    given.add(new URL(url).pathname.split("/").at(-1)!);
  });
  await start();
  let wake = "";
  let runId = "";
  await expect.poll(async () => {
    const snapshot = await Promise.all([request.fetch(recent), request.get(`${issue}/active-run`), request.get(`${issue}/live-runs`)]);
    const [runs, active, live] = await Promise.all(snapshot.map(response => json(response)));
    const run = live.length === 1 && live[0];
    if (run && run.status === status && active?.id === run.id && active.status === status &&
        runs.some((r: { runId: string; status: string }) => r.runId === run.id && r.status === status)) {
      for (const response of snapshot) saved.set(response.url(), response);
      wake = run.wakeupRequestId;
      runId = run.id;
      return true;
    }
    return false;
  }, { intervals: [10], timeout: 30_000 }).toBe(true);
  expect(wake).toBeTruthy();
  captured();
  return { wake, runId, given, release: () => { frozen = false; release(); } };
}

// A pre-existing Pi agent whose sandbox plugin is now off. Seed only configuration
// (the disposable server has no Pi pack to hire with), never a run, comment or queue.
async function agentWithoutSandbox() {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const postgres = createRequire(path.join(REPO, "packages/db/package.json"))("postgres");
  const sql = postgres(config.database.connectionString, { max: 1 });
  try {
    await sql`insert into plugins (plugin_key, package_name, version, manifest_json, status)
      values (${sandbox.id}, '@paperclipai/plugin-fake-sandbox', ${sandbox.version}, ${sql.json(sandbox)}, 'disabled')
      on conflict (plugin_key) do nothing`;
    const [environment] = await sql`insert into environments (name, driver, config)
      values (${randomUUID()}, 'sandbox', '{"provider":"fake-plugin"}') returning id`;
    const [agent] = await sql`insert into agents (company_id, name, adapter_type, adapter_config, runtime_config, default_environment_id)
      values (${companyId}, ${"Reader " + randomUUID().slice(0, 8)}, 'paperclip_runner',
        '{"provider":"pi_rpc","model":"paperclip/gpt-6.1-sol","piRpcThinkingLevel":"high"}',
        '{"heartbeat":{"enabled":false,"wakeOnDemand":true}}', ${environment.id}) returning id`;
    return agent;
  } finally {
    await sql.end();
  }
}

for (const chat of [true, false]) test(`a failed start returns the waiting message to its ${chat ? "chat message" : "task tray @once"} despite an older live read`, async ({ page, request }, info) => {
  const disconnect = await disconnectEvents(page);
  const agent = await agentWithoutSandbox();
  chatAgents.push(agent.id);
  const issue = chat ? await json(await request.post(`/api/companies/${companyId}/chats/${agent.id}`, { data: {} }))
    : await json(await request.post(`/api/companies/${companyId}/issues`, { data: {
      title: "Launch checklist", description: FIRST, assigneeAgentId: agent.id, status: "todo",
    } }));
  const ref = chat ? issue.id : issue.identifier;
  if (!chat) await expect.poll(async () => (await json(await request.get(`/api/issues/${ref}/runs`)))[0]?.status, { timeout: 60_000 }).toBe("failed");
  // A cold open can answer all three reads from one bootstrap, without issuing
  // a run-list request at all. Let the page make its individual reads first.
  const list = page.waitForRequest(/\/runs\?view=recent$/, { timeout: 60_000 });
  await page.route(/\/(chat-bootstrap|chats\/[^/]+\/bootstrap)(\?|$)/, async route => {
    const response = await route.fetch();
    await list;
    await route.fulfill({ response });
  });
  await page.goto(chat ? `/${prefix}/chats/${agent.id}` : `/${prefix}/issues/${issue.identifier}`);
  await expect(composer(page)).toBeVisible({ timeout: 60_000 });
  const reads = await freezeRunReads(page, request, list, "running", async () => {
    await composer(page).fill(A);
    await page.getByTestId("task-chat-composer-send").click();
  });
  await disconnect();
  const fresh = page.waitForResponse(async response => {
    if (!/\/queued-comments$/.test(response.url())) return false;
    const queue = await response.json() as Queue;
    return Boolean(queue.queueId && queue.queueId !== reads.wake && queue.entries.some(entry => entry.comment.body === A));
  }, { timeout: 60_000 });
  await expect.poll(() => runRecord(request, reads.runId), { timeout: 60_000 }).toBe("stored, failed");
  await fresh;
  // active-run is optional (the task may already report no execution). When asked,
  // it too gets only the matching running snapshot.
  await expect.poll(() => [...reads.given], { timeout: 30_000 }).toEqual(expect.arrayContaining(["runs", "live-runs"]));
  await paints(page);
  await shot(page, info, "waiting-again");
  if (chat) {
    await bubble(page, A).hover();
    for (const name of ["Edit message", "Delete message"]) await expect(bubble(page, A).getByRole("button", { name })).toBeVisible({ timeout: 10_000 });
  } else await expect(page.getByTestId("task-chat-queued-messages")).toContainText(A);
  reads.release();
});

test("a reload while the second reply is queued draws the messages in their places from its first frame", async ({ page, request }, info) => {
  const list = page.waitForRequest(/\/runs\?view=recent$/, { timeout: 60_000 });
  const id = await twoWaiting(page, request, info);
  await nextReply(page, 2);
  const reads = await freezeRunReads(page, request, list, "queued", async () => {
    fs.writeFileSync(control("finish"), "1");
  });
  reads.given.clear();
  await page.reload();
  await expect(bubble(page, B)).toBeVisible({ timeout: 60_000 });
  await expect(page.getByText("Answer 2: ").first()).toBeVisible({ timeout: 30_000 });
  await paints(page, 60);
  await shot(page, info, "reloaded-while-queued");
  await expect.poll(() => reads.given.size, { timeout: 30_000 }).toBe(3);
  reads.release();
  await expect.poll(turnsHeld, { timeout: 60_000 }).toBe(3);
  await answeredInOrder(page, request, info, id);
});

test("a reply kept until the run list has it is not read again @once", async ({ page, request }, info) => {
  const disconnect = await disconnectEvents(page);
  const runList = await heldReads(page, /\/api\/issues\/[^/]+\/runs(\?|$)/);
  const id = await twoWaiting(page, request, info);
  runList.hold();
  await nextReply(page, 2);
  const ended = (await json(await request.get(`/api/issues/${id}/live-runs`)) as Array<{ id: string }>)[0]!.id;
  // Without the event stream the page polls; it misses that A's reply ended.
  await disconnect();
  await nextReply(page, 3);
  const current = (await json(await request.get(`/api/issues/${id}/live-runs`)) as Array<{ id: string }>)[0]!.id;
  const reads = { ended: 0, current: 0 };
  // Count from the current reply's first poll on: a last read of the ended one may still be on its way before it.
  await page.waitForRequest(sent => sent.url().includes(`/heartbeat-runs/${current}/`), { timeout: 30_000 });
  page.on("request", sent => {
    if (sent.url().includes(`/heartbeat-runs/${current}/`)) reads.current += 1;
    if (sent.url().includes(`/heartbeat-runs/${ended}/`)) reads.ended += 1;
  });
  await expect.poll(() => reads.current, { timeout: 60_000 }).toBeGreaterThanOrEqual(8);
  expect(reads.ended, "reads of the ended reply while the run list is held").toBe(0);
  // Once the run list has it, the page reads it a few times, as it reads any ended reply. A reader that still
  // polled it would read it about as often as the current one.
  const listed = page.waitForResponse(async response => /\/runs$/.test(new URL(response.url()).pathname) &&
    (await response.text()).includes(current), { timeout: 60_000 });
  runList.release();
  await listed;
  const readMore = async (count: number) => {
    const from = reads.current;
    await expect.poll(() => reads.current, { timeout: 60_000 }).toBeGreaterThanOrEqual(from + count);
  };
  await readMore(10);
  expect(reads.ended, "reads of the ended reply over ten reads of the current one").toBeLessThanOrEqual(4);
});

test("a second waiting message stays out of the tray when the queue read is from between two replies", async ({ page, request }, info) => {
  const runList = await heldReads(page, /\/api\/issues\/[^/]+\/runs(\?|$)/);
  let between: string | null = null;
  let given = 0;
  let frozen = false;
  await page.route(/\/api\/issues\/[^/]+\/queued-comments(\?|$)/, async route => {
    if (route.request().method() !== "GET" || !frozen) return route.fallback();
    if (between === null) return; // no newer look reaches the page: this read is never answered
    given += 1;
    return route.fulfill({ contentType: "application/json", body: between });
  });
  const id = await twoWaiting(page, request, info);
  const second = (await comments(request, id)).find(comment => comment.body === B)!.id;
  // Between two replies the queue names no run. Take the server's own answer of that moment, and give the page no newer one.
  runList.hold();
  fs.writeFileSync(control("finish"), "1");
  await expect.poll(async () => {
    const text = await (await request.get(`/api/issues/${id}/queued-comments`)).text();
    const queue = JSON.parse(text) as { state: string | null; targetRunId?: string | null; entries: Array<{ comment: { id: string } }> };
    const ofThatMoment = Boolean(queue.state) && !queue.targetRunId && queue.entries.some(entry => entry.comment.id === second);
    if (ofThatMoment) between = text;
    return ofThatMoment;
  }, { intervals: [10], timeout: 60_000 }).toBe(true);
  frozen = true;
  await expect.poll(turnsHeld, { timeout: 60_000 }).toBe(2);
  await nextReply(page, 3);
  await paints(page, 60);
  await shot(page, info, "look-from-between-replies");
  expect(given, "the page read the held answer").toBeGreaterThan(0);
  frozen = false;
  runList.release();
  await answeredInOrder(page, request, info, id);
});


// The agent asked with a card. The reply to the answered card names the message the asking reply took, again: the message
// stays where that first reply took it.
for (const between of [false, true]) test(`after an answered question card the request stays above the work it started${between ? ", also with a message sent before the answer" : ""}`, async ({ page, request }, info) => {
  const chat = await openChat(page, request, info);
  const id = await startReply(page, request, info, chat);
  fs.writeFileSync(control("ask"), "1");
  await expect.poll(async () => (await json(await request.get(`/api/issues/${id}/interactions`)) as unknown[]).length, { timeout: 60_000 }).toBe(1);
  await expect.poll(async () => (await json(await request.get(`/api/issues/${id}/runs`)) as Array<{ status: string }>)[0]?.status, { timeout: 60_000 }).toBe("succeeded");
  if (between) {
    await send(page, info, "B", B);
    await expect.poll(turnsHeld, { timeout: 60_000 }).toBe(2);
    await finishTurn(page);
    await expect(page.getByText("Answer 2: ").first()).toBeVisible({ timeout: 30_000 });
  }
  const submit = page.getByRole("button", { name: "Submit answers" });
  if (between && !await submit.isVisible()) await page.getByText("Unanswered question").first().click();
  await page.getByText("Blue", { exact: true }).last().click();
  await submit.click();
  await expect.poll(turnsHeld, { timeout: 60_000 }).toBe(between ? 3 : 2);
  await finishAll(page, request, id);
  await page.reload();
  await expect(page.getByText(`Answer ${between ? 3 : 2}: `).first()).toBeVisible({ timeout: 60_000 });
  await paints(page, 60);
  await shot(page, info, "reloaded");
  const order = await finalOrder(page);
  before(order, "first", "part 1");
  before(order, "first", between ? "B" : "Answer 2");
});
