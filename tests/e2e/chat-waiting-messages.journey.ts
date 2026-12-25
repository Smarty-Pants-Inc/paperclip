import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import fs from "node:fs";
import { createServer, type Server } from "node:http";
import path from "node:path";
import { expect, test as base, type APIRequestContext, type APIResponse, type Page, type TestInfo } from "@playwright/test";
import { json } from "./agent-chat.shared";

// Fork journey, with its own config (upstream's *.spec.ts partition and the fork journeys' config do not list it).
// A chat message the server has received is drawn in the session as an ordinary message from the first frame,
// whatever it waits for: never in the tray above the composer, never gone for a frame, never drawn twice, and no
// unexpected reordering. The reload case checks the final order, not intermediate frames while the turns finish.
// Real server in authenticated mode with a signed-in person, real Runner, real browser; only the model and Pi's driver are
// scripted (tests/e2e/fixtures/chat-waiting-messages-codex.mjs), and each turn works until this journey ends it.
// Run: pnpm exec playwright test --config tests/e2e/playwright-chat-waiting-messages.config.ts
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
  for (const name of ["say", "finish", "steer.hold", "start.hold", "log", "pids", "turns"]) fs.rmSync(control(name), { force: true });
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
/** A change to the queue from elsewhere: it is written against the queue just read, and again when that moved meanwhile (409). */
async function writeElsewhere(request: APIRequestContext, issueId: string, write: (queue: Queue) => Promise<APIResponse>) {
  const before = await queued(request, issueId);
  const response = await write(before);
  if (response.status() !== 409) return expect(response.status()).toBe(200);
  const latest = await queued(request, issueId);
  expect(latest.revision, "only resubmit a change if the queue itself changed").not.toBe(before.revision);
  expect((await write(latest)).status()).toBe(200);
}
const shot = (page: Page, info: TestInfo, name: string) => page.screenshot({ path: info.outputPath(`${name}.png`) });
/** The last frame's order, from the top. */
const finalOrder = async (page: Page) => (await readFrames(page)).frames.at(-1)!.order;
const before = (order: string[], upper: string, lower: string) =>
  expect(order.indexOf(upper), `${upper} above ${lower} in ${order.join(" > ")}`).toBeLessThan(order.indexOf(lower));

test("text during a reply is in the session and stays where the reply reads it", async ({ page, request }, info) => {
  const chat = await openChat(page, request, info);
  const id = await startReply(page, request, info, chat);
  fs.writeFileSync(control("steer.hold"), "1");
  await send(page, info, "A", A);
  await expect.soft(unheard(page, A)).toHaveCount(1);
  await say(page, "Note: the plan has nine steps.");
  await shot(page, info, "1-waiting");
  fs.rmSync(control("steer.hold"));
  await expect.poll(() => providerLog().includes("steer read in turn 1"), { timeout: 30_000 }).toBe(true);
  await expect.soft(unheard(page, A)).toHaveCount(0);
  await say(page, "Note: comparing the daily work now.");
  await finishAll(page, request, id);
  await shot(page, info, "2-answered");
  await everyFrame(page, info, ["first", "A"]);
  before(await finalOrder(page), "A", "Answer 1");
});

test("text with a file waits in the session and is read by the next reply", async ({ page, request }, info) => {
  const chat = await openChat(page, request, info);
  const id = await startReply(page, request, info, chat);
  await send(page, info, "A", A, { file: true });
  await serverHas(request, id, A);
  await expect.soft(unheard(page, A)).toHaveCount(1);
  await say(page, "Note: the plan has nine steps.");
  await shot(page, info, "1-waiting");
  await finishTurn(page);
  await expect.poll(turnsHeld, { timeout: 60_000 }).toBe(2);
  await say(page, "Note: reading the file.");
  await shot(page, info, "2-next-reply");
  await finishAll(page, request, id);
  await everyFrame(page, info, ["first", "A"]);
  const order = await finalOrder(page);
  before(order, "Answer 1", "A");
  before(order, "A", "Answer 2");
});

test("three waiting messages keep their order through to the last answer", async ({ page, request }, info) => {
  const chat = await openChat(page, request, info);
  const id = await startReply(page, request, info, chat);
  await send(page, info, "A", A, { file: true });
  await serverHas(request, id, A);
  await send(page, info, "B", B, { queue: true });
  await serverHas(request, id, B);
  await send(page, info, "C", C, { queue: true });
  await serverHas(request, id, C);
  await expect.soft(unheard(page, C)).toHaveCount(1);
  await say(page, "Note: the plan has nine steps.");
  await shot(page, info, "1-waiting");
  await finishTurn(page);
  await expect.poll(turnsHeld, { timeout: 60_000 }).toBe(2);
  await say(page, "Note: reading the file.");
  await shot(page, info, "2-next-reply");
  await finishAll(page, request, id);
  await shot(page, info, "3-answered");
  await everyFrame(page, info, ["first", "A", "B", "C"]);
  const order = await finalOrder(page);
  before(order, "Answer 1", "A");
  before(order, "A", "B");
  before(order, "B", "C");
});

test("a message sent while the agent is paused is in the session until it resumes", async ({ page, request }, info) => {
  const chat = await openChat(page, request, info);
  const id = await startReply(page, request, info, chat);
  // The pause stops the reply under way; the message is sent once the pause has taken hold.
  await json(await request.post(`/api/agents/${chat.agentId}/pause`, { data: {} }));
  await expect(page.getByText(/ is paused\./).first()).toBeVisible({ timeout: 30_000 });
  await expect.poll(async () => (await json(await request.get(`/api/agents/${chat.agentId}`))).lifecycleState, { timeout: 90_000 }).toBe("paused");
  await send(page, info, "A", A);
  await serverHas(request, id, A);
  await expect.soft(bubble(page, A)).toBeVisible();
  await shot(page, info, "1-waiting");
  await json(await request.post(`/api/agents/${chat.agentId}/resume`, { data: {} }));
  await expect.poll(turnsHeld, { timeout: 120_000 }).toBeGreaterThanOrEqual(2);
  await say(page, "Note: back from the pause.");
  await finishAll(page, request, id);
  await expect.soft(unheard(page, A)).toHaveCount(0);
  await shot(page, info, "2-resumed");
  await everyFrame(page, info, ["first", "A"]);
});

test("messages sent while a lost run recovers are in the session, with no recovery sentence", async ({ page, request }, info) => {
  const chat = await openChat(page, request, info);
  const id = await startReply(page, request, info, chat);
  await send(page, info, "A", A, { file: true });
  await serverHas(request, id, A);
  await expect.soft(unheard(page, A)).toHaveCount(1);
  // The run's own processes die, as when its computer is lost: only this server's provider and its Runner.
  const runs = async () => await json(await request.get(`/api/issues/${id}/runs`)) as Array<{ runId: string; status: string }>;
  const lost = (await runs()).find(run => run.status === "running")!.runId;
  for (const pid of fs.readFileSync(control("pids"), "utf8").split(" ")) process.kill(Number(pid), "SIGKILL");
  await expect.poll(async () => (await runs()).find(run => run.runId === lost)?.status, { timeout: 90_000 }).not.toBe("running");
  await shot(page, info, "1-lost");
  await send(page, info, "B", B);
  await serverHas(request, id, B);
  await expect.soft(bubble(page, B)).toBeVisible();
  await shot(page, info, "2-second");
  await everyFrame(page, info, ["first", "A", "B"]);
  before(await finalOrder(page), "A", "B");
  // Recovery may retry on a later clock: pause this agent so it starts nothing in a later case.
  await json(await request.post(`/api/agents/${chat.agentId}/pause`, { data: {} }));
});

test("a message sent with Queue stands in the session and is read by the next reply", async ({ page, request }, info) => {
  const chat = await openChat(page, request, info);
  const id = await startReply(page, request, info, chat);
  await send(page, info, "A", A, { queue: true });
  await serverHas(request, id, A);
  await expect.soft(unheard(page, A)).toHaveCount(1);
  await say(page, "Note: the plan has nine steps.");
  await shot(page, info, "1-waiting");
  await finishTurn(page);
  await expect.poll(turnsHeld, { timeout: 60_000 }).toBe(2);
  await say(page, "Note: reading the queued one.");
  await finishAll(page, request, id);
  await everyFrame(page, info, ["first", "A"]);
  const order = await finalOrder(page);
  before(order, "Answer 1", "A");
  before(order, "A", "Answer 2");
});

test("a reload while messages wait draws them in the session from its first frame", async ({ page, request }, info) => {
  const chat = await openChat(page, request, info);
  const id = await startReply(page, request, info, chat);
  await send(page, info, "A", A, { queue: true });
  await serverHas(request, id, A);
  await send(page, info, "B", B, { queue: true });
  await serverHas(request, id, B);
  await expect.poll(() => page.evaluate(() => Object.keys((window as unknown as { __atSave: Record<string, number> }).__atSave)),
    { timeout: 30_000 }).toEqual(expect.arrayContaining(["A", "B"]));
  await page.reload();
  await expect.soft(bubble(page, B)).toBeVisible({ timeout: 60_000 });
  await say(page, "Note: still working after the reload.");
  await shot(page, info, "1-reloaded");
  await everyFrame(page, info, ["first", "A", "B"]);
  await finishAll(page, request, id);
  // While the turns finish, fix-line can paint the waiting messages above the answers for one frame and put them back
  // (seen with and without this change). Nothing may go missing or be drawn twice meanwhile, and the order ends right.
  await everyFrame(page, info, ["first", "A", "B"], { reordered: true });
  before(await finalOrder(page), "A", "B");
});

test("a send the server has not received is not drawn as sent @once", async ({ page, request }, info) => {
  const chat = await openChat(page, request, info);
  await startReply(page, request, info, chat);
  await page.route("**/api/issues/*/comments", route => route.request().method() === "POST" ? route.abort("internetdisconnected") : route.continue());
  await send(page, info, "A", A);
  await expect(page.getByText("Your message is saved on this device")).toBeVisible({ timeout: 30_000 });
  await shot(page, info, "not-sent");
  await expect(page.locator("[data-thread-anchor]").filter({ hasText: A })).toHaveCount(0);
  await page.unroute("**/api/issues/*/comments");
});

async function chooseInMenu(page: Page, text: string, item: string | RegExp) {
  await bubble(page, text).getByRole("button", { name: "Message actions" }).click();
  await page.getByRole("menuitem", { name: item }).click();
}
/** The queued messages as the server orders them, and as the session draws them. */
async function sameOrder(page: Page, request: APIRequestContext, issueId: string, expected: string[]) {
  await expect.poll(async () => (await queued(request, issueId)).entries.map(entry => entry.comment.body), { timeout: 30_000 }).toEqual(expected);
  await expect.poll(async () => page.evaluate(texts => texts.map(text => ({ text, top: [...document.querySelectorAll("[data-thread-anchor]")]
    .find(row => row.textContent?.includes(text))?.getBoundingClientRect().top ?? Infinity })).sort((left, right) => left.top - right.top)
    .map(row => row.text), expected), { timeout: 30_000 }).toEqual(expected);
}

test("Move, Delete, Edit and Steer work from the message's menu, and a failed Steer can be tried again @once", async ({ page, request }, info) => {
  const chat = await openChat(page, request, info);
  const id = await startReply(page, request, info, chat);
  for (const [key, text] of [["A", A], ["B", B], ["C", C]] as const) {
    await send(page, info, key, text, { queue: true });
    await serverHas(request, id, text);
  }
  await sameOrder(page, request, id, [A, B, C]);
  const menu = bubble(page, A).getByRole("button", { name: "Message actions" });
  await expect(menu).toBeVisible();
  await menu.click();
  await shot(page, info, "1-menu");
  await page.keyboard.press("Escape");
  await chooseInMenu(page, C, "Move earlier");
  await sameOrder(page, request, id, [A, C, B]);
  await chooseInMenu(page, A, "Move later");
  await sameOrder(page, request, id, [C, A, B]);
  await chooseInMenu(page, A, "Move earlier");
  await sameOrder(page, request, id, [A, C, B]);
  await chooseInMenu(page, B, "Delete message");
  await sameOrder(page, request, id, [A, C]);
  await expect(page.getByText(B)).toHaveCount(0);
  await chooseInMenu(page, C, "Edit message");
  await expect(page.getByRole("button", { name: "Save queued message" })).toBeVisible();
  await composer(page).click();
  await page.keyboard.press("ControlOrMeta+End");
  await page.keyboard.insertText(" And the names.");
  await page.getByRole("button", { name: "Save queued message" }).click();
  await expect(bubble(page, C)).toContainText("And the names.");
  await page.route("**/queued-comments/*/steer", route => route.abort("internetdisconnected"));
  await chooseInMenu(page, A, "Send this message into the running reply");
  // The failed message stays waiting and can be steered again. (The line's own words for it do not show: the message
  // leaves the queue on the press and comes back on the failure, on fix-line without this change too.)
  await expect(unheard(page, A)).toHaveCount(1);
  await bubble(page, A).getByRole("button", { name: "Message actions" }).click();
  await expect(page.getByRole("menuitem", { name: "Send this message into the running reply" })).toBeEnabled();
  await page.keyboard.press("Escape");
  await shot(page, info, "2-failed-steer");
  await page.unroute("**/queued-comments/*/steer");
  await chooseInMenu(page, A, "Send this message into the running reply");
  await expect.poll(async () => (await queued(request, id)).entries.some(entry => entry.comment.body === A), { timeout: 30_000 }).toBe(false);
  await expect(bubble(page, A)).not.toContainText(/Couldn/);
  await expect(unheard(page, A)).toHaveCount(0);
  await shot(page, info, "3-steered");
  await finishAll(page, request, id);
  await everyFrame(page, info, ["first", "A", "C"], { reordered: true });
});

test("the opt-in timed steer counts down on the message, can be cancelled, and steers @once", async ({ page, request }, info) => {
  await settings(request, { enableQueuedMessageSteerCountdown: true });
  try {
    const chat = await openChat(page, request, info);
    const id = await startReply(page, request, info, chat);
    await send(page, info, "A", A);
    await serverHas(request, id, A);
    await expect(bubble(page, A)).toContainText(/Sending in \d+s/);
    await shot(page, info, "1-countdown");
    await bubble(page, A).getByRole("button", { name: "Cancel" }).click();
    await expect(bubble(page, A)).not.toContainText(/Sending in/);
    await send(page, info, "B", B);
    await serverHas(request, id, B);
    await finishTurn(page);
    await expect.poll(turnsHeld, { timeout: 60_000 }).toBe(2);
    await finishAll(page, request, id);
    await send(page, info, "C", C);
    await expect.poll(turnsHeld, { timeout: 60_000 }).toBeGreaterThan(turnsDone());
    const D = "Also note the venue.";
    await send(page, info, "D", D);
    await expect(bubble(page, D)).toContainText(/Sending in \d+s/);
    await expect.poll(() => providerLog().includes("steer read in turn"), { timeout: 30_000 }).toBe(true);
    await expect(bubble(page, D)).not.toContainText(/Sending in/);
    await shot(page, info, "2-steered");
    await finishAll(page, request, id);
    await everyFrame(page, info, ["first", "A", "B", "D"]);
  } finally {
    await settings(request, { enableQueuedMessageSteerCountdown: false });
  }
});

test("a hold that needs the person keeps its words @once", async ({ page, request }, info) => {
  const chat = await openChat(page, request, info, { maxDailyRuns: 1 });
  const id = await startReply(page, request, info, chat);
  await finishAll(page, request, id);
  await send(page, info, "A", A);
  await serverHas(request, id, A);
  await expect.poll(async () => (await queued(request, id)).executionWait?.message ?? "", { timeout: 30_000 }).not.toBe("");
  const words = (await queued(request, id)).executionWait!.message;
  await expect(page.getByText(words.split(/(?<=\.)\s/)[0]!).first()).toBeVisible({ timeout: 30_000 });
  await expect(bubble(page, A)).toBeVisible();
  await shot(page, info, "held");
  await everyFrame(page, info, ["first", "A"], { recoveryWords: true });
});

test("a task page keeps its tray @once", async ({ page, request }, info) => {
  const agent = await json(await request.post(`/api/companies/${companyId}/agents`, { data: {
    name: `Worker ${randomUUID().slice(0, 4)}`, role: "general", adapterType: "paperclip_runner",
    adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
  } }));
  const issue = await json(await request.post(`/api/companies/${companyId}/issues`, { data: {
    title: "Launch checklist", description: FIRST, status: "todo", assigneeAgentId: agent.id,
  } }));
  chatAgents.push(agent.id);
  lookupChatId = issue.id;
  await page.goto(`/${prefix}/issues/${issue.identifier}`);
  await expect.poll(turnsHeld, { timeout: 120_000 }).toBe(1);
  await composer(page).click();
  await composer(page).fill(A);
  await page.keyboard.press("Enter");
  await serverHas(request, issue.id, A);
  await expect(page.getByTestId("task-chat-queued-messages")).toContainText(A, { timeout: 30_000 });
  await shot(page, info, "1-task-tray");
  // A paused task takes its queued messages into the conversation, as before.
  await json(await request.post(`/api/issues/${issue.id}/tree-holds`, { data: { mode: "pause" } }));
  await expect(bubble(page, A)).toBeVisible({ timeout: 30_000 });
  await expect(page.getByTestId("task-chat-queued-messages").getByText(A)).toHaveCount(0);
  await shot(page, info, "2-task-paused");
  fs.writeFileSync(info.outputPath("paused-message.txt"), await bubble(page, A).innerText());
});

/** A local server has no hosted computer, so the page never gets the receipt that a stopped run's computer ended: give it. */
const computerEnded = (page: Page) => page.route(/\/api\/heartbeat-runs\/[^/]+$/, async (route) => {
  const response = await route.fetch();
  const run = await response.json();
  if (run.status === "cancelled" && run.resultJson?.executionCancellation) run.resultJson.executionCancellation.state = "acknowledged";
  await route.fulfill({ response, json: run });
});
/** The delivery the next waiting message offers on the page itself once nothing runs. */
const lineSendNow = (page: Page, text: string) => bubble(page, text).getByRole("button", { name: "Send queued messages" });
/** Two messages sent with Queue while a reply works, then Stop, until the page can deliver them. */
async function stopWithTwoWaiting(page: Page, request: APIRequestContext, info: TestInfo) {
  const chat = await openChat(page, request, info);
  const id = await startReply(page, request, info, chat);
  await send(page, info, "A", A, { queue: true });
  await serverHas(request, id, A);
  await send(page, info, "B", B, { queue: true });
  await serverHas(request, id, B);
  await computerEnded(page);
  await page.getByRole("button", { name: "Stop", exact: true }).first().click();
  await expect(page.getByText(/^Stopped after/).first()).toBeVisible({ timeout: 30_000 });
  await expect(lineSendNow(page, A)).toBeVisible({ timeout: 60_000 });
  return id;
}

test("after Stop nothing is said to be on its way, and Send now on the next message works at the first press", async ({ page, request }, info) => {
  const id = await stopWithTwoWaiting(page, request, info);
  await expect.soft(page.getByText("Message on its way")).toHaveCount(0);
  await expect.soft(page.getByTestId("task-chat-composer-stop")).toHaveCount(0);
  await expect.soft(page.getByTestId("task-chat-composer-send")).toBeVisible();
  await expect.soft(lineSendNow(page, A), "the next message offers Send now on its line").toBeVisible();
  await expect.soft(lineSendNow(page, B)).toHaveCount(0);
  await shot(page, info, "1-stopped");
  const turns = turnsHeld();
  await lineSendNow(page, A).click();
  const failure = bubble(page, A).getByRole("alert");
  await expect.poll(async () => turnsHeld() > turns || await failure.count() > 0, { timeout: 60_000 }).toBe(true);
  await shot(page, info, "2-first-press");
  await expect(failure, "the first press does not fail").toHaveCount(0);
  expect(turnsHeld(), "the first press sends").toBe(turns + 1);
  await expect.poll(async () => (await queued(request, id)).entries.map(entry => entry.comment.body), { timeout: 30_000 }).toEqual([B]);
  await say(page, "Note: reading the one sent now.");
  await expect(unheard(page, B)).toHaveCount(1);
  await expect(lineSendNow(page, B)).toHaveCount(0);
  await shot(page, info, "3-sent");
  await finishAll(page, request, id);
  await everyFrame(page, info, ["first", "A", "B"]);
  const order = await finalOrder(page);
  before(order, "A", "Answer 2");
  before(order, "Answer 2", "B");
});

test("Send now sends nothing when the message was edited or deleted elsewhere, or a reply has started @once", async ({ page, request }, info) => {
  // This page can miss what happens elsewhere: once `deaf`, its live connection brings it nothing.
  let deaf = false;
  await page.routeWebSocket(/\/events\/ws/, socket => {
    const server = socket.connectToServer();
    server.onMessage(message => { if (!deaf) socket.send(message); });
  });
  const id = await stopWithTwoWaiting(page, request, info);
  const turns = turnsHeld();
  const failure = (text: string) => bubble(page, text).getByRole("alert");
  const bodies = async () => (await queued(request, id)).entries.map(entry => entry.comment.body);

  deaf = true;
  const edited = `${A} And the names.`;
  await writeElsewhere(request, id, queue => request.patch(`/api/issues/${id}/queued-comments/${queue.entries[0]!.comment.id}`,
    { data: { body: edited, queueId: queue.queueId, revision: queue.revision } }));
  await expect(bubble(page, A)).not.toContainText("And the names.");
  await lineSendNow(page, A).click();
  await expect(failure(A)).toContainText("This message changed.");
  await expect(bubble(page, A)).toContainText("And the names.");
  expect(turnsHeld()).toBe(turns);
  expect(await bodies()).toEqual([edited, B]);
  await shot(page, info, "1-edited-elsewhere");

  deaf = false;
  await page.reload();
  await expect(lineSendNow(page, A)).toBeVisible({ timeout: 60_000 });
  deaf = true;
  await writeElsewhere(request, id, queue => request.delete(`/api/issues/${id}/queued-comments/${queue.entries[0]!.comment.id}`,
    { data: { queueId: queue.queueId, revision: queue.revision } }));
  const read = page.waitForResponse(response => new URL(response.url()).pathname.endsWith("/queued-comments"), { timeout: 30_000 });
  await lineSendNow(page, A).click();
  await read;
  await expect(lineSendNow(page, B), "the page has the queue without it").toBeVisible({ timeout: 30_000 });
  expect(turnsHeld(), "the one behind it is not sent").toBe(turns);
  expect(await bodies()).toEqual([B]);
  await shot(page, info, "2-deleted-elsewhere");

  deaf = false;
  await page.reload();
  await expect(lineSendNow(page, B)).toBeVisible({ timeout: 60_000 });
  await expect(page.locator("[data-thread-anchor]").filter({ hasText: A })).toHaveCount(0);
  deaf = true;
  await writeElsewhere(request, id, queue => request.post(`/api/issues/${id}/queued-comments/interrupt`,
    { data: { queueId: queue.queueId, revision: queue.revision, targetRunId: null } }));
  await expect.poll(turnsHeld, { timeout: 60_000 }).toBe(turns + 1);
  await lineSendNow(page, B).click();
  await expect(lineSendNow(page, B)).toHaveCount(0, { timeout: 30_000 });
  await shot(page, info, "3-reply-started");
  deaf = false;
  await page.reload();
  await finishAll(page, request, id);
  expect(turnsHeld(), "one press elsewhere, one reply").toBe(turns + 1);
});

// Delete removes a stored message, so it is checked against the server's own records. The same cases run on a build
// without the menu, where the control is a button on the message or the tray row's trash.
/** The control that deletes this waiting message, or null when the page offers none. */
async function deleteControl(page: Page, text: string) {
  const menu = bubble(page, text).getByRole("button", { name: "Message actions" });
  if (await menu.count()) {
    // While a change is under way the menu itself is disabled.
    if (await menu.isDisabled()) return menu;
    await menu.click();
    return page.getByRole("menuitem", { name: "Delete message" });
  }
  // The line's own build before the menu: a button on the message.
  const button = bubble(page, text).getByRole("button", { name: "Delete message" });
  if (await button.count()) {
    await bubble(page, text).hover();
    return button;
  }
  const trash = page.locator('[data-testid^="task-chat-queued-message-"]').filter({ hasText: text })
    .locator('[data-testid^="task-chat-queued-discard-"]');
  return await trash.count() ? trash : null;
}
/** Tries to delete the message as a person would, and says what the page offered. */
async function tryDelete(page: Page, text: string) {
  const control = await deleteControl(page, text);
  if (!control) return "none offered";
  const state = await control.isDisabled() ? "disabled" : "enabled";
  // Force only past a disabled control: an open menu may still be moving into place.
  await control.click({ force: state === "disabled" });
  await page.keyboard.press("Escape");
  // Whatever the press started has been sent once the page has painted again.
  await page.evaluate(() => new Promise(done => requestAnimationFrame(() => requestAnimationFrame(done))));
  return state;
}
/** Every delete the page asks the server for. */
function deletesAsked(page: Page) {
  const asked: string[] = [];
  page.on("request", sent => { if (sent.method() === "DELETE" && /\/(queued-)?comments\//.test(sent.url())) asked.push(new URL(sent.url()).pathname); });
  return asked;
}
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
/** Moves the message one place up, from its menu or, on a build without the menu, from its button. */
async function moveEarlier(page: Page, text: string) {
  if (await bubble(page, text).getByRole("button", { name: "Message actions" }).count()) return chooseInMenu(page, text, "Move earlier");
  await bubble(page, text).hover();
  await bubble(page, text).getByRole("button", { name: "Move message up" }).click();
}
const proof = (name: string, facts: Record<string, unknown>) => console.log(`PROOF ${name}: ${JSON.stringify(facts)}`);
async function withWaiting(page: Page, request: APIRequestContext, info: TestInfo, texts: Array<[string, string]>) {
  const chat = await openChat(page, request, info);
  const id = await startReply(page, request, info, chat);
  for (const [key, text] of texts) {
    await send(page, info, key, text, { queue: true });
    await serverHas(request, id, text);
  }
  // The page has read a queue that holds the last one: its actions are then written against the queue as it is.
  await expect(bubble(page, texts.at(-1)![1]).getByRole("button", { name: /^(Message actions|Delete message)$/ })).toHaveCount(1, { timeout: 30_000 });
  return { id, run: await liveRunId(request, id) };
}

test("Delete while a Stop is pending deletes nothing @once", async ({ page, request }, info) => {
  const { id, run } = await withWaiting(page, request, info, [["A", A], ["B", B]]);
  const asked = deletesAsked(page);
  let release!: () => void;
  const held = new Promise<void>(done => { release = done; });
  await page.route("**/api/heartbeat-runs/*/cancel", async route => { await held; await route.continue(); });
  const stopAsked = page.waitForRequest("**/api/heartbeat-runs/*/cancel");
  await page.getByRole("button", { name: "Stop", exact: true }).first().click();
  await stopAsked;
  const offered = await tryDelete(page, A);
  await shot(page, info, "stop-pending");
  const facts = { offered, deletesAsked: asked.length, stored: await stored(request, id), run: await runRecord(request, run) };
  release();
  await expect(page.getByText(/^Stopped after/).first()).toBeVisible({ timeout: 30_000 });
  const after = { stored: await stored(request, id), run: await runRecord(request, run) };
  proof("stop pending", { ...facts, afterStop: after });
  expect.soft(facts.deletesAsked, "no delete is asked").toBe(0);
  expect.soft(after.stored).toEqual([A, B].sort());
  expect(after.run).toMatch(/^stored, /);
});

test("Delete in a paused chat deletes nothing @once", async ({ page, request }, info) => {
  const { id, run } = await withWaiting(page, request, info, [["A", A], ["B", B]]);
  const asked = deletesAsked(page);
  // The page learns of the pause before it has read the queue again: it still holds the waiting messages.
  await page.route("**/api/issues/*/queued-comments", route => route.request().method() === "GET" ? undefined : route.continue());
  await json(await request.post(`/api/issues/${id}/tree-holds`, { data: { mode: "pause" } }));
  await expect(page.getByText("Task is paused.").first()).toBeVisible({ timeout: 60_000 });
  await expect.poll(async () => (await json(await request.get(`/api/issues/${id}/live-runs`)) as unknown[]).length, { timeout: 60_000 }).toBe(0);
  const offered = await tryDelete(page, A);
  await shot(page, info, "paused");
  await page.unrouteAll({ behavior: "ignoreErrors" });
  await page.reload();
  await expect(page.getByText("Task is paused.").first()).toBeVisible({ timeout: 60_000 });
  await expect(page.getByText(A).first()).toBeVisible({ timeout: 30_000 });
  const afterReload = await tryDelete(page, A);
  const facts = { offered, afterReload, deletesAsked: asked.length, stored: await stored(request, id), run: await runRecord(request, run) };
  proof("paused", facts);
  expect.soft(facts.deletesAsked, "no delete is asked").toBe(0);
  expect.soft(facts.stored).toEqual([A, B].sort());
  expect(facts.run).toMatch(/^stored, /);
});

test("of two deletes used at once one is made and the other is refused @once", async ({ page, request }, info) => {
  const { id, run } = await withWaiting(page, request, info, [["A", A], ["B", B], ["C", C]]);
  const asked = deletesAsked(page);
  let release!: () => void;
  const held = new Promise<void>(done => { release = done; });
  await page.route("**/api/issues/*/queued-comments/*", async route => {
    if (route.request().method() === "DELETE") await held;
    await route.continue();
  });
  const first = await tryDelete(page, B);
  const second = await tryDelete(page, A);
  await shot(page, info, "two-at-once");
  const sent = asked.length;
  release();
  await expect.poll(() => stored(request, id), { timeout: 30_000 }).not.toContain(B);
  const facts = { first, second, deletesAsked: sent, stored: await stored(request, id), run: await runRecord(request, run) };
  proof("two at once", facts);
  expect.soft(facts.deletesAsked, "one delete is asked").toBe(1);
  expect.soft(facts.stored).toEqual([A, C].sort());
  expect(facts.run).toMatch(/^stored, /);
});

test("Delete removes only the message chosen @once", async ({ page, request }, info) => {
  const { id, run } = await withWaiting(page, request, info, [["A", A], ["B", B], ["C", C]]);
  const before = await stored(request, id);
  const asked = deletesAsked(page);
  const offered = await tryDelete(page, B);
  await expect.poll(() => stored(request, id), { timeout: 30_000 }).not.toContain(B);
  const facts = { offered, deletesAsked: asked.length, before, stored: await stored(request, id), run: await runRecord(request, run) };
  proof("normal delete", facts);
  expect.soft(facts.deletesAsked).toBe(1);
  expect.soft(facts.stored).toEqual([A, C].sort());
  expect(facts.run).toMatch(/^stored, /);
});

/** The given messages as the page draws them, from the top. */
const drawnOrder = (page: Page, texts: string[]) => page.evaluate(all => all.map(text => ({ text, top: [...document.querySelectorAll("[data-thread-anchor]")]
  .find(row => row.textContent?.includes(text))?.getBoundingClientRect().top ?? Infinity })).sort((left, right) => left.top - right.top)
  .map(row => row.text), texts);

test("only the next message can interrupt, and the others keep waiting in their order while it goes @once", async ({ page, request }, info) => {
  // A chat whose provider offers no steering: the page is told so on each queue read. The press itself is real.
  await page.route("**/api/issues/*/queued-comments", async route => {
    if (route.request().method() !== "GET") return route.continue();
    const response = await route.fetch();
    await route.fulfill({ response, json: { ...await response.json(), steeringDisposition: "unsupported" } });
  });
  const { id } = await withWaiting(page, request, info, [["A", A], ["B", B], ["C", C]]);
  // The order is changed elsewhere to the reverse of the sending order.
  await writeElsewhere(request, id, queue => request.put(`/api/issues/${id}/queued-comments/order`, { data: { queueId: queue.queueId,
    revision: queue.revision, orderedCommentIds: queue.entries.map(entry => entry.comment.id).reverse() } }));
  await page.reload();
  await expect.poll(() => drawnOrder(page, [A, B, C]), { timeout: 60_000 }).toEqual([C, B, A]);
  await expect(bubble(page, C).getByRole("button", { name: "Message actions" })).toBeVisible();
  const offers: number[] = [];
  for (const text of [C, B, A]) {
    await bubble(page, text).getByRole("button", { name: "Message actions" }).click();
    offers.push(await page.getByRole("menuitem", { name: "Stop this reply and answer this message now" }).count());
    await page.keyboard.press("Escape");
  }
  expect.soft(offers, "only the next message offers to end the reply").toEqual([1, 0, 0]);
  const answered = page.waitForResponse("**/queued-comments/interrupt");
  await chooseInMenu(page, C, "Stop this reply and answer this message now");
  expect((await answered).status()).toBe(200);
  const waits = async (when: string) => {
    await expect.soft(unheard(page, B), `${when}: the second still waits`).toHaveCount(1);
    await expect.soft(unheard(page, A), `${when}: the third still waits`).toHaveCount(1);
    await expect.configure({ soft: true }).poll(() => drawnOrder(page, [A, B, C]), { message: `${when}: the order stays` }).toEqual([C, B, A]);
  };
  await waits("while it goes");
  await shot(page, info, "1-handover");
  console.log(`HANDOVER ${JSON.stringify(await queued(request, id).then(q => ({ state: q.state, wait: q.executionWait?.reason, next: q.entries.map(entry => entry.comment.body), turns: turnsHeld() })))}`);
  await page.reload();
  await expect(bubble(page, A)).toBeVisible({ timeout: 60_000 });
  await waits("after a reload");
  await shot(page, info, "2-reloaded");
});

/** A reconnect makes the page reconcile its queue. Unlike replaying an arbitrary
 * activity event, this doesn't depend on which event arrived last. */
async function liveEvents(page: Page) {
  const live = { deaf: false, disconnect: async (): Promise<void> => { throw new Error("No live connection"); } };
  await page.routeWebSocket(/\/events\/ws/, socket => {
    live.disconnect = () => socket.close();
    socket.connectToServer().onMessage(message => {
      if (!live.deaf) socket.send(message);
    });
  });
  return live;
}
/** Holds the answer of the page's next queue read, taken from the server now, until it is released. */
async function heldQueueRead(page: Page) {
  let armed = false;
  let caught!: () => void;
  let release!: () => void;
  const taken = new Promise<void>(done => { caught = done; });
  const released = new Promise<void>(done => { release = done; });
  await page.route("**/api/issues/*/queued-comments", async route => {
    if (!armed || route.request().method() !== "GET") return route.continue();
    armed = false;
    const response = await route.fetch();
    caught();
    await released;
    await route.fulfill({ response });
  });
  return { arm: () => { armed = true; }, taken, release };
}
const paints = (page: Page, count = 2) => page.evaluate(async frames => {
  for (let frame = 0; frame < frames; frame += 1) await new Promise(done => requestAnimationFrame(done));
}, count);

const stillWaiting = "Not possible right now. Your message is still waiting.";

/** A hold the page has not read: the agent's daily run limit is reached, and another message arrives from elsewhere. */
async function holdChat(request: APIRequestContext, issueId: string) {
  await json(await request.patch(`/api/agents/${chatAgents.at(-1)}`, { data: { runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, maxDailyRuns: 1 } } } }));
  await json(await request.post(`/api/issues/${issueId}/comments`, { data: { body: C, clientRequestId: randomUUID() } }));
  await expect.poll(async () => (await queued(request, issueId)).executionWait?.message ?? "", { timeout: 30_000 }).not.toBe("");
  return (await queued(request, issueId)).executionWait!.message.split(/(?<=\.)\s/)[0]!;
}

for (const background of [false, true]) test(`Send now sends nothing when a hold began ${background ? "while an older queue read is still open" : "after the page last read"} @once`, async ({ page, request }, info) => {
  const live = await liveEvents(page);
  const read = await heldQueueRead(page);
  const id = await stopWithTwoWaiting(page, request, info);
  const turns = turnsHeld();
  // Let the Stop events drain before counting requests. Reconnect for a known
  // pre-hold answer, either already on screen or still on its way to the page.
  live.deaf = true;
  read.arm();
  await live.disconnect();
  await read.taken;
  if (!background) {
    const landed = page.waitForResponse("**/queued-comments");
    read.release();
    await landed;
  }
  const words = await holdChat(request, id);
  await expect(page.getByText(words)).toHaveCount(0);
  await expect(lineSendNow(page, A)).toBeVisible();
  let reads = 0;
  let sends = 0;
  page.on("request", sent => {
    if (sent.method() === "GET" && sent.url().endsWith("/queued-comments")) reads++;
    if (sent.url().endsWith("/queued-comments/interrupt")) sends++;
  });
  const alert = bubble(page, A).getByRole("alert");
  try {
    await lineSendNow(page, A).click();
    // The person needs an answer even while the earlier request cannot finish.
    await expect.soft(alert).toContainText(stillWaiting);
    console.log(`HOLD ${JSON.stringify({ background, reads, sends, newReplies: turnsHeld() - turns })}`);
    expect.soft(reads, "one new read at the press").toBe(1);
  } finally {
    if (background) {
      const landed = page.waitForResponse("**/queued-comments");
      read.release();
      await landed;
    }
  }
  await paints(page);
  await shot(page, info, "held");
  console.log(`AFTER RELEASE ${JSON.stringify({ background, sends, waiting: await unheard(page, A).count() })}`);
  expect(sends, "nothing is sent").toBe(0);
  expect(turnsHeld()).toBe(turns);
  await expect(page.getByText(words).first()).toBeVisible();
  await expect(lineSendNow(page, A), "the old read cannot undo the hold").toHaveCount(0);
  await expect(unheard(page, A)).toHaveCount(1);
  expect((await queued(request, id)).entries.map(entry => entry.comment.body).slice(0, 2)).toEqual([A, B]);
  await expect(unheard(page, C)).toHaveCount(1);
  expect(await drawnOrder(page, [A, B, C])).toEqual([A, B, C]);
});

const editOverlaps = [
  { overlap: "Delete during Save", saving: true, remove: A },
  { overlap: "Save during Delete", saving: false, remove: A },
  { overlap: "Save during Delete of the edited message", saving: false, remove: C },
];
for (const { overlap, saving, remove, reopen, reloadRefusal } of [
  ...editOverlaps.map(race => ({ ...race, reopen: false, reloadRefusal: false })),
  ...editOverlaps.map(race => ({ ...race, reopen: true, reloadRefusal: false })),
  { overlap: "Reload immediately after a refused Save", saving: false, remove: A, reopen: true, reloadRefusal: true },
]) test(`${overlap}: only the first change is sent${reopen ? " with a reopened edit" : " @once"}`, async ({ page, request }, info) => {
  const { id } = await withWaiting(page, request, info, [["A", A], ["B", B], ["C", C]]);
  if (await bubble(page, C).getByRole("button", { name: "Message actions" }).count()) {
    await chooseInMenu(page, C, "Edit message");
  } else {
    // Same check on the page before the menu.
    await bubble(page, C).hover();
    await bubble(page, C).getByTestId(/^task-chat-queued-edit-/).click();
  }
  const save = page.getByRole("button", { name: "Save queued message" });
  await expect(save).toBeVisible();
  await composer(page).click();
  await page.keyboard.press("ControlOrMeta+End");
  await page.keyboard.insertText(" And the names.");
  const edited = `${C} And the names.`;
  await expect(composer(page)).toContainText(edited);

  const reopenEdit = async () => {
    await page.reload();
    await expect(save).toBeVisible({ timeout: 30_000 });
    await expect(composer(page)).toHaveText(edited);
  };
  if (reopen) await reopenEdit();

  const first = saving ? "PATCH" : "DELETE";
  const asked: string[] = [];
  let release!: () => void;
  const released = new Promise<void>(done => { release = done; });
  await page.route("**/api/issues/*/queued-comments/*", async route => {
    const method = route.request().method();
    asked.push(method);
    if (method === first) await released;
    await route.continue();
  });
  try {
    if (saving) await save.click();
    else expect(await tryDelete(page, remove)).toBe("enabled");
    await expect.poll(() => asked).toEqual([first]);
    if (saving) {
      expect.soft(await tryDelete(page, A)).toBe("disabled");
    } else {
      await save.click();
      await expect.soft(page.getByText(stillWaiting)).toBeVisible();
      // Reload before releasing Delete or doing anything else with the refused edit.
      if (reloadRefusal) {
        expect(asked).toEqual(["DELETE"]);
        await reopenEdit();
      }
      await expect.soft(composer(page)).toContainText(edited);
    }
    console.log(`EDIT ${JSON.stringify({ overlap, reopen, asked, draft: saving ? undefined : await composer(page).innerText() })}`);
    await shot(page, info, "overlap");
    expect(asked).toEqual([first]);
  } finally {
    release();
  }
  // Navigating away can cancel the held request. Only the recovered text matters here.
  if (reloadRefusal) return;
  if (!saving) {
    await expect(bubble(page, remove)).toHaveCount(0);
    await expect(composer(page)).toContainText(edited);
    if (remove === C) {
      expect((await queued(request, id)).entries.map(entry => entry.comment.body)).toEqual([A, B]);
      await shot(page, info, "kept-draft");
      expect(asked).toEqual(["DELETE"]);
      return;
    }
    await save.click();
  }
  await expect(bubble(page, C)).toContainText(edited);
  expect((await queued(request, id)).entries.map(entry => entry.comment.body)).toEqual(saving ? [A, B, edited] : [B, edited]);
  expect(asked).toEqual(saving ? ["PATCH"] : ["DELETE", "PATCH"]);
  if (reopen && !saving) {
    await page.reload();
    await expect(bubble(page, C)).toContainText(edited, { timeout: 30_000 });
    await expect(composer(page)).toHaveText("");
    await expect(save).toHaveCount(0);
    await shot(page, info, "saved-and-reloaded");
  }
});

test("a queue read that began before a Move does not put the old order back @once", async ({ page, request }, info) => {
  const live = await liveEvents(page);
  const read = await heldQueueRead(page);
  const { id } = await withWaiting(page, request, info, [["A", A], ["B", B], ["C", C]]);
  await sameOrder(page, request, id, [A, B, C]);
  read.arm();
  await live.disconnect();
  await read.taken;
  live.deaf = true;
  await moveEarlier(page, C);
  await sameOrder(page, request, id, [A, C, B]);
  const from = (await readFrames(page)).frames.length;
  const landed = page.waitForResponse("**/queued-comments").catch(() => null);
  read.release();
  await landed;
  await paints(page, 60);
  const later = (await readFrames(page)).frames.slice(from).map(frame => frame.order.filter(key => ["A", "B", "C"].includes(key)).join(""));
  console.log(`OLDREAD ${JSON.stringify({ orderAfterTheOldReadEnded: await drawnOrder(page, [A, B, C]).then(texts => texts.map(text => ({ [A]: "A", [B]: "B", [C]: "C" })[text]).join("")), framesSeen: [...new Set(later)] })}`);
  await shot(page, info, "after-old-read");
  expect(await drawnOrder(page, [A, B, C])).toEqual([A, C, B]);
  expect(later.filter(order => order !== "ACB"), "no frame goes back").toEqual([]);
});

for (const late of [false, true]) test(`after a Move and a reload the waiting messages stand in the server's order from the first frame${late ? ", also when the queue read answers last" : ""}`, async ({ page, request }, info) => {
  const { id } = await withWaiting(page, request, info, [["A", A], ["B", B], ["C", C]]);
  await sameOrder(page, request, id, [A, B, C]);
  await moveEarlier(page, C);
  await sameOrder(page, request, id, [A, C, B]);
  // Each painted frame after the reload: the three from the top, and whether the agent has each (s) or not yet (w).
  await page.addInitScript(texts => {
    const seen = (window as unknown as { __rows: string[] }).__rows = [] as string[];
    const tick = () => {
      const rows = [...document.querySelectorAll("[data-thread-anchor]")].filter(row => row.checkVisibility({ visibilityProperty: true }))
        .flatMap(row => {
          const at = texts.findIndex(text => row.textContent?.includes(text));
          return at < 0 ? [] : [{ name: "ABC"[at]! + (row.querySelector('[data-delivery-state="unheard"]') ? "w" : "s"), top: row.getBoundingClientRect().top }];
        }).sort((left, right) => left.top - right.top).map(row => row.name).join("");
      if (rows && seen.at(-1) !== rows) seen.push(rows);
      requestAnimationFrame(tick);
    };
    requestAnimationFrame(tick);
  }, [A, B, C]);
  if (late) {
    // The queue read is the slowest one: it is answered only after the page has everything else.
    let release!: () => void;
    const released = new Promise<void>(done => { release = done; });
    await page.route("**/api/issues/*/queued-comments", async route => {
      if (route.request().method() === "GET") await released;
      await route.fallback();
    });
    const others = Promise.all(["/comments", "/runs", "/live-runs"].map(part =>
      page.waitForResponse(response => new URL(response.url()).pathname.endsWith(part) || response.url().includes("/bootstrap"), { timeout: 60_000 })));
    await page.reload();
    await others;
    await paints(page, 90);
    release();
  } else await page.reload();
  await expect(bubble(page, A)).toBeVisible({ timeout: 60_000 });
  await paints(page, 60);
  const rows = await page.evaluate(() => (window as unknown as { __rows: string[] }).__rows);
  console.log(`RELOAD ${late ? "late" : "plain"} ${JSON.stringify(rows)}`);
  await shot(page, info, "reloaded");
  expect(rows).toEqual(["AwCwBw"]);
});
