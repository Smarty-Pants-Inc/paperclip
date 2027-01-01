import { randomUUID } from "node:crypto";
import { expect, test, type APIRequestContext, type Page, type Route } from "@playwright/test";

// Ours. A page asks for a chat before its live line is open, and live events are not replayed. What changes in between must
// show all the same, in the orders below of the early answer, the page's own reads, the line and the change. Real server, real
// page. Most cases hold back the very answer that is too old, and check that it was. Answers are held back or dropped, not
// changed, except where a case says so. Where a later event would show the change by accident, the line says nothing more.
test.setTimeout(150_000);

const FIRST = "The first message.", NEW = "It came in the gap.";
const QUESTION = { kind: "ask_user_questions", title: "Tiles", payload: { version: 1, title: "Tiles", questions: [
  { id: "side", prompt: "Which side first?", selectionMode: "single", options: [{ id: "north", label: "North" }, { id: "south", label: "South" }] }] } };

/** The page's own read that carries a change, whether an answer already has it, and the last thing the line says about it. */
const CHANGES = {
  "message": { read: /\/recent-comments$/, has: (answer: string) => answer.includes(NEW), said: /issue\.comment_added/ },
  "question": { read: /\/interactions$/, has: (answer: string) => answer.includes("Which side first?"), said: /thread_interaction_created/ },
  "answer": { read: /\/interactions$/, has: (answer: string) => answer.includes('"status":"answered"'), said: /thread_interaction_answered/ },
  "file": { read: /\/attachments$/, has: (answer: string) => answer.includes("tiles.txt"), said: /issue\.attachment_added/ },
  // The status notice names the chat also for a signed-in person; the run's later "lease released" does not.
  "run's end": { read: /\/runs$/, has: (answer: string) => !answer.includes('"status":"running"'), said: /"status":"(cancelled|succeeded)"/ },
  "message whose run is over": { read: /\/runs$/, has: (answer: string) => answer.includes(NEW), said: /"status":"(cancelled|succeeded)"/ },
};
type Change = keyof typeof CHANGES;

const ORDERS = {
  "after the early answer; then the line opens, then the chat comes": { held: "chat", changes: ["message", "question", "answer", "file", "run's end"] },
  "after the early answer was read; then the line opens, then that answer arrives": { held: "early answer", changes: ["message", "question", "file", "run's end"] },
  "after the line opened; the early answer was read before and arrives last": { held: "late answer", changes: ["message whose run is over"] },
  "during the page's own read; then the line opens": { held: "own read", changes: ["message", "file"] },
  "during the page's own read, with the line open": { held: "read on the line", changes: ["file"] },
  "during the page's own read; the early answer has it and arrives first": { held: "both", changes: ["message", "file"] },
  "after the early answer; the line fails first and opens later, then the chat comes": { held: "chat, line fails", changes: ["message", "file", "run's end"] },
  "after the early answer; the first repeated read fails": { held: "chat, read fails", changes: ["message"] },
} satisfies Record<string, { held: string; changes: Change[] }>;

function gate() {
  let open!: () => void;
  const opened = new Promise<void>(resolve => { open = resolve; });
  return { open, opened };
}

async function call(request: APIRequestContext, method: string, route: string, data?: object) {
  const response = await request.fetch(`/api/${route}`, { method, data });
  expect(response.ok(), `${method} ${route}: ${response.status()}`).toBe(true);
  return response.json();
}

const company = (request: APIRequestContext) =>
  call(request, "POST", "companies", { name: `${Array.from(randomUUID().slice(0, 8), digit => String.fromCharCode(65 + parseInt(digit, 16))).join("")} tiles` });

async function newChat(request: APIRequestContext, companyId: string, name: string, command = ["true"]) {
  const agent = await call(request, "POST", `companies/${companyId}/agents`, { name, adapterType: "process",
    adapterConfig: { command: command[0], args: command.slice(1), graceSec: 1 }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } } });
  const chat = await call(request, "POST", `companies/${companyId}/chats/${agent.id}`, {});
  const say = (body: string) => call(request, "POST", `issues/${chat.id}/comments`, { body, clientRequestId: randomUUID() });
  const works = () => call(request, "PATCH", `agents/${agent.id}`, { runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } });
  const running = async () => (await call(request, "GET", `issues/${chat.id}/live-runs`)).filter((run: { status: string }) => run.status === "running");
  // Until its process is noted, a Stop counts as made before the start and hands the message back to a signed-in person.
  const started = () => expect.poll(async () => {
    const [run] = await running();
    return run ? Boolean((await call(request, "GET", `heartbeat-runs/${run.id}`)).processStartedAt) : false;
  }, { timeout: 30_000 }).toBe(true);
  return { agent, chat, say, works, running, started };
}

async function runningTask(request: APIRequestContext, companyId: string) {
  const { agent, works } = await newChat(request, companyId, "Gardener", ["sleep", "600"]);
  await works();
  const task = await call(request, "POST", `companies/${companyId}/issues`, { title: "Tile the wall", assigneeAgentId: agent.id, status: "backlog" });
  const first = await call(request, "POST", `issues/${task.id}/comments`, { body: FIRST });
  await call(request, "PATCH", `issues/${task.id}`, { status: "todo" });
  let run = "";
  await expect.poll(async () => {
    run = (await call(request, "GET", `issues/${task.id}/live-runs`)).find((row: { status: string }) => row.status === "running")?.id ?? "";
    return run ? Boolean((await call(request, "GET", `heartbeat-runs/${run}`)).processStartedAt) : false;
  }, { timeout: 30_000 }).toBe(true);
  return { task, first, run };
}

async function attach(request: APIRequestContext, companyId: string, chatId: string, issueCommentId: string) {
  const response = await request.post(`/api/companies/${companyId}/issues/${chatId}/attachments`, {
    multipart: { issueCommentId, file: { name: "tiles.txt", mimeType: "text/plain", buffer: Buffer.from("tiles") } } });
  expect(response.ok()).toBe(true);
}

const history = (page: Page) => page.locator('[data-testid="task-chat-history-content"]:not([inert])');
const questionCard = (page: Page) => page.getByTestId("task-chat-composer-takeover").getByText("Which side first?");
/** As when a computer gets the right time from the network. The clock goes on from there; the page's own running time doesn't jump. */
const setClockBack = async (page: Page) => page.clock.setSystemTime(await page.evaluate(() => Date.now()) - 30_000);
/** What says that a task's agent works: its picture in the title card, or the word Live where there is none. */
const working = (page: Page) => page.getByTestId("task-title-working").or(page.getByText("Live", { exact: true }));
/** The two frames in which a page shows what has just arrived. */
const frames = (page: Page) => page.evaluate(() => new Promise(done => requestAnimationFrame(() => requestAnimationFrame(done))));
const isBootstrap = ({ pathname }: URL) => /\/(chat-)?bootstrap$/.test(pathname);
const has = (change: Change, answer: string) => CHANGES[change].has(answer);

/** The test's own line, with the session of a signed-in run, if there is one. */
async function ownLine(request: APIRequestContext, baseURL: string, companyId: string, told: (data: string) => void) {
  const { cookies } = await request.storageState();
  const Line = WebSocket as unknown as new (url: string, init: { headers: Record<string, string> }) => WebSocket;
  const line = new Line(`${baseURL.replace(/^http/, "ws")}/api/companies/${companyId}/events/ws`,
    { headers: { cookie: cookies.map(cookie => `${cookie.name}=${cookie.value}`).join("; "), origin: baseURL } });
  line.onmessage = ({ data }) => told(String(data));
  await new Promise((resolve, reject) => { line.onopen = resolve; line.onerror = reject; });
  return line;
}

/**
 * The page's live line. Its n-th connection waits for `may(n)`. `drop` closes it from the server's side; once `muted`, it
 * passes on nothing but what the line says about itself.
 */
async function pageLine(page: Page, may: (n: number) => Promise<unknown> | void = () => {}) {
  const opened = [gate(), gate()], closed = gate();
  const state = { muted: false, drop: () => {}, opened, closed, said: [] as string[], heard: (_: string) => {} };
  let connections = 0, opens = 0;
  await page.exposeFunction("lineOpened", () => opened[opens++]?.open());
  await page.exposeFunction("lineClosed", () => closed.open());
  await page.addInitScript(() => {
    window.WebSocket = new Proxy(window.WebSocket, { construct(target, args) {
      const socket = Reflect.construct(target, args) as WebSocket;
      if (String(args[0]).includes("/events/ws")) {
        const tell = window as unknown as { lineOpened(): void; lineClosed(): void };
        socket.addEventListener("open", () => tell.lineOpened());
        socket.addEventListener("close", () => tell.lineClosed());
      }
      return socket;
    } });
  });
  await page.routeWebSocket(/\/events\/ws/, async socket => {
    await may(connections += 1);
    const server = socket.connectToServer();
    state.drop = () => { void socket.close(); void server.close(); };
    server.onMessage(message => {
      const text = String(message);
      if (state.muted && !text.includes('"type":"live.')) return;
      socket.send(message);
      state.said.push(text);
      state.heard(text);
    });
  });
  return state;
}

/** Holds back the first answer for this read of the chat that `from` lets through; later ones pass. */
async function holdFirst(page: Page, chatId: string, read: RegExp, from: () => boolean = () => true) {
  const held = { asked: gate(), release: gate(), arrived: gate(), old: "" };
  let taken = false;
  await page.route(({ pathname }) => pathname.includes(chatId) && read.test(pathname), async route => {
    if (taken || !from()) return route.continue();
    taken = true;
    const response = await route.fetch();
    held.old = await response.text();
    held.asked.open();
    await held.release.opened;
    await route.fulfill({ response });
    await (await route.request().response())?.finished();
    held.arrived.open();
  });
  return held;
}

/** On a phone there is no chat list beside the chat; the chat's name opens it. */
async function go(page: Page, name: string) {
  if (page.viewportSize()!.width >= 768) return page.getByRole("link", { name, exact: true }).first().click();
  await page.getByRole("button", { name: "Browse chats" }).click();
  await page.getByRole("option", { name: new RegExp(`^${name}`) }).click();
}

for (const [order, { held, changes }] of Object.entries(ORDERS)) for (const change of changes as Change[]) {
  test(`${change} ${order}`, async ({ page, request, baseURL }) => {
    const { read, has, said } = CHANGES[change];
    const { id: companyId, issuePrefix } = await company(request);
    const { agent, chat, say, works, running, started } = await newChat(request, companyId, "Gardener", change === "run's end" ? ["sleep", "600"] : ["true"]);
    if (change === "run's end") await works();
    const first = await say(FIRST);
    if (change === "run's end") await started();
    if (change === "message whose run is over") await works();
    const card = change === "answer" ? await call(request, "POST", `issues/${chat.id}/interactions`, QUESTION) : null;

    // The test's own line, to know when the server has said all it has to say.
    const settled = gate();
    const line = await ownLine(request, baseURL!, companyId, data => { if (said.test(data) && data.includes(chat.id)) settled.open(); });

    const early = gate(), own = gate(), changed = gate(), told = gate(), opened = gate(), arrived = gate();
    let over = false, changing = false, chunks = 0, failures = 0;
    const old: string[] = [];
    const onTheLine = held === "late answer" || held === "read on the line";
    await page.exposeFunction("lineOpened", () => opened.open());
    await page.addInitScript(fails => {
      let tries = 0;
      window.WebSocket = new Proxy(window.WebSocket, { construct(target, args) {
        if (!String(args[0]).includes("/events/ws")) return Reflect.construct(target, args);
        if (fails && tries++ === 0) return Reflect.construct(target, ["ws://127.0.0.1:9/"]); // Nobody listens there.
        const socket = Reflect.construct(target, args) as WebSocket;
        socket.addEventListener("open", () => (window as unknown as { lineOpened(): void }).lineOpened());
        return socket;
      } });
    }, held === "chat, line fails");
    await page.routeWebSocket(/\/events\/ws/, async socket => {
      if (!onTheLine) await changed.opened;
      if (held === "both") await arrived.opened;
      const server = socket.connectToServer();
      server.onMessage(message => {
        if (over && !String(message).includes('"type":"live.')) return;
        socket.send(message);
        if (said.test(String(message)) && String(message).includes(chat.id)) told.open();
      });
    });
    if (held.startsWith("chat") || held === "read on the line") await page.route(/\/assets\/.*\.js$/, async route => {
      if (!onTheLine) await changed.opened;
      if (route.request().url().includes("/issue-detail-")) { chunks += 1; await opened.opened; }
      await route.continue();
    });

    const holdsOwnRead = ["own read", "read on the line", "both"].includes(held);
    await page.route(({ pathname }) => /\/(chat-)?bootstrap$/.test(pathname), async route => {
      if (held === "both") {
        await changed.opened;
        const response = await route.fetch();
        expect(has(await response.text()), "the early answer has the change").toBe(true);
        await route.fulfill({ response });
        await (await route.request().response())?.finished();
        return arrived.open();
      }
      // A warm-up that the page sends after the change has it. The page gets only the answers it asked for before.
      if (holdsOwnRead || changing) return route.abort();
      const response = await route.fetch();
      old.push(await response.text());
      early.open();
      if (held === "early answer") await opened.opened;
      if (held === "late answer") await changed.opened;
      await route.fulfill({ response });
    });
    await page.route(({ pathname }) => pathname.includes(chat.id) && read.test(pathname), async (route: Route) => {
      if (held === "chat, read fails" && failures++ === 0) return route.abort("connectionreset");
      if (!holdsOwnRead || over || old.length) return route.continue();
      const response = await route.fetch();
      old.push(await response.text());
      own.open();
      await changed.opened;
      await opened.opened;
      await route.fulfill({ response });
      arrived.open();
    });

    await page.goto(`/${issuePrefix}/chats/${agent.id}`, { waitUntil: "commit" });
    await (holdsOwnRead ? own : early).opened;
    if (onTheLine) await opened.opened;
    // The page has acted on the event once it reads the task again.
    const acted = held === "read on the line" ? page.waitForRequest(sent => sent.url().includes(chat.id) && sent.url().includes("view=core")) : null;
    changing = true;
    if (change.startsWith("message")) await say(NEW);
    if (change === "question") await call(request, "POST", `issues/${chat.id}/interactions`, QUESTION);
    if (card) await call(request, "POST", `issues/${chat.id}/interactions/${card.id}/respond`, { answers: [{ questionId: "side", optionIds: ["north"] }] });
    if (change === "file") await attach(request, companyId, chat.id, first.id);
    if (change === "run's end") await call(request, "POST", `heartbeat-runs/${(await running())[0].id}/cancel`, {});
    await settled.opened;
    if (onTheLine) await told.opened;
    await acted;
    over = true;
    expect(old.map(has), "the answers that the page had or waited for were too old").toEqual(old.map(() => false));
    expect(old.length).toBeGreaterThan(0);
    changed.open();

    await expect(history(page).getByText(FIRST).first()).toBeVisible({ timeout: 60_000 });
    const question = page.getByTestId("task-chat-composer-takeover");
    if (change.startsWith("message")) await expect(history(page).getByText(NEW)).toHaveCount(1);
    if (change === "question") await expect(questionCard(page)).toBeVisible();
    if (change === "answer") {
      await expect(history(page).getByText("Answered questions").first()).toBeVisible();
      await expect(question).toHaveCount(0);
    }
    if (change === "file") await expect(history(page).getByText("tiles.txt").first()).toBeVisible();
    if (change === "run's end") {
      await expect(history(page).getByText(/^Stopped/).first()).toBeVisible();
      await expect(page.getByRole("button", { name: /^Stop/ })).toHaveCount(0);
    }
    if (held.startsWith("chat")) expect(chunks, "the chat's own code was held back").toBeGreaterThan(0);
    if (held === "chat, read fails") expect(failures).toBeGreaterThan(1);
    line.close();
    await page.unrouteAll({ behavior: "ignoreErrors" });
  });
}

for (const held of ["its early answer is on its way", "its early answer is on its way, with the clock set back", "the line is down after it was read"] as const) {
  test(`question in a second chat while ${held}`, async ({ page, request }) => {
    const { id: companyId, issuePrefix } = await company(request);
    const one = await newChat(request, companyId, "Gardener"), two = await newChat(request, companyId, "Mason");
    await one.say(FIRST);
    await two.say("The second chat.");
    const onItsWay = held.startsWith("its early answer"), back = held.endsWith("clock set back");
    if (back) await page.clock.install();
    const opened = gate(), asked = gate(), told = gate(), changed = gate(), again = gate();
    let lines = 0, over = false, changing = false, old = "", drop = () => {};
    await page.routeWebSocket(/\/events\/ws/, async socket => {
      const count = lines += 1;
      if (count > 1) await changed.opened;
      const server = socket.connectToServer();
      drop = () => void socket.close();
      server.onMessage(message => {
        (count > 1 ? again : opened).open();
        if (over && !String(message).includes('"type":"live.')) return;
        socket.send(message);
        if (CHANGES.question.said.test(String(message))) told.open();
      });
    });
    await page.route(({ pathname, search }) => /\/chat-bootstrap$/.test(pathname) && search.includes(two.chat.id), async route => {
      if (changing) return route.abort();
      const response = await route.fetch();
      old = await response.text();
      asked.open();
      if (onItsWay) await changed.opened;
      await route.fulfill({ response });
    });
    const go = (name: string) => page.getByRole("link", { name, exact: true }).first().click();
    await page.goto(`/${issuePrefix}/chats/${one.agent.id}`);
    await expect(history(page).getByText(FIRST).first()).toBeVisible({ timeout: 30_000 });
    await opened.opened;
    await go("Mason");
    await asked.opened;
    if (held === "the line is down after it was read") {
      await expect(history(page).getByText("The second chat.").first()).toBeVisible();
      await go("Gardener");
      await expect(history(page).getByText(FIRST).first()).toBeVisible();
      drop();
    }
    // The page has acted on the event once it asks for the open questions again.
    const acted = onItsWay ? page.waitForRequest(sent => sent.url().includes(`${two.chat.id}/pending-questions`)) : null;
    changing = true;
    if (back) await setClockBack(page);
    await call(request, "POST", `issues/${two.chat.id}/interactions`, QUESTION);
    if (acted) await Promise.all([told.opened, acted]);
    over = true;
    expect(CHANGES.question.has(old), "the answer for the second chat was too old").toBe(false);
    changed.open();
    if (held === "the line is down after it was read") {
      await again.opened;
      await go("Mason");
    }
    await expect(history(page).getByText("The second chat.").first()).toBeVisible();
    await expect(page.getByTestId("task-chat-composer-takeover").getByText("Which side first?")).toBeVisible();
    await page.unrouteAll({ behavior: "ignoreErrors" });
  });
}

test("Reviews repeats the card read once after reconnecting without a chat", async ({ page, request }) => {
  const { id: companyId, issuePrefix } = await company(request);
  const task = await call(request, "POST", `companies/${companyId}/issues`, { title: "Tile layout", status: "backlog" });
  const cards = `issues/${task.id}/interactions`;
  const card = await call(request, "POST", cards, {
    kind: "request_confirmation", title: "Tile layout", continuationPolicy: "none",
    payload: { version: 1, prompt: "Use the blue tiles?", acceptLabel: "Confirm", rejectLabel: "Decline" },
  });
  const written = gate(), back = gate();
  const line = await pageLine(page, n => n === 1 ? undefined : back.opened);
  line.heard = data => { if (data.includes("issue.document_created") && data.includes(task.id)) written.open(); };
  // No plugin on this server. Only the queue row is made up; it points at the real card.
  const row = { request: { id: randomUUID(), issueId: task.id, interactionId: card.id } };
  await page.route(`**/companies/${companyId}/tools/action-requests?*`, async route => {
    await line.opened[0]!.opened;
    await route.fulfill({ json: { actionRequests: [row] } });
  });
  const read = await holdFirst(page, task.id, /\/interactions$/);
  let reads = 0;
  page.on("request", sent => { if (new URL(sent.url()).pathname === `/api/${cards}`) reads++; });

  await page.goto(`/${issuePrefix}/apps/review`, { waitUntil: "commit" });
  await read.asked.opened;
  expect(JSON.parse(read.old)).toContainEqual(expect.objectContaining({ id: card.id, status: "pending" }));
  // The document change joins the pending read first. The reconnect needs a repeat even without a chat picture.
  await call(request, "PUT", `issues/${task.id}/documents/layout`, { title: "Layout", format: "markdown", body: "Two rows." });
  await written.opened;
  line.drop();
  await line.closed.opened;
  await call(request, "POST", `${cards}/${card.id}/accept`, {});
  line.muted = true;
  back.open();
  await line.opened[1]!.opened;
  read.release.open();

  const queue = page.getByRole("list", { name: "Requests to review" });
  await expect(queue.getByText("Confirmed", { exact: true })).toBeVisible();
  await expect(queue.getByRole("button", { name: /^(Confirm|Decline)$/ })).toHaveCount(0);
  expect(reads).toBe(2);
});

for (const [size, viewport] of Object.entries({ desktop: { width: 1280, height: 900 }, phone: { width: 390, height: 844 } })) test.describe(size, () => {
  test.use({ viewport });

  test("Artifacts opened after the chat shows a file saved before the line opened", async ({ page, request }) => {
    const { id: companyId, issuePrefix } = await company(request);
    const task = await call(request, "POST", `companies/${companyId}/issues`, { title: "Tile layout", status: "backlog" });
    const first = await call(request, "POST", `issues/${task.id}/comments`, { body: FIRST });
    const saved = gate();
    const line = await pageLine(page, () => saved.opened);
    line.muted = true;
    await page.addInitScript(() => localStorage.setItem("paperclip:panel-visible", "false"));

    // The same early list seeds both the name the chat uses and the id the panel uses.
    const early = page.waitForResponse(response => new URL(response.url()).pathname === `/api/issues/${task.identifier}/chat-bootstrap`);
    await page.goto(`/${issuePrefix}/issues/${task.identifier}`, { waitUntil: "commit" });
    expect(await (await early).json()).toMatchObject({ issue: { id: task.id }, attachments: [] });
    await expect(history(page).getByText(FIRST).first()).toBeVisible({ timeout: 60_000 });
    await attach(request, companyId, task.id, first.id);
    saved.open();
    await line.opened[0]!.opened;
    await expect(history(page).getByText("tiles.txt").first()).toBeVisible();

    await page.getByRole("button", { name: "Show properties", exact: true }).click();
    const panel = size === "phone" ? page.getByTestId("mobile-task-side-panel")
      : page.locator("aside").filter({ has: page.getByRole("button", { name: "Open a new tab" }) });
    await panel.getByRole("option", { name: "Artifacts", exact: true }).click();
    await expect(panel.getByText("tiles.txt", { exact: true }).first()).toBeVisible();
  });

  // No chat yet when the early answer is made; it is made, and written in, before the line is open.
  for (const comes of ["the line opens after it", "it arrives after the line opened", "it arrives after the line opened, before the page knows the agent"] as const) test(`a chat's first message; the early answer says there is no chat, and ${comes}`, async ({ page, request }) => {
    const { id: companyId, issuePrefix } = await company(request);
    const agent = await call(request, "POST", `companies/${companyId}/agents`, { name: "Gardener", adapterType: "process",
      adapterConfig: { command: "true", args: [] }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } } });
    const early = gate(), made = gate(), arrived = gate();
    const line = await pageLine(page, () => made.opened);
    await page.route(({ pathname }) => pathname.endsWith(`/chats/${agent.id}/bootstrap`), async route => {
      const response = await route.fetch();
      expect((await response.json()).chat).toBeNull();
      early.open();
      if (comes.startsWith("it arrives")) await line.opened[0]!.opened;
      await route.fulfill({ response });
      await (await route.request().response())?.finished();
      arrived.open();
    });
    if (comes.endsWith("knows the agent")) await page.route(({ pathname }) => pathname === `/api/companies/${companyId}/agents`, async route => {
      await arrived.opened;
      await frames(page);
      await route.continue();
    });

    await page.goto(`/${issuePrefix}/chats/${agent.id}`, { waitUntil: "commit" });
    await early.opened;
    const chat = await call(request, "POST", `companies/${companyId}/chats/${agent.id}`, {});
    await call(request, "POST", `issues/${chat.id}/comments`, { body: NEW, clientRequestId: randomUUID() });
    line.muted = true;
    made.open();

    await expect(history(page).getByText(NEW)).toHaveCount(1, { timeout: 60_000 });
  });

  // The early answer for a chat that was left is on its way. It is older than the message by the time the chat is opened again.
  test("message in a chat left while its early answer was late, and opened again as that answer arrives", async ({ page, request }) => {
    const { id: companyId, issuePrefix } = await company(request);
    const one = await newChat(request, companyId, "Gardener"), two = await newChat(request, companyId, "Mason");
    await one.say(FIRST);
    await two.say("The second chat.");
    const asked = gate(), release = gate(), arrived = gate(), told = gate();
    const line = await pageLine(page);
    line.heard = data => { if (CHANGES.message.said.test(data) && data.includes(two.chat.id)) told.open(); };
    let old = "";
    await page.clock.install();
    await page.route(url => /\/chat-bootstrap$/.test(url.pathname) && url.search.includes(two.chat.id), async route => {
      const response = await route.fetch();
      old ||= await response.text();
      asked.open();
      await release.opened;
      await route.fulfill({ response });
      await (await route.request().response())?.finished();
      arrived.open();
    });

    await page.goto(`/${issuePrefix}/chats/${one.agent.id}`);
    await expect(history(page).getByText(FIRST).first()).toBeVisible({ timeout: 60_000 });
    await line.opened[0]!.opened;
    // The second chat's page is there once it asks for something of its own.
    const there = page.waitForRequest(sent => sent.url().includes(`${two.chat.id}/pending-questions`));
    await go(page, "Mason");
    await Promise.all([asked.opened, there]);
    await go(page, "Gardener");
    await expect(history(page).getByText(FIRST).first()).toBeVisible();
    await two.say(NEW);
    await told.opened;
    // The page acts on such an event in a batch, a moment later. The clock of the page is moved past it.
    await page.clock.fastForward(1_000);
    await frames(page);
    line.muted = true;
    expect(CHANGES.message.has(old), "the answer for the second chat was too old").toBe(false);
    release.open();
    await arrived.opened;
    await frames(page);
    await go(page, "Mason");

    await expect(history(page).getByText("The second chat.").first()).toBeVisible();
    await expect(history(page).getByText(NEW)).toHaveCount(1);
  });

  // The list of chats loads each chat beforehand. A waiting turn that starts meanwhile must say which chat it is for.
  test("a waiting turn that starts while its chat is loaded beforehand shows that it runs", async ({ page, request }) => {
    const { id: companyId, issuePrefix } = await company(request);
    const one = await newChat(request, companyId, "Gardener"), two = await newChat(request, companyId, "Mason", ["sleep", "600"]);
    await call(request, "PATCH", `agents/${two.agent.id}`, { runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, maxConcurrentRuns: 1 } } });
    const task = await call(request, "POST", `companies/${companyId}/issues`, { title: "Tile the wall", assigneeAgentId: two.agent.id, status: "todo" });
    let busy = "";
    await expect.poll(async () => {
      busy = (await call(request, "GET", `issues/${task.id}/live-runs`)).find((run: { status: string }) => run.status === "running")?.id ?? "";
      return busy ? Boolean((await call(request, "GET", `heartbeat-runs/${busy}`)).processStartedAt) : false;
    }, { timeout: 30_000 }).toBe(true);
    await one.say(FIRST);
    await two.say("The second chat.");

    const asked = gate(), release = gate(), arrived = gate(), started = gate();
    const line = await pageLine(page);
    line.heard = data => { if (data.includes('"type":"heartbeat.run.status"') && data.includes('"status":"running"') && data.includes(two.agent.id)) started.open(); };
    let open = false, old = "";
    void line.opened[0]!.opened.then(() => { open = true; });
    // The list comes once the line is open, so what it loads beforehand is asked for after that.
    await page.route(({ pathname }) => pathname === `/api/companies/${companyId}/chats`, async route => {
      await line.opened[0]!.opened;
      await route.continue();
    });
    await page.route(url => /\/chat-bootstrap$/.test(url.pathname) && url.search.includes(two.chat.id), async route => {
      expect(open, "the chat is loaded beforehand with the line open").toBe(true);
      const response = await route.fetch();
      old = await response.text();
      asked.open();
      await release.opened;
      await route.fulfill({ response });
      await (await route.request().response())?.finished();
      arrived.open();
    });

    await page.goto(`/${issuePrefix}/chats/${one.agent.id}`);
    await expect(history(page).getByText(FIRST).first()).toBeVisible({ timeout: 60_000 });
    // The list of chats loads each of its chats beforehand.
    await page.getByRole("button", { name: size === "phone" ? "Browse chats" : "Show chat list" }).click();
    await asked.opened;
    expect(old, "the answer says that the turn waits").toContain('"status":"queued"');
    await call(request, "POST", `heartbeat-runs/${busy}/cancel`, {});
    await started.opened;
    await frames(page);
    release.open();
    await arrived.opened;
    if (size === "phone") await page.getByRole("option", { name: /^Mason/ }).click();
    else await go(page, "Mason");

    await expect(history(page).getByText("The second chat.").first()).toBeVisible();
    await expect(page.getByRole("button", { name: /^Stop/ }).first()).toBeVisible();
    await expect(page.getByText(/^Waiting: your agent is finishing/)).toHaveCount(0);
  });

  // The line drops and comes back while a read is under way: that read must still be repeated.
  for (const change of ["message", "file"] as const) test(`${change} saved while the line is down, during a read that the line had opened on`, async ({ page, request }) => {
    const { id: companyId, issuePrefix } = await company(request);
    const { agent, chat, say } = await newChat(request, companyId, "Gardener");
    const first = await say(FIRST);
    const down = gate();
    let under: Promise<void> = Promise.resolve();
    const line = await pageLine(page, n => (n === 1 ? under : down.opened));
    await page.route(isBootstrap, route => route.abort());
    const read = await holdFirst(page, chat.id, CHANGES[change].read);
    under = read.asked.opened; // The line first opens once the page's read is under way.

    await page.goto(`/${issuePrefix}/chats/${agent.id}`, { waitUntil: "commit" });
    await line.opened[0]!.opened;
    line.drop();
    await line.closed.opened;
    if (change === "message") await say(NEW);
    else await attach(request, companyId, chat.id, first.id);
    expect(has(change, read.old), "the held answer is older than the change").toBe(false);
    down.open();
    await line.opened[1]!.opened;
    read.release.open();

    await expect(history(page).getByText(FIRST).first()).toBeVisible({ timeout: 60_000 });
    if (change === "message") await expect(history(page).getByText(NEW)).toHaveCount(1);
    else await expect(history(page).getByText("tiles.txt").first()).toBeVisible();
  });

  test("question saved while the line is down, during a read that the page's poll ran into", async ({ page, request }) => {
    const { id: companyId, issuePrefix } = await company(request);
    const { agent, chat, say } = await newChat(request, companyId, "Gardener");
    await say(FIRST);
    const back = gate();
    const line = await pageLine(page, n => (n === 1 ? undefined : back.opened));
    await page.route(isBootstrap, route => route.abort());
    // The chat's own code, and so its reads, come once the line is open.
    await page.route(/\/assets\/issue-detail-.*\.js$/, async route => { await line.opened[0]!.opened; await route.continue(); });
    const read = await holdFirst(page, chat.id, /\/interactions$/);

    await page.goto(`/${issuePrefix}/chats/${agent.id}`, { waitUntil: "commit" });
    await Promise.all([read.asked.opened, line.opened[0]!.opened]);
    line.drop();
    await line.closed.opened;
    await call(request, "POST", `issues/${chat.id}/interactions`, QUESTION);
    expect(read.old.includes("Which side first?"), "the held answer is older than the question").toBe(false);
    // While the line is down the page reads what it shows every 15 seconds. The task read is how the test sees that it did.
    await page.waitForRequest(sent => sent.url().includes(`/issues/${chat.id}?view=core`), { timeout: 60_000 });
    back.open();
    await line.opened[1]!.opened;
    read.release.open();

    await expect(history(page).getByText(FIRST).first()).toBeVisible({ timeout: 60_000 });
    await expect(questionCard(page)).toBeVisible();
  });

  // The read that follows a change must not be handed the answer of an older request that is still open.
  for (const change of ["file", "run's end"] as const) test(`${change} while the read repeated at the line's opening is under way`, async ({ page, request, baseURL }) => {
    const { read, said } = CHANGES[change];
    const { id: companyId, issuePrefix } = await company(request);
    const { agent, chat, say, works, running, started } = await newChat(request, companyId, "Gardener", change === "run's end" ? ["sleep", "600"] : ["true"]);
    if (change === "run's end") await works();
    const first = await say(FIRST);
    if (change === "run's end") await started();
    const shown = gate(), told = gate();
    const line = await pageLine(page, () => shown.opened);
    let open = false;
    void line.opened[0]!.opened.then(() => { open = true; });
    const repeat = await holdFirst(page, chat.id, read, () => open);
    line.heard = data => { if (said.test(data) && data.includes(chat.id)) told.open(); };

    await page.goto(`/${issuePrefix}/chats/${agent.id}`);
    await expect(history(page).getByText(FIRST).first()).toBeVisible({ timeout: 60_000 });
    shown.open();
    await repeat.asked.opened;
    // The page has acted on the event once it reads the task again.
    const acted = told.opened.then(() => page.waitForRequest(sent => sent.url().includes(`/issues/${chat.id}?view=core`)));
    if (change === "file") await attach(request, companyId, chat.id, first.id);
    else await call(request, "POST", `heartbeat-runs/${(await running())[0].id}/cancel`, {});
    await acted;
    // The page may read more than once for one change, some reads a moment after others. A later change that it shows says
    // that those reads have gone out, or joined the one that is held. Then the line says nothing more.
    await call(request, "POST", `issues/${chat.id}/interactions`, QUESTION);
    await expect(questionCard(page)).toBeVisible();
    line.muted = true;
    expect(has(change, repeat.old), "the held answer is older than the change").toBe(false);
    repeat.release.open();

    if (change === "file") await expect(history(page).getByText("tiles.txt").first()).toBeVisible();
    else {
      await expect(history(page).getByText(/^Stopped/).first()).toBeVisible();
      await expect(page.getByRole("button", { name: /^Stop/ })).toHaveCount(0);
    }
  });

  // The same for what else the page reads again, whichever of the two is there first: the chat, or the line.
  // With the chat first, it doesn't read its running turns again.
  for (const [change, first] of [["plan", "chat"], ["plan", "line"], ["pause", "chat"], ["pause", "line"], ["run's start", "line"]] as const) test(`${change} while its read is under way; the ${first} was there first`, async ({ page, request }) => {
    const { id: companyId, issuePrefix } = await company(request);
    const { agent, chat, say, works } = await newChat(request, companyId, "Gardener", ["sleep", "600"]);
    const message = await say(FIRST);
    if (change === "run's start") await works();
    const shown = gate();
    const line = await pageLine(page, () => (first === "chat" ? shown.opened : undefined));
    let open = false;
    void line.opened[0]!.opened.then(() => { open = true; });
    if (first === "line") await page.route(/\/assets\/issue-detail-.*\.js$/, async route => { await line.opened[0]!.opened; await route.continue(); });
    const read = await holdFirst(page, chat.id, { plan: /\/documents\/plan$/, pause: /\/tree-control\/state$/, "run's start": /\/live-runs$/ }[change], () => open);

    await page.goto(`/${issuePrefix}/chats/${agent.id}`, { waitUntil: "commit" });
    // While its pause is not known, a chat can keep its history back.
    if (change !== "pause") await expect(history(page).getByText(FIRST).first()).toBeVisible({ timeout: 60_000 });
    else if (first === "chat") await expect(page.getByTestId("task-chat-composer-input").last()).toBeVisible({ timeout: 60_000 });
    shown.open();
    await read.asked.opened;
    if (change === "plan") await call(request, "PUT", `issues/${chat.id}/documents/plan`, { title: "The plan of tiles", format: "markdown", body: "# Tiles\n\nTwo rows." });
    if (change === "pause") await call(request, "POST", `issues/${chat.id}/tree-holds`, { mode: "pause", reason: "Wait for the tiles", releasePolicy: { strategy: "manual" } });
    if (change === "run's start") await say(NEW);
    // The page asks for its files after a later change. By then it has acted on this one.
    const acted = page.waitForRequest(sent => sent.url().includes(chat.id) && sent.url().endsWith("/attachments"));
    await attach(request, companyId, chat.id, message.id);
    await acted;
    expect(read.old).not.toMatch(/Two rows|"mode":"pause"|"status":"(queued|running)"/);
    read.release.open();

    await read.arrived.opened;
    if (change === "plan") await expect(history(page).getByText("Tiles.md").first()).toBeVisible();
    if (change === "pause") await expect(page.getByTestId("paused-composer-takeover")).toBeVisible();
    if (change === "run's start") await expect(page.getByRole("button", { name: /^Stop/ }).first()).toBeVisible();
  });

  for (const held of ["active-run", "live-runs", "both"] as const) test(`a stopped task stays stopped when an older answer (${held}) still says that it runs`, async ({ page, request }) => {
    const { id: companyId, issuePrefix } = await company(request);
    const { task, first, run } = await runningTask(request, companyId);

    // The early answer is there, then the line opens, then the task's page comes and reads its runs again.
    const early = gate(), release = gate();
    const line = await pageLine(page, () => early.opened);
    page.on("response", response => { if (isBootstrap(new URL(response.url()))) void response.finished().then(early.open); });
    await page.route(/\/assets\/issue-detail-.*\.js$/, async route => { await line.opened[0]!.opened; await route.continue(); });
    let stopping = false;
    const old: string[] = [], arrived: Promise<void>[] = [];
    await page.route(({ pathname }) => (pathname.includes(task.id) || pathname.includes(`/${task.identifier}/`)) && /\/(active-run|live-runs)$/.test(pathname), async route => {
      if (stopping || (held !== "both" && !route.request().url().endsWith(held))) return route.continue();
      const done = gate();
      arrived.push(done.opened);
      const response = await route.fetch();
      old.push(await response.text());
      await release.opened;
      await route.fulfill({ response });
      await (await route.request().response())?.finished();
      done.open();
    });
    const live = working(page), stop = page.getByRole("button", { name: /^Stop/ });
    await page.goto(`/${issuePrefix}/issues/${task.identifier}`, { waitUntil: "commit" });
    await expect(stop.first()).toBeVisible({ timeout: 60_000 });
    await expect(live.first()).toBeVisible();
    await attach(request, companyId, task.id, first.id);
    await expect(history(page).getByText("tiles.txt").first()).toBeVisible();

    stopping = true;
    await call(request, "POST", `heartbeat-runs/${run}/cancel`, {});
    await expect(history(page).getByText(/^Stopped/).first()).toBeVisible();
    await expect(live).toHaveCount(0);
    await expect(stop).toHaveCount(0);
    expect(old.some(answer => answer.includes('"status":"running"')), "an older answer still says that it runs").toBe(true);
    release.open();
    await Promise.all(arrived);
    await frames(page); // A later answer would hide the fault again.
    expect([await live.count(), await stop.count()], "Live, Stop").toEqual([0, 0]);
  });

  // The page's first answer is a request of its own. It fills the page before the task comes, or the task waits for it.
  for (const comes of ["before the task comes", "before the task comes, with the clock set back", "while the task waits for it"] as const) test(`a stopped task stays stopped when the page's first answer, ${comes}, still says that it runs`, async ({ page, request }) => {
    const { id: companyId, issuePrefix } = await company(request);
    const { task, run } = await runningTask(request, companyId);
    if (comes.endsWith("clock set back")) await page.clock.install();
    const early = gate(), told = gate(), release = gate(), arrived = gate(), code = gate(), checked = gate();
    const line = await pageLine(page, () => early.opened);
    line.heard = data => { if (/"status":"cancelled"/.test(data) && data.includes(run)) told.open(); };
    let old = "", fresh = 0;
    await page.route(({ pathname }) => pathname === `/api/issues/${task.identifier}/chat-bootstrap`, async route => {
      const response = await route.fetch();
      old = await response.text();
      early.open();
      await release.opened;
      await route.fulfill({ response });
      await (await route.request().response())?.finished();
      arrived.open();
    });
    await page.route(/\/assets\/issue-detail-.*\.js$/, async route => { await code.opened; await route.continue(); });
    // What the page reads afterwards would hide the fault again.
    await page.route(({ pathname }) => (pathname.includes(task.id) || pathname.includes(`/${task.identifier}/`)) && /\/(active-run|live-runs)$/.test(pathname), async route => {
      fresh += 1;
      await checked.opened;
      await route.continue();
    });

    await page.goto(`/${issuePrefix}/issues/${task.identifier}`, { waitUntil: "commit" });
    await line.opened[0]!.opened;
    if (comes.endsWith("clock set back")) await setClockBack(page);
    await call(request, "POST", `heartbeat-runs/${run}/cancel`, {});
    await told.opened;
    line.muted = true; // The server says it more than once, and the second time would hide the fault.
    expect(old, "the first answer still says that it runs").toContain('"status":"running"');
    if (comes === "while the task waits for it") {
      const there = page.waitForRequest(sent => sent.url().endsWith(`/${task.identifier}/tree-control/state`));
      code.open();
      await there;
      await frames(page);
      expect(fresh, "the task waits for the first answer").toBe(0);
    }
    release.open();
    await arrived.opened;
    code.open();

    const live = working(page), stop = page.getByRole("button", { name: /^Stop/ });
    const shown = async () => { await frames(page); return [await live.count(), await stop.count()]; };
    await expect(history(page).getByText(FIRST).first()).toBeVisible({ timeout: 60_000 });
    expect(await shown(), "Live, Stop").toEqual([0, 0]);
    await expect(history(page).getByText(/^Stopped/).first()).toBeVisible();
    expect(await shown(), "Live, Stop").toEqual([0, 0]);
    checked.open();
  });

  // The list of tasks has read the task beforehand, while its agent still worked.
  test("a stopped task stays stopped when it is opened from the list right after", async ({ page, request }) => {
    const { id: companyId, issuePrefix } = await company(request);
    const { task, run } = await runningTask(request, companyId);
    const told = gate(), checked = gate();
    const line = await pageLine(page);
    line.heard = data => { if (/"status":"cancelled"/.test(data) && data.includes(run)) told.open(); };
    const read = page.waitForResponse(async response => isBootstrap(new URL(response.url())) && (await response.text()).includes(run));
    await page.goto(`/${issuePrefix}/issues?view=all`);
    await Promise.all([read, line.opened[0]!.opened]);
    const row = page.getByRole("link", { name: `Open ${task.identifier}: Tile the wall`, exact: true });
    await expect(row).toBeVisible({ timeout: 60_000 });

    await call(request, "POST", `heartbeat-runs/${run}/cancel`, {});
    await told.opened;
    await frames(page);
    // What the page reads afterwards would hide the fault.
    await page.route(({ pathname }) => (pathname.includes(task.id) || pathname.includes(`/${task.identifier}/`)) && /\/(active-run|live-runs)$/.test(pathname), async route => {
      await checked.opened;
      await route.continue();
    });
    await row.click();
    const shown = async () => { await frames(page); return [await working(page).count(), await page.getByRole("button", { name: /^Stop/ }).count()]; };
    await expect(history(page).getByText(FIRST).first()).toBeVisible();
    expect(await shown(), "Live, Stop").toEqual([0, 0]);
    await expect(history(page).getByText(/^Stopped/).first()).toBeVisible();
    expect(await shown(), "Live, Stop").toEqual([0, 0]);
    checked.open();
  });

  // The browser's saved copy still has the run that ends. Another one starts before the list's first answer comes.
  test("a task that was stopped and started again shows that its agent works, opened from the list", async ({ page, request }) => {
    const { id: companyId, issuePrefix } = await company(request);
    const { task, run } = await runningTask(request, companyId);
    await page.goto(`/${issuePrefix}/issues/${task.identifier}`);
    await expect(working(page).first()).toBeVisible({ timeout: 60_000 });
    await expect.poll(() => page.evaluate(({ companyId, run }) => {
      const key = Object.keys(localStorage).find(key => key.startsWith("paperclip:query-cache:") && key.endsWith(`:${companyId}`));
      const queries: { queryKey: string[]; state: unknown }[] = key ? JSON.parse(localStorage.getItem(key)!).state.queries : [];
      return queries.some(query => query.queryKey[1] === "live-runs" && JSON.stringify(query.state).includes(run));
    }, { companyId, run }), "the saved copy has the run").toBe(true);
    await page.goto("about:blank");

    const told = gate(), asked = gate(), release = gate(), arrived = gate(), checked = gate();
    const line = await pageLine(page);
    line.heard = data => { if (/"status":"cancelled"/.test(data) && data.includes(run)) told.open(); };
    await page.route(url => isBootstrap(url) && /\/companies\//.test(url.pathname), async route => {
      asked.open();
      await release.opened;
      await route.continue();
      await (await route.request().response())?.finished();
      arrived.open();
    });
    await page.route(({ pathname }) => (pathname.includes(task.id) || pathname.includes(`/${task.identifier}/`)) && /\/(active-run|live-runs)$/.test(pathname), async route => {
      await checked.opened;
      await route.continue();
    });
    await page.goto(`/${issuePrefix}/issues?view=all`);
    const row = page.getByRole("link", { name: `Open ${task.identifier}: Tile the wall`, exact: true });
    await expect(row).toBeVisible({ timeout: 60_000 });
    await Promise.all([asked.opened, line.opened[0]!.opened]);

    await call(request, "POST", `heartbeat-runs/${run}/cancel`, {});
    await told.opened;
    await expect.poll(async () => (await call(request, "GET", `issues/${task.id}?view=core`)).executionRunId, { timeout: 30_000 }).toBeNull();
    await call(request, "POST", `issues/${task.id}/comments`, { body: NEW, resume: true, clientRequestId: randomUUID() });
    await expect.poll(async () => (await call(request, "GET", `issues/${task.id}/active-run`))?.status, { timeout: 30_000 }).toBe("running");
    release.open();
    await arrived.opened;
    await frames(page);

    await row.click();
    await expect(history(page).getByText(NEW).first()).toBeVisible();
    await expect(working(page).first()).toBeVisible();
    await expect(page.getByRole("button", { name: /^Stop/ }).first()).toBeVisible();
    checked.open();
  });

  // The server drops events and says to start over, to a person who has just left a chat.
  test("message in a chat read a moment ago, when the server says to start over", async ({ page, request }) => {
    const { id: companyId, issuePrefix } = await company(request);
    const one = await newChat(request, companyId, "Gardener"), two = await newChat(request, companyId, "Mason");
    await one.say(FIRST);
    await two.say("The second chat.");
    const task = await call(request, "POST", `companies/${companyId}/issues`, { title: "Too much to tell", status: "backlog" });
    const resynced = gate(), again = gate();
    const line = await pageLine(page);
    line.heard = data => {
      if (data.includes('"type":"live.resync"')) resynced.open();
      else if (data.includes('"type":"live.subscribed"') && line.said.some(said => said.includes('"type":"live.resync"'))) again.open();
    };
    await page.goto(`/${issuePrefix}/chats/${two.agent.id}`);
    await expect(history(page).getByText("The second chat.").first()).toBeVisible({ timeout: 60_000 });
    await line.opened[0]!.opened;
    await go(page, "Gardener");
    await expect(history(page).getByText(FIRST).first()).toBeVisible();
    line.muted = true;
    await two.say(NEW);
    // From about 30 seconds after its read, the page reads a chat anew by itself; the case then passes without the repair.
    // One event too large to deliver makes the real server give up and say so.
    await call(request, "PATCH", `issues/${task.id}`, { description: "\u74e6".repeat(400_000) });
    await Promise.all([resynced.opened, again.opened]);
    await go(page, "Mason");

    await expect(history(page).getByText("The second chat.").first()).toBeVisible();
    await expect(history(page).getByText(NEW)).toHaveCount(1);
  });
});
