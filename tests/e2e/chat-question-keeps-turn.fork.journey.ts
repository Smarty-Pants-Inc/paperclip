import { createServer, type Server } from "node:http";
import { expect, test, type APIRequestContext, type Page } from "@playwright/test";
import { json } from "./agent-chat.shared";

// Fork journey. A person writes ONE, and while the agent works TWO, THREE and FOUR. The agent then asks them a question with a card. The question must
// not cut its reply off: the same turn answers the four messages, once. The person's choice on the card is answered in a turn of its own, once,
// whether they choose while that turn still works or during the reply to a later message. Every message stands above its answer, also after a reload.
// Real server, real Runner, real browser; only the model and Pi's driver are scripted (fixtures/chat-question-keeps-turn-codex.mjs). That provider asks
// this file what it can't know from the protocol (see the lookup below), so it needs no access of its own.
// Run: pnpm exec playwright test --config tests/e2e/playwright-chat-question-keeps-turn.config.ts
const NAMES = ["ONE", "TWO", "THREE", "FOUR", "FIVE"] as const;
const DEVICES = { desktop: { width: 1280, height: 900 }, phone: { width: 390, height: 844 } };
const CASES = {
  "while the turn that asked still works": { one: "ONE: where do the beans go? QUESTION-ANSWERED-IN-THE-TURN", replies: ["Answer for ONE and TWO and THREE and FOUR.", "Answer for CARD."] },
  "during the reply to a later message": { one: "ONE: where do the beans go?", replies: ["Answer for ONE and TWO and THREE and FOUR.", "Answer for FIVE.", "Answer for CARD."] },
};

let company: { id: string; issuePrefix: string };
let originalSettings: Record<string, unknown> = {};
let board: APIRequestContext;
let lookupServer: Server;
/** The one chat that is being driven, and its agent. */
let chatId = "", agentId = "";
let cardAnswered = Promise.withResolvers<void>();

interface Comment { id: string; body: string; authorAgentId: string | null; createdAt: string }
const list = <T,>(value: unknown): T[] => (Array.isArray(value) ? value : (value as { items?: T[] }).items ?? []) as T[];
const comments = async () => list<Comment>(await json(await board.get(`/api/issues/${chatId}/comments`))).sort((left, right) => left.createdAt.localeCompare(right.createdAt));
const cards = async () => list<{ id: string; status: string }>(await json(await board.get(`/api/issues/${chatId}/interactions`)));
const replies = async () => (await comments()).filter((comment) => comment.authorAgentId && comment.body.startsWith("Answer for")).map((comment) => comment.body);
interface Run { id: string; status: string; contextSnapshot?: { issueId?: string; wakeCommentId?: string; wakeCommentIds?: string[] } }
const runs = async () => list<Run>(await json(await board.get(`/api/companies/${company.id}/heartbeat-runs?agentId=${agentId}&limit=50`)));
const nameOf = (body: string) => NAMES.find((name) => body.startsWith(`${name}:`));

/** What the scripted provider asks for. */
async function lookup(path: string, text: string): Promise<unknown> {
  if (path === "/card-answered") { await cardAnswered.promise; return {}; }
  if (path === "/message") {
    const found = (await comments()).findLast((comment) => !comment.authorAgentId && text.includes(comment.body));
    return found ? { id: found.id, name: nameOf(found.body) } : {};
  }
  const context = (await runs()).find((run) => run.status === "running")?.contextSnapshot ?? {};
  const ids = context.wakeCommentIds?.length ? context.wakeCommentIds : context.wakeCommentId ? [context.wakeCommentId] : [];
  return { names: (await comments()).filter((comment) => ids.includes(comment.id)).map((comment) => nameOf(comment.body)) };
}

test.beforeAll(async ({ playwright }, info) => {
  board = await playwright.request.newContext({ baseURL: info.project.use.baseURL! });
  originalSettings = await json(await board.get("/api/instance/settings/experimental"));
  await json(await board.patch("/api/instance/settings/experimental", { data: { enableAgentChat: true, enableClassicTaskInterface: false, enableNativeRunner: true } }));
  company = await json(await board.post("/api/companies", { data: { name: `Question in a reply ${Date.now()}` } }));
  lookupServer = createServer((incoming, outgoing) => {
    const url = new URL(incoming.url ?? "/", "http://127.0.0.1");
    void lookup(url.pathname, url.searchParams.get("text") ?? "").catch(() => ({})).then((found) => { outgoing.setHeader("content-type", "application/json"); outgoing.end(JSON.stringify(found)); });
  });
  await new Promise<void>((done) => lookupServer.listen(Number(process.env.PAPERCLIP_CHAT_QUESTION_LOOKUP_PORT), "127.0.0.1", done));
});

test.afterAll(async () => {
  lookupServer.closeAllConnections();
  await new Promise<void>((done) => lookupServer.close(() => done()));
  await board.patch("/api/instance/settings/experimental", { data: { enableAgentChat: originalSettings.enableAgentChat,
    enableClassicTaskInterface: originalSettings.enableClassicTaskInterface, enableNativeRunner: originalSettings.enableNativeRunner } });
  await board.dispose();
});

async function send(page: Page, text: string) {
  const editor = page.getByRole("textbox", { name: "editable markdown" }).last();
  await editor.fill(text);
  await editor.press("Enter");
  await expect.poll(async () => (await comments()).some((comment) => comment.body === text), { timeout: 30_000 }).toBe(true);
}

/** The person takes Blue on the card. On a phone, or beside a running reply, the card can stand folded in the chat. */
async function chooseBlue(page: Page) {
  const blue = page.getByRole("radio", { name: /Blue/ }).or(page.getByRole("button", { name: /^Blue/ })).first();
  const folded = page.getByText("Answer here").last().or(page.getByTestId("task-chat-unanswered-question").last()).first();
  await expect(blue.or(folded).first()).toBeVisible({ timeout: 30_000 });
  if (!(await blue.isVisible())) await folded.click();
  await blue.click();
  await page.getByRole("button", { name: "Submit answers" }).last().click();
  await expect.poll(async () => (await cards()).map((card) => card.status), { timeout: 30_000 }).toEqual(["answered"]);
  cardAnswered.resolve();
}

/** The chat as it reads from top to bottom: the person's messages by name, and the agent's answers. */
const chatOrder = (page: Page) => page.getByTestId("task-chat-history-content").evaluate((history) => {
  const walker = document.createTreeWalker(history, NodeFilter.SHOW_TEXT), seen: string[] = [];
  for (let node = walker.nextNode(); node; node = walker.nextNode()) {
    const text = (node.textContent ?? "").trim();
    if (node.parentElement?.getClientRects().length && /^(ONE|TWO|THREE|FOUR|FIVE):|^Answer for /.test(text)) seen.push(text.replace(/^([A-Z]+):.*/s, "$1"));
  }
  return seen;
});

for (const [device, viewport] of Object.entries(DEVICES)) {
  for (const [when, expected] of Object.entries(CASES)) {
    test(`a question doesn't cut the reply off, and the person answers it ${when} (${device})`, async ({ browser }, info) => {
      const context = await browser.newContext({ ...info.project.use, viewport, hasTouch: device === "phone", isMobile: device === "phone" });
      const page = await context.newPage();
      try {
        cardAnswered = Promise.withResolvers<void>();
        const agent = await json(await board.post(`/api/companies/${company.id}/agents`, { data: { name: `Chat agent ${device} ${when.length}`, role: "engineer", adapterType: "paperclip_runner",
          adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } } }));
        agentId = agent.id;
        chatId = (await json(await board.post(`/api/companies/${company.id}/chats/${agent.id}`, { data: {} }))).id;
        await page.goto(`/${company.issuePrefix}/chats/${agent.id}`);
        await send(page, expected.one);
        // The turn works once its first words are in the run's events.
        await expect.poll(async () => { const run = (await runs()).find((entry) => entry.status === "running");
          return run ? JSON.stringify(await json(await board.get(`/api/heartbeat-runs/${run.id}/events`))).includes("Working on it.") : false; }, { timeout: 90_000 }).toBe(true);
        for (const text of ["TWO: and the peas?", "THREE: and the leeks?", "FOUR: and when do I water?"]) await send(page, text);
        await expect.poll(async () => (await cards()).length, { timeout: 60_000 }).toBe(1);
        if (expected.replies.length === 3) {
          await expect.poll(replies, { timeout: 60_000, message: "The turn that asked goes on and answers what it was asked" }).toEqual(expected.replies.slice(0, 1));
          await send(page, "FIVE: and the gate?");
          await expect.poll(async () => (await runs()).some((run) => run.status === "running"), { timeout: 60_000 }).toBe(true);
        }
        await chooseBlue(page);
        // Every message and the choice are answered, each once, and then nothing is running or waiting.
        await expect.poll(replies, { timeout: 90_000 }).toEqual(expected.replies);
        await expect.poll(async () => (await runs()).filter((run) => ["queued", "running", "scheduled_retry"].includes(run.status)).length, { timeout: 60_000 }).toBe(0);
        expect(await replies()).toEqual(expected.replies);
        await expect(page.getByTestId("task-chat-queued-messages")).toHaveCount(0);
        const inOrder = ["ONE", "TWO", "THREE", "FOUR", expected.replies[0], ...(expected.replies.length === 3 ? ["FIVE", expected.replies[1]] : []), "Answer for CARD."];
        await expect.poll(() => chatOrder(page), { timeout: 30_000 }).toEqual(inOrder);
        await page.reload();
        await expect.poll(() => chatOrder(page), { timeout: 30_000 }).toEqual(inOrder);
      } finally {
        cardAnswered.resolve();
        await context.close();
      }
    });
  }
}
