import { createServer, type Server } from "node:http";
import { expect, test, type APIRequestContext, type Page } from "@playwright/test";
import { json } from "./agent-chat.shared";

// Fork journey. A person asks their agent for a project and a task. The agent makes each inside a script of its own. Each card stands right below the
// script that made it: while the agent works, once it has answered, after a reload, and after a long conversation, read back from the top.
// Real server, real Runner, real browser; only the model is scripted (fixtures/creation-cards-codex.mjs), and it makes both with the real tools.
// Run: pnpm exec playwright test --config tests/e2e/playwright-creation-cards-keep-their-place.config.ts
const DEVICES = { desktop: { width: 1280, height: 900 }, phone: { width: 390, height: 844 } };
/** More short messages than the chat's list of its newest activity holds. */
const LATER_MESSAGES = 25;

let company: { id: string; issuePrefix: string };
let originalSettings: Record<string, unknown> = {};
let board: APIRequestContext;
let journey: Server;
let chatId = "";
/** Ends each script only once the open page shows the card it made, as a script that goes on working does. */
let cardDrawn = async (_tool: string) => {};
let made = Promise.withResolvers<void>(), goOn = Promise.withResolvers<void>();

interface Comment { id: string; body: string; authorAgentId: string | null; createdAt: string }
const list = <T,>(value: unknown): T[] => (Array.isArray(value) ? value : (value as { items?: T[] }).items ?? []) as T[];
const comments = async () => list<Comment>(await json(await board.get(`/api/issues/${chatId}/comments?limit=200`))).sort((left, right) => left.createdAt.localeCompare(right.createdAt));
const replies = async () => (await comments()).filter((comment) => comment.authorAgentId).length;

test.beforeAll(async ({ playwright }, info) => {
  board = await playwright.request.newContext({ baseURL: info.project.use.baseURL! });
  originalSettings = await json(await board.get("/api/instance/settings/experimental"));
  await json(await board.patch("/api/instance/settings/experimental", { data: { enableAgentChat: true, enableClassicTaskInterface: false, enableNativeRunner: true } }));
  company = await json(await board.post("/api/companies", { data: { name: `Creation cards ${Date.now()}` } }));
  journey = createServer((incoming, outgoing) => void (async () => {
    if (incoming.url === "/made") { made.resolve(); await goOn.promise; }
    if (incoming.url?.startsWith("/inside?tool=")) await cardDrawn(incoming.url.split("=")[1]!).catch(() => {});
    outgoing.end(incoming.url === "/newest" ? (await comments()).findLast((comment) => !comment.authorAgentId)?.body : "");
  })());
  await new Promise<void>((done) => journey.listen(Number(process.env.PAPERCLIP_CREATION_CARDS_PORT), "127.0.0.1", done));
});

test.afterAll(async () => {
  journey.closeAllConnections();
  await new Promise<void>((done) => journey.close(() => done()));
  await board.patch("/api/instance/settings/experimental", { data: { enableAgentChat: originalSettings.enableAgentChat,
    enableClassicTaskInterface: originalSettings.enableClassicTaskInterface, enableNativeRunner: originalSettings.enableNativeRunner } });
  await board.dispose();
});

async function send(page: Page, text: string) {
  const editor = page.getByRole("textbox", { name: "editable markdown" }).last();
  await editor.fill(text);
  await page.getByTestId("task-chat-composer-send").last().click();
  await expect.poll(async () => (await comments()).some((comment) => comment.body === text), { timeout: 30_000 }).toBe(true);
}

/** The chat from top to bottom: the person's request, the agent's words, one line for each group of work, and the two cards. */
const chatOrder = (page: Page) => page.getByTestId("task-chat-history-content").evaluate((history) => {
  const walker = document.createTreeWalker(history, NodeFilter.SHOW_ELEMENT | NodeFilter.SHOW_TEXT), seen: string[] = [];
  for (let node = walker.nextNode(); node; node = walker.nextNode()) {
    const element = node instanceof HTMLElement ? node : node.parentElement;
    if (!element?.getClientRects().length) continue;
    const text = (node.textContent ?? "").replace(/\s+/g, " ").trim();
    if (node !== element) {
      if (text.startsWith("MAKE ")) seen.push("MAKE");
    } else if (element.matches("p") && /^(I make both|Both are made|The project and the task)/.test(text)) seen.push(text);
    else if (element.matches("article[aria-label^='Project created']")) seen.push("PROJECT CARD");
    else if (element.matches("a[href*='/issues/']") && text.includes("Water ")) seen.push("TASK CARD");
    else if (element.matches("[data-completed-summary]")) seen.push(`work: ${element.innerText.replace(/\s+/g, " ").trim()}`);
  }
  return seen;
});

for (const [device, viewport] of Object.entries(DEVICES)) {
  test(`the cards for a new project and a new task keep their place (${device})`, async ({ browser }, info) => {
    const context = await browser.newContext({ ...info.project.use, viewport, hasTouch: device === "phone", isMobile: device === "phone" });
    const page = await context.newPage();
    const seen: Record<string, string[]> = {};
    const look = async (moment: string) => {
      seen[moment] = await chatOrder(page);
      console.log(`${device}, ${moment}: ${JSON.stringify(seen[moment])}`);
      await page.screenshot({ path: info.outputPath(`${moment}.png`) });
    };
    try {
      made = Promise.withResolvers<void>(); goOn = Promise.withResolvers<void>();
      const agent = await json(await board.post(`/api/companies/${company.id}/agents`, { data: { name: `Gardener ${device}`, role: "engineer", adapterType: "paperclip_runner",
        adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } } }));
      chatId = (await json(await board.post(`/api/companies/${company.id}/chats/${agent.id}`, { data: {} }))).id;
      await page.goto(`/${company.issuePrefix}/chats/${agent.id}`);
      const project = page.getByRole("article", { name: `Project created: Garden ${device}` });
      cardDrawn = (tool) => expect(tool === "create_project" ? project : page.getByRole("link", { name: new RegExp(`Water ${device}`) }).first()).toBeVisible({ timeout: 30_000 });
      await send(page, `MAKE ${device}: a project and a task, please.`);
      await made.promise;
      await expect(project).toBeVisible({ timeout: 60_000 });
      await expect(page.getByText("Both are made.")).toBeVisible({ timeout: 30_000 });
      await look("while the agent works");

      goOn.resolve();
      await expect.poll(replies, { timeout: 60_000 }).toBe(1);
      await expect.poll(async () => list(await json(await board.get(`/api/issues/${chatId}/live-runs`))).length, { timeout: 60_000 }).toBe(0);
      await expect(page.getByTestId("task-chat-current-activity")).toHaveCount(0);
      await look("after the answer");

      await page.reload();
      await expect(project).toBeVisible({ timeout: 30_000 });
      await expect(page.getByText("Both are made.")).toBeVisible({ timeout: 30_000 });
      await look("after a reload");

      for (let index = 1; index <= LATER_MESSAGES; index += 1) {
        await send(page, `Short message ${index}`);
        await expect.poll(replies, { timeout: 60_000, intervals: [100, 250] }).toBe(index + 1);
      }
      await page.reload();
      await expect(page.getByText(`Short message ${LATER_MESSAGES}`, { exact: true })).toBeVisible({ timeout: 30_000 });
      const first = page.getByText(`MAKE ${device}: a project and a task, please.`);
      const box = (await page.getByTestId("task-chat-scroller").boundingBox())!;
      await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2);
      await expect(async () => {
        await page.mouse.wheel(0, -2_000);
        await expect(first).toBeInViewport({ timeout: 1_000 });
      }).toPass({ timeout: 60_000 });
      await expect(page.getByText("Both are made.")).toBeVisible({ timeout: 30_000 });
      await look("in a long chat, read from the top");

      const moments = Object.keys(seen);
      expect(seen[moments[0]!]!.filter((row) => row.endsWith("CARD")), "both cards stand there, each after work of its own").toEqual(["PROJECT CARD", "TASK CARD"]);
      for (const moment of moments) expect.soft(seen[moment], moment).toEqual(
        ["MAKE", "I make both now.", expect.stringMatching(/^work: /), "PROJECT CARD", expect.stringMatching(/^work: /), "TASK CARD", "Both are made.", ...(moment === moments[0] ? [] : ["The project and the task are ready."])]);
      for (const moment of moments.slice(1)) expect.soft(seen[moment]!.slice(0, seen[moments[0]!]!.length), `${moment}: as while the agent worked`).toEqual(seen[moments[0]!]);
    } finally {
      goOn.resolve();
      await context.close();
    }
  });
}
