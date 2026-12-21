import { readFileSync, rmSync, writeFileSync } from "node:fs";
import path from "node:path";
import { expect, test, type Page } from "@playwright/test";
import { json } from "./agent-chat.shared";

// Fork spec. Messages a person sends in a row while the agent's reply works are drawn where they will go, and stay there:
//   A. one message sent while the reply is starting stays in the feed until "Sent into this reply" (never in the tray);
//   B. a second message sent while the first steered one is unanswered goes straight to its queue row (never in the feed first);
//   C. two messages sent while the reply cannot take a steer yet: the first stays in the feed, the second goes to its queue row.
// Unchanged: one message during a live reply stays in the feed. Real server, real Runner, real browser; only the model is
// scripted (tests/e2e/fixtures/steer-placement-codex.mjs). Every painted frame of the page is recorded, so a message that is
// drawn in one place and then moved to another fails the spec.
// Run: pnpm exec playwright test --config tests/e2e/playwright-steer-placement.config.ts
const controlDir = process.env.PAPERCLIP_STEER_PLACEMENT_DIR!;
const holdStart = path.join(controlDir, "hold-start");
const providerLog = path.join(controlDir, "provider.log");

interface Drawn { feed: boolean; tray: boolean; words: string }
let originalSettings: Record<string, unknown> = {};

test.beforeAll(async ({ playwright }, info) => {
  const request = await playwright.request.newContext({ baseURL: info.project.use.baseURL! });
  originalSettings = await json(await request.get("/api/instance/settings/experimental"));
  await json(await request.fetch("/api/instance/settings/experimental", {
    method: "PATCH", data: { enableAgentChat: true, enableClassicTaskInterface: false, enableNativeRunner: true },
  }));
  await request.dispose();
});

test.afterAll(async ({ playwright }, info) => {
  rmSync(holdStart, { force: true });
  const request = await playwright.request.newContext({ baseURL: info.project.use.baseURL! });
  await request.fetch("/api/instance/settings/experimental", {
    method: "PATCH", data: { enableAgentChat: originalSettings.enableAgentChat, enableClassicTaskInterface: originalSettings.enableClassicTaskInterface,
      enableNativeRunner: originalSettings.enableNativeRunner },
  });
  await request.dispose();
});

/** A new company and agent, the chat's page open, and a recorder of where each text is drawn on every painted frame. */
async function openChat(page: Page, texts: Record<string, string>, chatDelivery?: "interrupt") {
  const request = page.request;
  const company = await json(await request.post("/api/companies", { data: { name: `Steer placement ${Date.now()}` } }));
  const agent = await json(await request.post(`/api/companies/${company.id}/agents`, { data: {
    name: "Alpha", role: "engineer", adapterType: "paperclip_runner",
    adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, ...(chatDelivery ? { chatDelivery } : {}) } },
  } }));
  await page.addInitScript((watched) => {
    const frames: Array<Record<string, { feed: boolean; tray: boolean; words: string }>> = [];
    (window as unknown as { __frames: typeof frames }).__frames = frames;
    let last = "";
    const where = (text: string) => {
      const tray = document.querySelector('[data-testid="task-chat-queued-messages"]');
      const thread = document.querySelector('[data-testid="task-chat-history-content"]') ?? document.querySelector('[data-testid="task-chat-thread"]');
      const row = tray ? [...tray.querySelectorAll('[data-testid^="task-chat-queued-message-"]')].find((el) => el.textContent?.includes(text)) : undefined;
      let feed = false;
      if (thread) {
        const walker = document.createTreeWalker(thread, NodeFilter.SHOW_TEXT);
        for (let node = walker.nextNode(); node && !feed; node = walker.nextNode()) {
          feed = Boolean(node.textContent?.includes(text)) && !tray?.contains(node) && !node.parentElement?.closest('[contenteditable="true"]');
        }
      }
      return { feed, tray: Boolean(row), words: (row?.textContent ?? "").replace(text, "") };
    };
    const tick = () => {
      const now = Object.fromEntries(Object.entries(watched).map(([name, text]) => [name, where(text)]));
      const key = JSON.stringify(now);
      if (key !== last) { frames.push(now); last = key; }
      requestAnimationFrame(tick);
    };
    requestAnimationFrame(tick);
  }, texts);
  await page.goto(`/${company.issuePrefix}/chats/${agent.id}`);
  const editor = page.getByRole("textbox", { name: "editable markdown" }).last();
  await editor.waitFor();
  // A new agent checks its provider first ("Alpha is verifying"): work sent before that waits for it.
  await expect.poll(providerDid("hello probe answered"), { timeout: 60_000 }).toBe(true);
  return { company, agent, editor };
}

async function send(page: Page, editor: ReturnType<Page["getByRole"]>, text: string) {
  await editor.click();
  await editor.fill(text);
  await page.keyboard.press("Enter");
}

/** A queue read the page makes (GET) whose answer holds: the server's word on the queue has reached the page. */
const queueRead = (page: Page, holds: (queue: { entries?: Array<{ comment?: { body?: string } }>; sendWouldSteer?: boolean }) => boolean) =>
  page.waitForResponse(async (response) =>
    /\/api\/issues\/[^/]+\/queued-comments(\?|$)/.test(response.url()) && response.request().method() === "GET" &&
    holds(await response.json().catch(() => ({}))));
const queueListing = (page: Page, text: string) => queueRead(page, (queue) => (queue.entries ?? []).some((entry) => entry.comment?.body === text));

const providerDid = (what: string) => () => {
  try { return readFileSync(providerLog, "utf8").includes(what); } catch { return false; }
};

async function drawn(page: Page, name: string): Promise<Drawn[]> {
  const frames = await page.evaluate(() => (window as unknown as { __frames: Array<Record<string, Drawn>> }).__frames);
  return frames.map((frame) => frame[name]!).filter((state) => state.feed || state.tray);
}

/** Never drawn in the feed and then in the tray; a message in the tray never reads "Sending into this reply" before a hold. */
function expectNeverMoved(states: Drawn[], name: string) {
  const firstFeed = states.findIndex((state) => state.feed && !state.tray);
  const movedToTray = firstFeed >= 0 && states.slice(firstFeed).some((state) => state.tray && !state.feed);
  expect(movedToTray, `${name} was drawn in the feed and then moved to the tray`).toBe(false);
}

/** The held reply never ends by itself: cancel it, so the next journey starts with no live run. */
async function stopRun(page: Page, companyId: string, agentId: string) {
  const chat = await json(await page.request.get(`/api/companies/${companyId}/chats/${agentId}`));
  const runs = await json(await page.request.get(`/api/issues/${chat.id}/live-runs`));
  for (const run of runs) await page.request.post(`/api/heartbeat-runs/${run.id}/cancel`, { data: {} });
}

test("A and C: while the reply is starting, the first message stays in the feed and the second goes to its queue row", async ({ page }) => {
  const [first, second, third] = ["Please start on the launch checklist.", "Also, compare what you do daily with the plan.", "And one more thing: keep the summary short."];
  writeFileSync(providerLog, "");
  rmSync(holdStart, { force: true });
  const { company, agent, editor } = await openChat(page, { M1: first, M2: second, M3: third });
  // From here the provider answers its session start only when this file is gone: the run is live, its session is not up.
  writeFileSync(holdStart, "");
  await send(page, editor, first);
  await expect.poll(providerDid("thread/start held"), { timeout: 60_000 }).toBe(true);
  await expect(page.getByRole("button", { name: "Stop", exact: true }).first()).toBeVisible();

  const secondListed = queueListing(page, second);
  await send(page, editor, second);
  await secondListed;
  const thirdListed = queueListing(page, third);
  await send(page, editor, third);
  await thirdListed;
  // The reply's session starts; the first message is steered, and the third then waits alone for its own turn.
  const onlyThird = queueRead(page, (queue) => queue.entries?.length === 1 && queue.entries[0]?.comment?.body === third);
  rmSync(holdStart, { force: true });
  await onlyThird;
  await expect(page.locator('[data-testid="task-chat-queued-messages"]')).toContainText("Queued for next run");

  const m2 = await drawn(page, "M2");
  const m3 = await drawn(page, "M3");
  expect(m2[0]?.feed, "A: the first message is drawn in the feed from the start").toBe(true);
  expect(m2.some((state) => state.tray), "A: the first message is never drawn in the tray").toBe(false);
  expect(m3.some((state) => state.feed), "C: the second message is never drawn in the feed").toBe(false);
  expect(m3.some((state) => /Sending into this reply/.test(state.words)), "C: no row reads \"Sending into this reply\" for a message the server holds").toBe(false);
  expect(m3.at(-1)?.words).toContain("Queued for next run");
  for (const name of ["M1", "M2", "M3"]) expectNeverMoved(await drawn(page, name), name);
  await stopRun(page, company.id, agent.id);
});

test("B: while the live reply holds a steered message, the next message goes straight to its queue row", async ({ page }) => {
  const [first, second, third] = ["Please start on the launch checklist.", "Also, compare what you do daily with the plan.", "And one more thing: keep the summary short."];
  writeFileSync(providerLog, "");
  rmSync(holdStart, { force: true });
  const { company, agent, editor } = await openChat(page, { M1: first, M2: second, M3: third });
  await send(page, editor, first);
  await expect.poll(providerDid("turn/start held"), { timeout: 60_000 }).toBe(true);
  await expect(page.getByText("Working through the launch checklist now.")).toBeVisible();
  // The composer offers Steer once the page knows the live reply takes it (the menu shows with text to send).
  await editor.click();
  await editor.fill(second);
  await page.getByTestId("task-chat-composer-send-menu").click();
  await expect(page.getByTestId("task-chat-send-mode-steer")).toBeVisible();
  await page.keyboard.press("Escape");
  await editor.click();
  // The first steer is taken, and the queue is read again: nothing waits, and a Send now would not steer (the reply holds it).
  const steerTaken = queueRead(page, (queue) => queue.entries?.length === 0 && queue.sendWouldSteer === false);
  await page.keyboard.press("Enter");
  // Unchanged: one message during a live reply stays in the feed, through to "Sent into this reply".
  await expect(page.getByText("Sent into this reply")).toBeVisible({ timeout: 30_000 });
  await steerTaken;
  // The menu and the plain Send agree: the server says a Send would not steer, so Steer is not offered.
  await editor.click();
  await editor.fill(third);
  await page.getByTestId("task-chat-composer-send-menu").click();
  await expect(page.getByTestId("task-chat-send-mode-queue")).toBeVisible();
  await expect(page.getByTestId("task-chat-send-mode-steer")).toHaveCount(0);
  await page.keyboard.press("Escape");
  await editor.click();
  const thirdListed = queueListing(page, third);
  await page.keyboard.press("Enter");
  await thirdListed;
  await expect(page.locator('[data-testid="task-chat-queued-messages"]')).toContainText("Queued for next run");

  const m2 = await drawn(page, "M2");
  const m3 = await drawn(page, "M3");
  expect(m2[0]?.feed && !m2.some((state) => state.tray), "the message during a live reply stays in the feed").toBe(true);
  expect(m3.some((state) => state.feed), "B: the second message is never drawn in the feed").toBe(false);
  expect(m3.some((state) => /Sending into this reply/.test(state.words)), "B: its row never reads \"Sending into this reply\"").toBe(false);
  for (const name of ["M1", "M2", "M3"]) expectNeverMoved(await drawn(page, name), name);
  await stopRun(page, company.id, agent.id);
});

test("D: with a saved Interrupt default, the second message of a plain Send in a row still goes straight to its queue row", async ({ page }) => {
  const [first, second, third] = ["Please start on the launch checklist.", "Also, compare what you do daily with the plan.", "And one more thing: keep the summary short."];
  writeFileSync(providerLog, "");
  rmSync(holdStart, { force: true });
  const { company, agent, editor } = await openChat(page, { M1: first, M2: second, M3: third }, "interrupt");
  await send(page, editor, first);
  await expect.poll(providerDid("turn/start held"), { timeout: 60_000 }).toBe(true);
  await expect(page.getByText("Working through the launch checklist now.")).toBeVisible();
  const steerTaken = queueRead(page, (queue) => queue.entries?.length === 0 && queue.sendWouldSteer === false);
  await send(page, editor, second);
  await expect(page.getByText("Sent into this reply")).toBeVisible({ timeout: 30_000 });
  await steerTaken;
  const thirdListed = queueListing(page, third);
  await send(page, editor, third);
  await thirdListed;
  await expect(page.locator('[data-testid="task-chat-queued-messages"]')).toContainText("Queued for next run");

  const m2 = await drawn(page, "M2");
  const m3 = await drawn(page, "M3");
  expect(m2[0]?.feed && !m2.some((state) => state.tray), "the message during a live reply stays in the feed").toBe(true);
  expect(m3.some((state) => state.feed), "D: the second message is never drawn in the feed").toBe(false);
  expect(m3.some((state) => /Sending into this reply/.test(state.words)), "D: its row never reads \"Sending into this reply\"").toBe(false);
  for (const name of ["M1", "M2", "M3"]) expectNeverMoved(await drawn(page, name), name);
  await stopRun(page, company.id, agent.id);
});

test("a Queue pick during a live reply goes to the tray and stays there", async ({ page }) => {
  const [first, second] = ["Please start on the launch checklist.", "Later, summarise it for the team."];
  writeFileSync(providerLog, "");
  rmSync(holdStart, { force: true });
  const { company, agent, editor } = await openChat(page, { M1: first, M2: second });
  await send(page, editor, first);
  await expect.poll(providerDid("turn/start held"), { timeout: 60_000 }).toBe(true);
  await expect(page.getByText("Working through the launch checklist now.")).toBeVisible();
  await editor.click();
  await editor.fill(second);
  await page.getByTestId("task-chat-composer-send-menu").click();
  await page.getByTestId("task-chat-send-mode-queue").click();
  const tray = page.locator('[data-testid="task-chat-queued-messages"]');
  await expect(tray).toContainText(second);
  const m2 = await drawn(page, "M2");
  expect(m2.some((state) => state.feed), "a Queue pick is never drawn in the feed").toBe(false);
  expect(m2.at(-1)?.tray).toBe(true);
  await stopRun(page, company.id, agent.id);
});
