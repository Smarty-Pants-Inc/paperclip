import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test, type APIRequestContext, type Browser, type Page, type TestInfo } from "@playwright/test";
import { idle, json, send, setup } from "./agent-chat.shared";

test.setTimeout(150_000);

const stopped = "Please cancel.", typed = "Keep it.";
const SCREENS = {
  computer: { viewport: { width: 1440, height: 900 } },
  phone: { viewport: { width: 390, height: 844 }, isMobile: true, hasTouch: true },
} as const;

type Fixture = Awaited<ReturnType<typeof setup>>;
const box = (page: Page) => page.getByTestId("task-chat-composer-input").last().locator('[contenteditable="true"],textarea').first();
const inThread = (page: Page, text: string) => page.getByTestId("task-chat-scroller").getByText(text, { exact: true });
const notRead = (page: Page) => page.getByTestId("task-chat-not-read");
const newScreen = (browser: Browser, info: TestInfo, screen: keyof typeof SCREENS) =>
  browser.newContext({ baseURL: info.project.use.baseURL, ...SCREENS[screen] });

async function type(page: Page, text: string) {
  await box(page).click();
  await page.keyboard.type(text);
}

/** The box saves a draft shortly after the last key. */
const draftSaved = (page: Page, text: string) => expect.poll(() => page.evaluate(value => [sessionStorage, localStorage].some(store =>
  Object.keys(store).some(key => store.getItem(key) === value)), text)).toBe(true);

/** The agent's next start stays in line while somebody else holds the agent's row, as when its files are being changed. */
async function holdStart(agentId: string) {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const sql = createRequire(path.resolve("packages/db/package.json"))("postgres")(config.database.connectionString, { max: 1 });
  const held = Promise.withResolvers<void>(), free = Promise.withResolvers<void>();
  const transaction = sql.begin(async (tx: any) => {
    await tx`select id from agents where id = ${agentId} for no key update`;
    held.resolve();
    await free.promise;
  }).finally(() => sql.end());
  await Promise.race([held.promise, transaction]);
  return async () => { free.resolve(); await transaction; };
}

/** The person writes, and presses Stop before the agent has the message: its text goes back to this screen's box. */
async function sendAndStop(page: Page, below = "") {
  await send(page, stopped);
  await expect(page.getByText(stopped, { exact: true }).first()).toBeVisible();
  if (below) await type(page, below);
  await page.getByRole("button", { name: /^Stop/ }).first().click();
  await expect(box(page)).toContainText(stopped, { timeout: 30_000 });
}

async function savedMessages(request: APIRequestContext, issueId: string) {
  const comments = await json(await request.get(`/api/issues/${issueId}/comments?order=asc`));
  return comments.filter((comment: any) => comment.authorUserId && !comment.deletedAt).map((comment: any) => comment.body as string);
}

/** The words stand alone in the box and go out alone. The stopped message stays in the thread, marked as not read. */
async function wordsGoOutAlone(page: Page, request: APIRequestContext, issueId: string) {
  await expect(notRead(page)).toBeVisible({ timeout: 30_000 });
  await expect(inThread(page, stopped)).toHaveCount(1);
  await expect(box(page)).toHaveText(typed);
  await page.getByTestId("task-chat-composer-send").last().click();
  await expect.poll(async () => (await savedMessages(request, issueId)).filter(body => body.includes(typed)), { timeout: 30_000 }).toEqual([typed]);
  await expect(box(page)).toHaveText("");
  await expect(inThread(page, typed)).toBeVisible();
  await expect(notRead(page)).toBeVisible();
  await expect(inThread(page, stopped)).toHaveCount(1);
}

// Somebody has the same chat or task open in two tabs. They have begun to write in the first one. In the second one they
// send a message and press Stop before the agent has it, so that box takes the text back. Then the first tab loads again.
for (const [kind, screen] of [["chat", "computer"], ["chat", "phone"], ["task", "computer"]] as const) {
  test(`words typed in one tab of a ${kind} stay alone when a message is stopped in another tab, on a ${screen}`, async ({ browser, request }, info) => {
    const f: Fixture = await setup(request);
    // In the backlog, so that nothing starts before the person writes.
    const task = kind === "task" && await json(await request.post(`/api/companies/${f.company.id}/issues`,
      { data: { title: "Plan the meeting", status: "backlog", assigneeAgentId: f.agent.id } }));
    await expect.poll(async () => (await json(await request.get(`/api/agents/${f.agent.id}`))).lifecycleState, { timeout: 60_000 }).toBe("ready");
    const issueId = task ? task.id : (await json(await request.post(f.chatPath))).id;
    const route = task ? `/${f.company.issuePrefix}/issues/${task.identifier}` : f.route;
    const release = await holdStart(f.agent.id);
    const context = await newScreen(browser, info, screen);
    try {
      const first = await context.newPage(), second = await context.newPage();
      for (const page of [first, second]) {
        await page.goto(route);
        await expect(box(page)).toHaveText("", { timeout: 30_000 });
      }
      // The Stop reaches the first tab while its box is still empty: that box takes nothing.
      await sendAndStop(second);
      await expect(notRead(first)).toBeVisible({ timeout: 30_000 });
      await type(first, typed);
      await expect(box(first)).toHaveText(typed);
      await draftSaved(first, typed);
      await second.close();

      await first.reload();
      await wordsGoOutAlone(first, request, issueId);

      // With nothing of their own in the box, the text comes back to it, as after every reload in this browser.
      await first.reload();
      await expect(box(first)).toHaveText(stopped, { timeout: 30_000 });
      // A task opens with its newest run only, so there the thread doesn't know of the older Stop.
      if (!task) await expect(inThread(first, stopped)).toHaveCount(0);
    } finally {
      await release();
      await context.close();
      await f.restore();
    }
  });
}

// The read of a chat's runs takes longer than the chat waits for it, so the chat opens without it and the person writes.
// Only that read says that a message was stopped meanwhile, in another tab or on another device.
for (const [where, screen] of [["in another tab", "computer"], ["in another tab", "phone"], ["on another device", "computer"]] as const) {
  test(`words typed before a slow read of the runs stay alone when a message was stopped ${where}, on a ${screen}`, async ({ browser, request }, info) => {
    const f = await setup(request);
    const context = await newScreen(browser, info, screen);
    const other = where === "in another tab" ? context : await newScreen(browser, info, "phone");
    let release = async () => {};
    const answer = Promise.withResolvers<void>();
    try {
      const page = await context.newPage();
      await page.goto(f.route);
      await send(page, "Plan the meeting.");
      const chat = await idle(request, f.chatPath);
      release = await holdStart(f.agent.id);

      // This tab hears nothing of the runs yet: neither the read nor the live line.
      let held = 0;
      await page.route(/\/api\/issues\/[^/]+\/(runs|live-runs|active-run|chat-bootstrap)(\?|$)/, async route => {
        held += 1;
        await answer.promise;
        await route.continue().catch(() => {});
      });
      await page.routeWebSocket("**/events/ws*", async socket => {
        await answer.promise;
        socket.connectToServer();
      });
      await page.reload({ waitUntil: "commit" });
      const opened = Date.now();
      await expect.poll(() => held, { timeout: 30_000 }).toBeGreaterThan(0);
      await expect(box(page)).toBeVisible({ timeout: 30_000 });
      await type(page, typed);

      const second = await other.newPage();
      await second.goto(f.route);
      await sendAndStop(second);
      await second.close();
      await expect.poll(() => Date.now() - opened, { timeout: 20_000 }).toBeGreaterThan(16_000);
      answer.resolve();

      await wordsGoOutAlone(page, request, chat.id);
    } finally {
      answer.resolve();
      await release();
      if (other !== context) await other.close();
      await context.close();
      await f.restore();
    }
  });
}

test("a Stop on this screen puts its message above the words typed here, and a reload keeps both", async ({ page, request }) => {
  const f = await setup(request);
  await expect.poll(async () => (await json(await request.get(`/api/agents/${f.agent.id}`))).lifecycleState, { timeout: 60_000 }).toBe("ready");
  await json(await request.post(f.chatPath));
  const release = await holdStart(f.agent.id);
  try {
    await page.goto(f.route);
    await sendAndStop(page, typed);
    const both = new RegExp(`^${stopped}\\s*${typed}$`);
    await expect(box(page)).toHaveText(both);
    await draftSaved(page, `${stopped}\n\n${typed}`);
    await page.reload();
    await expect(box(page)).toHaveText(both, { timeout: 30_000 });
    await expect(inThread(page, stopped)).toHaveCount(0);
  } finally {
    await release();
    await f.restore();
  }
});
