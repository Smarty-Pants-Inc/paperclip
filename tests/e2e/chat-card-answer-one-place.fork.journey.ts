import { expect, test, type APIRequestContext, type Page } from "@playwright/test";
import { createLocalAgentJwt } from "../../server/src/agent-auth-jwt";
import { json, send, setup } from "./agent-chat.shared";

test.setTimeout(150_000);

// Ours. A person answers a card while a reply runs. The answer waits for the agent's next turn, and the chat shows it once, as
// their answer. It must not stand a second time above the message box, as a waiting message.
const sizes = [["desktop", { width: 1280, height: 852 }], ["phone", { width: 393, height: 852 }]] as const;
// A row is a waiting entry with buttons. The one sentence that says an answer is saved has none and may stand above the box.
const ROW = '[data-testid^="task-chat-queued-message-"]:has(button)';
const SAVED = /has your answer and goes on with it as soon as this reply is finished\.|answer is saved for .+ next turn\./;
const HELD_REPLY = "Provider is streaming and ready to stop.";

/** Every row that stands above the message box in any frame of the page, on this load and on every reload. */
async function watchRows(page: Page) {
  const rows: string[] = [];
  await page.exposeFunction("sawRow", (text: string) => { if (!rows.includes(text)) rows.push(text); });
  const look = (selector: string) => {
    const frame = () => {
      for (const row of document.querySelectorAll<HTMLElement>(selector)) (window as any).sawRow(row.innerText);
      requestAnimationFrame(frame);
    };
    requestAnimationFrame(frame);
  };
  await page.addInitScript(look, ROW);
  await page.evaluate(look, ROW);
  return rows;
}

async function ask(request: APIRequestContext, chatId: string, title: string, options: string[], headers?: Record<string, string>) {
  return json(await request.post(`/api/issues/${chatId}/interactions`, { headers, data: {
    kind: "ask_user_questions", title, continuationPolicy: "wake_assignee",
    payload: { version: 1, questionSet: { schema: "paperclip.question_set.v1", questions: [{
      id: "choice", prompt: `${title}?`, required: true, answerMode: "single_select",
      options: options.map(label => ({ id: label.toLowerCase(), label })),
    }] } },
  } }));
}

async function answerInComposer(page: Page, option: string) {
  const card = page.getByTestId("task-chat-composer-takeover");
  await card.getByText(option).click({ timeout: 20_000 });
  await card.getByRole("button", { name: /submit|send|answer/i }).last().click();
}

const queueOf = async (request: APIRequestContext, chatId: string) => json(await request.get(`/api/issues/${chatId}/queued-comments`));

for (const [size, viewport] of sizes) {
  test(`the answer to a card has one place in the chat while it waits for the agent (${size})`, async ({ page, request }, info) => {
    await page.setViewportSize(viewport);
    const f = await setup(request);
    try {
      await page.goto(f.route);
      await send(page, { action: "delayed" });
      const log = page.getByTestId("task-chat-scroller");
      await expect(log.getByText("Turn started before feature disable.")).toBeVisible({ timeout: 60_000 });
      const chat = await json(await request.get(f.chatPath));
      await ask(request, chat.id, "Lunch", ["Soup", "Salad"]);
      const rows = await watchRows(page);
      await answerInComposer(page, "Soup");
      await expect.poll(async () => (await queueOf(request, chat.id)).entries[0]?.source?.kind, { timeout: 15_000 }).toBe("interaction");
      await expect(log.getByText("Answered questions")).toHaveCount(1);
      // While the reply runs, one sentence says that the agent has the answer.
      await expect(page.getByTestId("task-chat-composer-stack").getByText(SAVED)).toHaveCount(1);
      await page.screenshot({ path: info.outputPath("waiting.png") });
      const reply = log.getByText(/Reply generation \d+: Clarification received\./);
      await expect(reply).toBeVisible({ timeout: 90_000 });
      await expect.poll(async () => (await queueOf(request, chat.id)).entries.length, { timeout: 30_000 }).toBe(0);
      // The agent got the answer once, and the text meant for it never stands in the chat.
      await expect(reply).toHaveCount(1);
      await expect(log.getByText("Answered questions")).toHaveCount(1);
      await expect(log.getByText("interactionId")).toHaveCount(0);
      expect(rows, "rows above the message box").toEqual([]);
    } finally {
      await f.restore();
    }
  });

  test(`a waiting card answer keeps its one place after a Stop and after a reload (${size})`, async ({ page, request }, info) => {
    await page.setViewportSize(viewport);
    const f = await setup(request);
    try {
      await page.goto(f.route);
      await send(page, { action: "hold" });
      const log = page.getByTestId("task-chat-scroller");
      await expect(log.getByText(HELD_REPLY)).toBeVisible({ timeout: 60_000 });
      const chat = await json(await request.get(f.chatPath));
      await ask(request, chat.id, "Lunch", ["Soup", "Salad"]);
      const rows = await watchRows(page);
      await answerInComposer(page, "Soup");
      await expect.poll(async () => (await queueOf(request, chat.id)).entries[0]?.source?.kind, { timeout: 15_000 }).toBe("interaction");
      const onceInChat = async () => {
        await expect(log.getByText("Answered questions")).toHaveCount(1);
        await expect(log.getByText("interactionId")).toHaveCount(0);
      };
      await onceInChat();
      await page.reload();
      await onceInChat();

      await page.getByRole("button", { name: /^stop/i }).last().click();
      await expect.poll(async () => (await json(await request.get(`/api/companies/${f.company.id}/live-runs`))).length, { timeout: 60_000 }).toBe(0);
      await expect.poll(async () => (await queueOf(request, chat.id)).executionWait?.message, { timeout: 30_000 }).toBeTruthy();
      // The strip still says that the answer waits. Seeing that sentence also shows that the strip has read the queue.
      const wait: string = (await queueOf(request, chat.id)).executionWait.message;
      const above = page.getByTestId("task-chat-composer-stack");
      const said = above.getByText(wait).or(above.getByText(SAVED)).first();
      await expect(said).toBeVisible({ timeout: 30_000 });
      await onceInChat();
      await expect(page.locator(ROW)).toHaveCount(0);
      await page.screenshot({ path: info.outputPath("stopped.png") });
      await page.reload();
      await expect(said).toBeVisible({ timeout: 30_000 });
      await onceInChat();
      await expect(page.locator(ROW)).toHaveCount(0);
      await page.screenshot({ path: info.outputPath("stopped-reloaded.png") });
      expect((await queueOf(request, chat.id)).entries.map((entry: any) => entry.source?.kind)).toEqual(["interaction"]);
      expect(rows, "rows above the message box").toEqual([]);
    } finally {
      await f.restore();
    }
  });

  // A one-button card hangs under its message and leaves no answer bubble, so its waiting answer keeps the row.
  test(`a card answer with no bubble of its own keeps its row (${size})`, async ({ page, request }, info) => {
    await page.setViewportSize(viewport);
    const f = await setup(request);
    try {
      await page.goto(f.route);
      await send(page, { action: "hold" });
      const log = page.getByTestId("task-chat-scroller");
      await expect(log.getByText(HELD_REPLY)).toBeVisible({ timeout: 60_000 });
      const chat = await json(await request.get(f.chatPath));
      const [run] = await json(await request.get(`/api/companies/${f.company.id}/live-runs`));
      const asAgent = { Authorization: `Bearer ${createLocalAgentJwt(f.agent.id, f.company.id, "process", run.id)}`, "X-Paperclip-Run-Id": run.id };
      const card = await ask(request, chat.id, "Lunch is ready", ["Seen"], asAgent);
      await log.getByRole("button", { name: "Seen: Lunch is ready" }).click({ timeout: 20_000 });
      const row = page.getByTestId(`task-chat-queued-message-${card.id}`);
      await expect(row).toBeVisible({ timeout: 30_000 });
      await expect(log.getByText("Answered questions")).toHaveCount(0);
      await page.screenshot({ path: info.outputPath("no-bubble.png") });
      await page.reload();
      await expect(row).toBeVisible({ timeout: 30_000 });
    } finally {
      await f.restore();
    }
  });
}
