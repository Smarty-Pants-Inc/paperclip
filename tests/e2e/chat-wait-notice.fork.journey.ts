import { expect, test, type Page } from "@playwright/test";
import { json, send, setup } from "./agent-chat.shared";

// Ours. A turn that ends on its cards alone leaves one line in the chat: "Waiting for you: ... Answer here." The line stands
// while one of the turn's cards waits, and goes with the last of them, however the person closes it, without a reload.
test.setTimeout(120_000);

const question = (title: string, prompt: string, options: string[], required = true) => ({ kind: "ask_user_questions", title, payload: { version: 1,
  questions: [{ id: "choice", prompt, selectionMode: "single", required, options: options.map(label => ({ id: label.toLowerCase(), label })) }] } });
const season = question("Planting season", "Which season should I use?", ["Spring", "Winter"]);
const soil = question("Soil type", "Which soil should I use?", ["Loam", "Clay"]);
const optional = question("Planting season", "Which season should I use?", ["Spring", "Winter"], false);
const plan = { kind: "request_confirmation", title: "Planting plan", payload: { version: 1, prompt: "Plant the roses tomorrow?", acceptLabel: "Approve", rejectLabel: "Decline" } };

const button = (page: Page, name: string) => page.getByRole("button", { name, exact: true }).last();
/** Opens the card by its row in the chat, whichever card is open now, dismisses it and waits until the page has closed it. */
const dismiss = (title: string, prompt: string) => async (page: Page) => {
  await button(page, `Answer question: ${prompt}`).click();
  await button(page, `Dismiss ${title}`).click();
  await expect(button(page, `Dismiss ${title}`)).toHaveCount(0);
};

const CASES: { name: string; cards: object[]; line: string; close: ((page: Page) => Promise<void>)[] }[] = [
  { name: "an answer", cards: [season], line: "Waiting for you: a question in this chat.", close: [async page => {
    await page.getByText("Spring", { exact: true }).last().click();
    await button(page, "Submit answers").click();
  }] },
  { name: "a skipped question", cards: [optional], line: "Waiting for you: a question in this chat.", close: [page => button(page, "Skip").click()] },
  { name: "a declined confirmation", cards: [plan], line: "Waiting for you: a confirmation in this chat.", close: [async page => {
    await button(page, "Decline").click();
    await expect(page.getByPlaceholder("Add a short note")).toBeVisible(); // Declining offers a note first.
    await button(page, "Decline").click();
  }] },
  { name: "the second of two dismissed questions", cards: [season, soil], line: "Waiting for you: 2 questions in this chat.",
    close: [dismiss("Planting season", "Which season should I use?"), dismiss("Soil type", "Which soil should I use?")] },
];

for (const { layout, viewport } of [{ layout: "desktop", viewport: { width: 1360, height: 900 } }, { layout: "phone", viewport: { width: 390, height: 844 } }]) {
  for (const { name, cards, line, close } of CASES) test(`${layout}: the line that a chat waits for you goes with ${name}`, async ({ page, request }, info) => {
    const f = await setup(request);
    try {
      await page.setViewportSize(viewport);
      await page.goto(f.route);
      await send(page, { action: "cards", cards });
      const notice = page.getByTestId("task-chat-system-notice").filter({ hasText: line });
      const look = async (step: string) => info.attach(step, { body: await page.screenshot(), contentType: "image/png" });
      const chat = async () => json(await request.get(f.chatPath));
      const waiting = async () => (await json(await request.get(`/api/issues/${(await chat()).id}/interactions`)) as { status: string; dismissedAt: string | null }[])
        .filter(card => card.status === "pending" && !card.dismissedAt).length;
      await expect(notice).toBeVisible({ timeout: 45_000 });
      await look("waiting");
      for (const [index, act] of close.entries()) {
        await expect(notice).toBeVisible();
        await act(page);
        await expect.poll(waiting, { timeout: 20_000 }).toBe(cards.length - index - 1);
        if (index < close.length - 1) await look("one still waits");
      }
      await expect(notice).toHaveCount(0, { timeout: 20_000 });
      await look("closed");
      await page.reload();
      // The chat is back on the page before the line's absence means anything.
      await expect(page.getByText(/^fixture:/).first()).toBeVisible({ timeout: 45_000 });
      await expect(notice).toHaveCount(0);
      await look("reloaded");
      const saved = await json(await request.get(`/api/issues/${(await chat()).id}/comments`)) as { body: string }[];
      expect(saved.filter(comment => comment.body.startsWith(line)), "the line stays in the chat's record").toHaveLength(1);
    } finally { await f.restore(); }
  });
}
