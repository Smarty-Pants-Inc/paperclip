import { randomUUID } from "node:crypto";
import { expect, test, type APIRequestContext, type Page } from "@playwright/test";
import { idle, json, setup } from "./agent-chat.shared";

test.setTimeout(180_000);

type Fixture = Awaited<ReturnType<typeof setup>>;

/** The person writes and the agent's own run answers, through the API, one exchange after another. */
async function exchange(request: APIRequestContext, f: Fixture, chatId: string, from: number, to: number) {
  for (let index = from; index <= to; index += 1) {
    await json(await request.post(`/api/issues/${chatId}/comments`, { data: { body: `Update ${index} please`, clientRequestId: randomUUID() } }));
    await idle(request, f.chatPath, index);
  }
}

type Opening = { olderBuilt: boolean; inView: boolean[] };

/**
 * Follows the row with `newest` from the first frame that shows it. An intersection observer reports each change of
 * whether a rendered frame has the row inside the clipped thread, after the scroller has set its position.
 */
async function watchOpening(page: Page, newest: string, oldest: string) {
  await page.addInitScript(([newestText, oldestText]) => {
    const row = (text: string) => Array.from(document.querySelectorAll('[data-testid="task-chat-scroller"] p')).find(node => node.textContent === text);
    const sample = () => {
      const shown = row(newestText!);
      if (!shown?.checkVisibility({ visibilityProperty: true, opacityProperty: true })) return void requestAnimationFrame(sample);
      const opening: Opening = { olderBuilt: row(oldestText!) !== undefined, inView: [] };
      (window as unknown as { opening?: Opening }).opening = opening;
      new IntersectionObserver(entries => opening.inView.push(...entries.map(entry => entry.isIntersecting))).observe(shown);
    };
    requestAnimationFrame(sample);
  }, [newest, oldest]);
}

const opening = (page: Page) => page.evaluate(() => (window as unknown as { opening?: Opening }).opening);

// A refresh and a new tab are both document loads of the chat's own address.
test("a refreshed chat shows its newest message before it builds the older ones, and keeps it in view", async ({ page, request }) => {
  const f = await setup(request);
  try {
    await page.goto(f.route);
    const chat = await json(await request.post(f.chatPath, { data: {} }));
    await exchange(request, f, chat.id, 1, 9);
    const replies = (await json(await request.get(`/api/issues/${chat.id}/comments?order=asc`))) as Array<{ body: string; authorAgentId: string | null }>;
    const newest = replies.filter(reply => reply.authorAgentId).at(-1)!.body;
    const older = page.getByTestId("task-chat-scroller").getByText("Update 1 please", { exact: true });
    await expect(older).toBeAttached();

    await watchOpening(page, newest, "Update 1 please");
    await page.reload();
    await expect(older).toBeAttached();
    await expect.poll(async () => (await opening(page))?.inView.length ?? 0).toBeGreaterThan(0);
    // Let the frames after the older messages were added report as well.
    await page.evaluate(() => new Promise<void>(done => requestAnimationFrame(() => requestAnimationFrame(() => setTimeout(done)))));
    expect(await opening(page)).toEqual({ olderBuilt: false, inView: [true] });
  } finally { await f.restore(); }
});

test("a chat that was shown whole keeps the row a person reads while new messages make it long", async ({ page, request }) => {
  const f = await setup(request);
  try {
    const chat = await json(await request.post(f.chatPath, { data: {} }));
    await exchange(request, f, chat.id, 1, 2);
    await page.goto(f.route);
    const first = page.getByTestId("task-chat-scroller").getByText("Update 1 please", { exact: true });
    await expect(first).toBeInViewport();
    await first.evaluate(node => {
      getSelection()!.selectAllChildren(node);
      const reading = { removed: false };
      Object.assign(window, { reading });
      new MutationObserver(() => { if (!node.isConnected) reading.removed = true; }).observe(document.body, { childList: true, subtree: true });
    });

    await exchange(request, f, chat.id, 3, 9);
    const last = (await json(await request.get(`/api/issues/${chat.id}/comments?order=asc`)) as Array<{ body: string; authorAgentId: string | null }>).filter(reply => reply.authorAgentId).at(-1)!.body;
    await expect(page.getByTestId("task-chat-scroller").getByText(last, { exact: true })).toBeAttached();
    expect(await page.evaluate(() => ({
      removed: (window as unknown as { reading: { removed: boolean } }).reading.removed, selected: getSelection()!.toString().trim(),
    }))).toEqual({ removed: false, selected: "Update 1 please" });
  } finally { await f.restore(); }
});
