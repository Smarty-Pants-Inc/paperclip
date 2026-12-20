import { expect, test, type Page } from "@playwright/test";
import { idle, setup, send } from "./agent-chat.shared";

test.use({ trace: "retain-on-failure", serviceWorkers: "block" });
test.setTimeout(180_000);

type Timing = { page: string; navigation: string; outcome: string; newestMs: number };
type TimingWindow = Window & { chatOpen: { read(): Promise<Timing[]>; clear(): Promise<void> } };

const read = (page: Page) => page.evaluate(() => (window as unknown as TimingWindow).chatOpen.read());
const complete = async (page: Page, navigation: string) =>
  (await read(page)).filter((row) => row.page === "chat" && row.navigation === navigation && row.outcome === "complete").length;

// The page times its own chat and task opens in this browser's timing store.
// The profile page lists what that store holds and can clear it, and sends nothing.
test("the profile page lists this browser's open times and clears them", async ({ page, request }) => {
  const f = await setup(request);
  const sent: string[] = [];
  page.on("request", (req) => {
    const body = req.postData();
    if (body) sent.push(`${req.method()} ${new URL(req.url()).pathname} ${body}`);
  });
  const reply = page.getByText("Reply generation 0: Open times first message");
  try {
    await page.goto(f.route);
    await expect(page.getByTestId("task-chat-composer-input")).toBeVisible({ timeout: 30_000 });
    await send(page, "Open times first message");
    await idle(request, f.chatPath);
    await expect(reply).toBeVisible({ timeout: 30_000 });

    // A refresh, then the chat as a new page. Each is timed once it is quiet.
    await page.reload();
    await expect(reply).toBeVisible({ timeout: 30_000 });
    await expect.poll(() => complete(page, "reload"), { timeout: 40_000 }).toBe(1);
    const directBefore = await complete(page, "direct");
    await page.goto(f.route);
    await expect(reply).toBeVisible({ timeout: 30_000 });
    await expect.poll(() => complete(page, "direct"), { timeout: 40_000 }).toBe(directBefore + 1);
    const stored = await read(page);

    // The profile page lists the same opens, newest first, with a median per kind.
    await page.goto(`/${f.company.issuePrefix}/company/settings/instance/profile`);
    const section = page.getByTestId("open-times");
    await expect(section.getByRole("heading", { name: "Open times on this browser" })).toBeVisible({ timeout: 30_000 });
    const rows = section.getByTestId("open-time-row");
    await expect(rows).toHaveCount(Math.min(stored.length, 20));
    await expect(rows.first()).toContainText(/Chat\s*New page\s*Complete\s*\d+\.\d\d/);
    await expect(rows.nth(1)).toContainText(/Chat\s*Refresh\s*Complete\s*\d+\.\d\d/);
    await expect(section.getByTestId("open-times-median").filter({ hasText: "Chat, refresh: newest message" }))
      .toContainText(/newest message \d+\.\d\d s \(median of 1\)/);
    await expect(section.getByTestId("open-times-median").filter({ hasText: "Chat, new page: newest message" }))
      .toBeVisible();

    // Clear empties this browser's store, across a reload.
    await section.getByRole("button", { name: "Clear" }).click();
    await expect(section.getByText("No opens timed on this browser yet.")).toBeVisible();
    await page.reload();
    await expect(page.getByTestId("open-times").getByText("No opens timed on this browser yet.")).toBeVisible({ timeout: 30_000 });
    expect(await read(page)).toEqual([]);

    // Nothing timed left this browser.
    expect(sent.filter((line) => /newestMs|editableMs|open-timings/.test(line))).toEqual([]);
  } finally {
    await f.restore();
  }
});
