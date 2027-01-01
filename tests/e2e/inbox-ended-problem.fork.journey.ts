import { expect, test } from "@playwright/test";
import { json } from "./agent-chat.shared";

// A problem that solves itself while the person looks at their Inbox keeps its card, greyed, until they leave the page. It
// used to vanish under their eyes. A card they close themselves leaves at once, as before.
for (const width of [1280, 393]) test(`a problem that ends by itself keeps its place in the open Inbox, greyed, until the page is left (${width}px)`, async ({ page, request }, info) => {
  await page.setViewportSize({ width, height: 852 });
  const company = await json(await request.post("/api/companies", { data: { name: "Ended problems" } }));
  const preferences = await json(await request.get("/api/workspace-preferences/me"));
  await page.route("**/api/workspace-preferences/me", route => route.fulfill({ json: { ...preferences, coordinatorWorkspaceEnabled: true } }));
  const titles = ["Send the offer", "Book the room", "Order the cake"];
  const tasks: { id: string }[] = [];
  for (const title of titles) {
    const task = await json(await request.post(`/api/companies/${company.id}/issues`, { data: { title, status: "todo" } }));
    await json(await request.patch(`/api/issues/${task.id}`, { data: { status: "blocked", unblockDescriptor: { owner: "board", action: "Choose who does it." } } }));
    tasks.push(task);
  }
  await page.goto(`/${company.issuePrefix}/decisions`);
  const card = (title: string) => page.locator("[data-attention-card]").filter({ hasText: title });
  for (const title of titles) await expect(card(title)).toBeVisible({ timeout: 30_000 });
  // With no other task in the way, each card says what the person has to do, and not that nobody is on it.
  for (const title of titles) {
    await expect(card(title)).toContainText("Choose who does it.");
    await expect(card(title)).not.toContainText("No one is working on it");
  }
  await expect(page.locator("[data-needs-you-summary]")).toHaveText("3 problems");
  // The newest card stands first, so the first task's card is the last one.
  const below = await card(titles[0]!).boundingBox();

  // Watch every frame: the card must never be missing in between.
  await page.evaluate(title => {
    (window as any).__missing = 0;
    const look = () => {
      if (![...document.querySelectorAll("[data-attention-card]")].some(node => node.textContent?.includes(title))) (window as any).__missing += 1;
      requestAnimationFrame(look);
    };
    requestAnimationFrame(look);
  }, titles[1]!);
  // The person has just clicked it when it ends. No key may act on another card after that.
  await card(titles[1]!).locator("h2").click({ position: { x: 2, y: 2 } });
  const selected = page.locator('[data-keyboard-selected="true"]');
  await expect(selected).toHaveCount(1);
  await json(await request.patch(`/api/issues/${tasks[1]!.id}`, { data: { status: "todo" } }));
  const ended = card(titles[1]!);
  await expect(ended).toContainText("No longer stuck. Nothing for you to do.", { timeout: 30_000 });
  await expect(ended).toHaveAttribute("data-attention-ended", "true");
  // Nothing untrue and nothing to press is left on it, also not for the keyboard.
  await expect(ended.getByRole("button")).toHaveCount(0);
  await expect(ended.getByRole("link")).toHaveCount(0);
  await expect(ended.getByText("Blocked", { exact: true })).toBeHidden();
  await expect(page.locator("[data-needs-you-summary]")).toHaveText("2 problems");
  expect(Math.abs((await card(titles[0]!).boundingBox())!.y - below!.y)).toBeLessThanOrEqual(1);
  await page.screenshot({ path: info.outputPath("ended.png"), fullPage: true });

  // "y" archives the selected card. A card that ended while selected, or is clicked after that, hands the key to no other.
  const archives: string[] = [];
  page.on("request", sent => { if (sent.method() !== "GET" && /attention/.test(sent.url())) archives.push(`${sent.method()} ${new URL(sent.url()).pathname}`); });
  await expect(selected).toHaveCount(0);
  await page.keyboard.press("y");
  await ended.locator("h2").click({ position: { x: 2, y: 2 } });
  await expect(selected).toHaveCount(0);
  await page.keyboard.press("y");
  await page.waitForTimeout(1_000);
  expect(archives, "what the key archived").toEqual([]);
  for (const title of [titles[0]!, titles[2]!]) await expect(card(title)).toBeVisible();

  // Stuck again: the live card is back in its place, once.
  await json(await request.patch(`/api/issues/${tasks[1]!.id}`, { data: { status: "blocked", unblockDescriptor: { owner: "board", action: "Choose who does it." } } }));
  await expect(card(titles[1]!)).toHaveCount(1);
  await expect(card(titles[1]!)).not.toHaveAttribute("data-attention-ended", "true", { timeout: 30_000 });
  // This time its menu is open when it ends: the menu goes too, so nothing on it can still be pressed.
  await card(titles[1]!).getByRole("button", { name: /close|dismiss|more|actions/i }).first().click();
  await expect(page.getByRole("menuitem", { name: /archive/i }).first()).toBeVisible();
  await json(await request.patch(`/api/issues/${tasks[1]!.id}`, { data: { status: "todo" } }));
  await expect(card(titles[1]!)).toHaveAttribute("data-attention-ended", "true", { timeout: 30_000 });
  await expect(page.getByRole("menu")).toHaveCount(0);
  await expect(page.getByRole("menuitem")).toHaveCount(0);
  expect(await page.evaluate(() => (window as any).__missing)).toBe(0);

  // Put away in another window: the task is still stuck, so its card must leave here, not stay with false words.
  const other = await page.context().newPage();
  await other.route("**/api/workspace-preferences/me", route => route.fulfill({ json: { ...preferences, coordinatorWorkspaceEnabled: true } }));
  await other.goto(`/${company.issuePrefix}/decisions`);
  const elsewhere = other.locator("[data-attention-card]").filter({ hasText: titles[0]! });
  await elsewhere.getByRole("button", { name: /close|dismiss|more|actions/i }).first().click();
  await other.getByRole("menuitem", { name: /archive/i }).first().click();
  await expect(elsewhere).toHaveCount(0, { timeout: 15_000 });
  await page.bringToFront();
  await expect(card(titles[0]!)).toHaveCount(0, { timeout: 45_000 });
  await expect(card(titles[1]!)).toHaveAttribute("data-attention-ended", "true");
  await other.close();

  // A card the person closes leaves at once.
  await card(titles[2]!).getByRole("button", { name: /close|dismiss|more|actions/i }).first().click();
  await page.getByRole("menuitem", { name: /archive/i }).first().click();
  await expect(card(titles[2]!)).toHaveCount(0, { timeout: 15_000 });

  // The same task stuck anew is another problem, also with the same instruction: its card is back, and it says so when that
  // one ends too.
  await json(await request.patch(`/api/issues/${tasks[2]!.id}`, { data: { status: "todo" } }));
  await json(await request.patch(`/api/issues/${tasks[2]!.id}`, { data: { status: "blocked", unblockDescriptor: { owner: "board", action: "Choose who does it." } } }));
  await expect(card(titles[2]!)).toHaveCount(1, { timeout: 45_000 });
  await expect(card(titles[2]!)).not.toHaveAttribute("data-attention-ended", "true");
  // It is the last live one: the line above the cards has nothing left to count, and still no card moves.
  await expect(page.locator("[data-needs-you-summary]")).toHaveText("1 problem");
  // Its card has just come in: measure it once it has slid to its place.
  const top = async () => Math.round((await card(titles[2]!).boundingBox())!.y);
  await expect.poll(() => card(titles[2]!).evaluate(node => {
    for (let at: Element | null = node; at; at = at.parentElement) {
      const { transform, opacity } = getComputedStyle(at);
      if (opacity !== "1" || transform !== "none" && !new DOMMatrix(transform).isIdentity) return false;
    }
    return true;
  }), "the card stands still").toBe(true);
  const last = await top();
  await json(await request.patch(`/api/issues/${tasks[2]!.id}`, { data: { status: "todo" } }));
  await expect(card(titles[2]!)).toHaveAttribute("data-attention-ended", "true", { timeout: 45_000 });
  await expect(page.locator("[data-needs-you-summary]")).toHaveCount(0);
  expect(Math.abs(await top() - last), "the last card stays where it was").toBeLessThanOrEqual(1);

  // Another view and back: what had ended is gone.
  const views = page.getByRole("navigation", { name: "Inbox views" }).getByRole("link");
  await views.filter({ hasText: "Waiting" }).click();
  await expect(card(titles[1]!)).toHaveCount(0);
  await views.first().click();
  await expect(page.locator("[data-inbox-folders]")).toBeVisible();
  await page.waitForTimeout(2_000);
  await expect(page.locator("[data-attention-card]")).toHaveCount(0);

  // Leaving the page clears it as well.
  await page.reload();
  await expect(page.getByRole("button", { name: "View" })).toBeVisible({ timeout: 30_000 });
  await expect(page.getByText("Loading decisions…")).toHaveCount(0, { timeout: 30_000 });
  await expect(card(titles[1]!)).toHaveCount(0);
});
