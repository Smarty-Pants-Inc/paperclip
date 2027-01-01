import { expect, test, type APIResponse, type Locator, type Page } from "@playwright/test";

/**
 * A webhook's key is shown once. Whoever makes or replaces one on a phone has to be able to scroll to it,
 * copy it, and only then close the window. The test server's address is local, so the window also shows its
 * longest text: the warning about that address.
 * No key may end up in a picture or an output: keys are compared as yes or no, and the page is emptied
 * before Playwright takes its picture of a failure.
 */
async function json(response: APIResponse) {
  expect(response.ok(), await response.text()).toBe(true);
  return response.json();
}

const screens = [
  { name: "phone", use: { viewport: { width: 390, height: 844 }, isMobile: true, hasTouch: true } },
  { name: "small phone", use: { viewport: { width: 320, height: 568 }, isMobile: true, hasTouch: true } },
  { name: "computer", use: { viewport: { width: 1280, height: 800 } } },
  { name: "low window", use: { viewport: { width: 1280, height: 600 } } },
];

async function seed(page: Page, webhook: boolean) {
  const company = await json(await page.request.post("/api/companies", { data: { name: `TEST Webhook key ${Date.now()}` } }));
  // No default agent: the routine isn't running, as in the case that was reported.
  const routine = await json(await page.request.post(`/api/companies/${company.id}/routines`, { data: { title: "TEST Sort the mail" } }));
  const secret: string | null = webhook
    ? (await json(await page.request.post(`/api/routines/${routine.id}/triggers`, { data: { kind: "webhook", signingMode: "app_webhook" } }))).secretMaterial.webhookSecret
    : null;
  await page.route("**/api/announcements/current", route => route.fulfill({ json: null }));
  return { company, routine, secret };
}

async function openEdit(page: Page, path: string) {
  await page.goto(path);
  const edit = page.getByRole("button", { name: "Edit routine", exact: true });
  // The first load of the app in a fresh browser can take longer than a press.
  await expect(edit).toBeVisible({ timeout: 30_000 });
  await edit.click();
}

/** Scrolls the window as a person does: a finger on a phone, the wheel on a computer. */
async function scrollDown(page: Page, dialog: Locator, touch: boolean) {
  const box = (await dialog.boundingBox())!;
  const x = box.x + box.width / 2;
  const y = box.y + box.height / 2;
  if (!touch) {
    await page.mouse.move(x, y);
    await page.mouse.wheel(0, 100);
    return;
  }
  // Real touch events: Chromium's ready-made scroll gesture doesn't move any window of the app.
  const cdp = await page.context().newCDPSession(page);
  await cdp.send("Input.dispatchTouchEvent", { type: "touchStart", touchPoints: [{ x, y }] });
  for (let moved = 10; moved <= 120; moved += 10) {
    await cdp.send("Input.dispatchTouchEvent", { type: "touchMove", touchPoints: [{ x, y: y - moved }] });
  }
  await cdp.send("Input.dispatchTouchEvent", { type: "touchEnd", touchPoints: [] });
  await cdp.detach();
}

/** Scrolls until a tap on the middle of the button would reach it, and not something that lies on top of it. */
async function scrollTo(page: Page, dialog: Locator, button: Locator, touch: boolean) {
  const reachable = () => button.evaluate(async node => {
    // Wait until the window has come to rest: a swipe goes on for a moment after the finger is lifted.
    for (let last = NaN, still = 0; still < 5;) {
      await new Promise(requestAnimationFrame);
      const { top } = node.getBoundingClientRect();
      still = top === last ? still + 1 : 0;
      last = top;
    }
    const box = node.getBoundingClientRect();
    return node.contains(document.elementFromPoint(box.x + box.width / 2, box.y + box.height / 2));
  });
  await expect(async () => {
    if (await reachable()) return;
    await scrollDown(page, dialog, touch);
    expect(await reachable(), "the button can be reached by scrolling").toBe(true);
  }).toPass({ timeout: 15_000 });
}

/** Presses a button at its place on the screen. Playwright's own click would first scroll by program, which no finger can. */
async function press(page: Page, dialog: Locator, button: Locator, touch: boolean) {
  await expect(button).toBeVisible();
  await scrollTo(page, dialog, button, touch);
  const box = (await button.boundingBox())!;
  const [x, y] = [box.x + box.width / 2, box.y + box.height / 2];
  await (touch ? page.touchscreen.tap(x, y) : page.mouse.click(x, y));
}

async function copyKey(page: Page, dialog: Locator, touch: boolean, old: string | null) {
  const copy = dialog.getByRole("button", { name: "Copy Secret key", exact: true });
  await press(page, dialog, copy, touch);
  await expect(copy, "the key was copied and the window stays open").toHaveText("Copied");
  const copied = await page.evaluate(() => navigator.clipboard.readText());
  const shown = await dialog.locator("code").nth(1).textContent();
  expect(copied.length > 20 && copied === shown, "the key that is shown was copied").toBe(true);
  expect(copied !== old, "the key is a new one").toBe(true);
  // The last thing in the window can be reached, too.
  await scrollTo(page, dialog, dialog.getByRole("button", { name: "Copy for your agent" }), touch);
}

for (const { name, use } of screens) test.describe(name, () => {
  const touch = "hasTouch" in use;
  test.use({ ...use, permissions: ["clipboard-read", "clipboard-write"], actionTimeout: 10_000 });

  test("a replaced webhook key can be copied before the window is closed", async ({ page }, info) => {
    const { company, routine, secret } = await seed(page, true);
    try {
      await openEdit(page, `/${company.issuePrefix}/routines/${routine.id}`);
      await page.getByRole("button", { name: /^Configure / }).click();
      const dialog = page.getByRole("dialog").last();
      await press(page, dialog, dialog.getByRole("button", { name: "Replace key" }), touch);
      await expect(dialog.getByRole("button", { name: "Copy Secret key", exact: true })).toBeVisible();
      await page.screenshot({ path: info.outputPath("replaced.png"), mask: [dialog.locator("code")] });
      await copyKey(page, dialog, touch, secret);
      await page.screenshot({ path: info.outputPath("copied.png"), mask: [dialog.locator("code")] });
      await press(page, dialog, dialog.getByRole("button", { name: "Done", exact: true }), touch);
      await page.getByRole("button", { name: /^Configure / }).click();
      await expect(page.getByText("The secret key is hidden.")).toBeVisible();
    } finally {
      await page.goto("about:blank");
    }
  });

  test("the first webhook's key can be copied before the window is closed", async ({ page }, info) => {
    const { company, routine } = await seed(page, false);
    try {
      await openEdit(page, `/${company.issuePrefix}/routines/${routine.id}`);
      await page.getByRole("button", { name: "Add webhook", exact: true }).click();
      const dialog = page.getByRole("dialog").last();
      await press(page, dialog, dialog.getByRole("button", { name: "Create webhook" }), touch);
      await copyKey(page, dialog, touch, null);
      await page.screenshot({ path: info.outputPath("created.png"), mask: [dialog.locator("code")] });
    } finally {
      await page.goto("about:blank");
    }
  });
});
