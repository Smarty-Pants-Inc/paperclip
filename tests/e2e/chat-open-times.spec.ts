import { expect, test } from "@playwright/test";
import { idle, setup, send } from "./agent-chat.shared";

test.use({ trace: "retain-on-failure" });
test.setTimeout(180_000);

// The chat page times its own opens, from the open to its newest message from
// the server in view, and keeps the numbers in this browser only. The person
// reads them on their profile page.
test("the chat page times its own opens and shows them on the profile page without sending them", async ({ page, request }) => {
  const f = await setup(request);
  const sent: string[] = [];
  page.on("request", (req) => {
    const body = req.postData();
    if (body) sent.push(`${req.method()} ${new URL(req.url()).pathname} ${body}`);
  });
  const conversation = page.getByTestId("task-chat-thread").locator(':scope > [aria-busy="false"]');
  const reply = page.getByText("Reply generation 0: Chat clock first message");
  try {
    // A new, empty chat: the person writes the first message. Composing is not load time, so this open is not timed.
    await page.goto(f.route);
    await expect(page.getByTestId("task-chat-composer-input")).toBeVisible({ timeout: 30_000 });
    await send(page, "Chat clock first message");
    await idle(request, f.chatPath);
    await expect(reply).toBeVisible({ timeout: 30_000 });

    // A refresh of the chat. A key that types nothing (Tab) while it opens does not stop the timing.
    await page.reload();
    await page.keyboard.press("Tab");
    await expect(conversation).toBeVisible({ timeout: 30_000 });
    await expect(reply).toBeVisible();

    // An open inside the app: from the dashboard, a tap on the chat link.
    await page.goto(`/${f.company.issuePrefix}/dashboard`);
    await page.getByRole("navigation", { name: "Workspace navigation" }).getByRole("link", { name: f.agent.name, exact: true }).click();
    await expect(page).toHaveURL(/\/chats\//);
    await expect(reply).toBeVisible({ timeout: 30_000 });

    // Back to the dashboard and forward to the chat, inside the same page.
    await page.goBack();
    await expect(page).toHaveURL(/\/dashboard$/);
    await page.goForward();
    await expect(page).toHaveURL(/\/chats\//);
    await expect(reply).toBeVisible({ timeout: 30_000 });

    // The profile page lists each timed open of this browser, newest first.
    await page.goto(`/${f.company.issuePrefix}/company/settings/instance/profile`);
    const section = page.getByTestId("chat-open-times");
    await expect(section.getByRole("heading", { name: "Chat open times on this browser" })).toBeVisible({ timeout: 30_000 });
    await expect(section.getByTestId("chat-open-time-row")).toHaveCount(3);
    await expect(section.getByTestId("chat-open-kind")).toHaveText(["In app", "In app", "Refresh"]);
    // Only a page load has a sign-in time.
    await expect(section.getByTestId("chat-open-signed-in")).toHaveText(["–", "–", /^\d+\.\d\d$/]);
    const shown = (await section.getByTestId("chat-open-shown").allTextContents()).map(Number);
    const newest = (await section.getByTestId("chat-open-newest").allTextContents()).map(Number);
    for (const [index, value] of newest.entries()) {
      expect(value).toBeGreaterThan(0);
      expect(value).toBeLessThan(30);
      expect(shown[index]).toBeLessThanOrEqual(value);
    }

    // Nothing the page timed left this browser.
    expect(sent.filter((line) => /chat-open|newestMs|shownMs/.test(line))).toEqual([]);

    // The person can clear them.
    await section.getByRole("button", { name: "Clear" }).click();
    await expect(section.getByText("No chat opens timed on this browser yet.")).toBeVisible();
    await page.reload();
    await expect(page.getByTestId("chat-open-times").getByText("No chat opens timed on this browser yet.")).toBeVisible({ timeout: 30_000 });
  } finally {
    await f.restore();
  }
});
