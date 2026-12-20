import { expect, test } from "@playwright/test";
import { idle, setup, send } from "./agent-chat.shared";

test.use({ trace: "retain-on-failure" });
test.setTimeout(180_000);

// Pick 7 of the chat-page speed work: the chat page times its own opens, from
// the open to its newest message from the server in view, and keeps the
// numbers in this browser only. The person reads them on their profile page.
test("the chat page times its own opens and shows them on the profile page without sending them", async ({ page, request }) => {
  const f = await setup(request);
  const sent: string[] = [];
  page.on("request", (req) => {
    const body = req.postData();
    if (body) sent.push(`${req.method()} ${new URL(req.url()).pathname} ${body}`);
  });
  const conversation = page.getByTestId("task-chat-thread").locator(':scope > [aria-busy="false"]');
  try {
    // A new page: the person opens the chat and talks with the agent.
    await page.goto(f.route);
    await expect(conversation).toBeVisible({ timeout: 30_000 });
    await send(page, "Chat clock first message");
    await idle(request, f.chatPath);

    // A refresh of the chat.
    await page.reload();
    await expect(conversation).toBeVisible({ timeout: 30_000 });
    await expect(page.getByText("Reply generation 0: Chat clock first message")).toBeVisible();

    // An open inside the app: from the dashboard, a tap on the chat link.
    await page.goto(`/${f.company.issuePrefix}/dashboard`);
    await page.getByRole("navigation", { name: "Workspace navigation" }).getByRole("link", { name: f.agent.name, exact: true }).click();
    await expect(page).toHaveURL(/\/chats\//);
    await expect(conversation).toBeVisible({ timeout: 30_000 });
    await expect(page.getByText("Reply generation 0: Chat clock first message")).toBeVisible();

    // The profile page lists each timed open of this browser, newest first.
    await page.goto(`/${f.company.issuePrefix}/company/settings/instance/profile`);
    const section = page.getByTestId("chat-open-times");
    await expect(section.getByRole("heading", { name: "Chat open times on this browser" })).toBeVisible({ timeout: 30_000 });
    const rows = section.getByTestId("chat-open-time-row");
    await expect(rows).toHaveCount(3);
    await expect(section.getByTestId("chat-open-kind")).toHaveText(["In app", "Refresh", "New page"]);
    for (const cell of await section.getByTestId("chat-open-newest").allTextContents()) {
      const value = Number(cell);
      expect(value).toBeGreaterThan(0);
      expect(value).toBeLessThan(60);
    }
    const shown = (await section.getByTestId("chat-open-shown").allTextContents()).map(Number);
    const newest = (await section.getByTestId("chat-open-newest").allTextContents()).map(Number);
    shown.forEach((value, index) => expect(value).toBeLessThanOrEqual(newest[index]!));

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
