import { expect, test, type Page } from "@playwright/test";
import { idle, send, setup } from "./agent-chat.shared";

test.setTimeout(120_000);

const alphaMessage = "Is the plan ready?";
const betaMessage = "Check the release notes.";

function message(page: Page, text: string) {
  return page.getByTestId("task-chat-history-content").getByText(text, { exact: true }).last();
}

async function expectChat(page: Page, company: string, agent: string, text: string) {
  await expect(message(page, text)).toBeVisible({ timeout: 45_000 });
  const trail = page.getByRole("navigation", { name: "breadcrumb" });
  await expect(trail.getByRole("listitem")).toHaveText(["All chats", agent]);
  await expect(page).toHaveTitle(`${agent} • Chat • All chats • ${company} • Paperclip`);
  const allChats = trail.getByRole("link", { name: "All chats", exact: true });
  await expect(allChats).toBeVisible();
  return allChats;
}

for (const screen of [{ name: "desktop", width: 1280, height: 900 }, { name: "phone", width: 390, height: 844 }]) {
  const phone = screen.name === "phone";
  async function openFromSidebar(page: Page, name: string) {
    if (phone) await page.getByRole("button", { name: /^Open sidebar/ }).click();
    const sidebar = page.getByRole("navigation", { name: "Workspace navigation" });
    // An unread badge adds a count to the link's accessible name, not to the agent label.
    const link = sidebar.getByRole("link").filter({ has: page.getByText(name, { exact: true }) });
    await expect(link).toBeVisible();
    await link.click();
  }

  async function leaveChat(page: Page) {
    const nav = page.getByRole("navigation", { name: phone ? "Mobile navigation" : "Workspace navigation" });
    await nav.getByRole("link", { name: "Tasks", exact: true }).click();
    await expect(page.getByRole("heading", { name: "Tasks", exact: true })).toBeVisible();
  }

  test(`${screen.name}: the header, title and messages follow the open chat`, async ({ page, request }, info) => {
    const f = await setup(request, { agentCount: 2 });
    const [alpha, beta] = f.agents;
    try {
      await page.setViewportSize(screen);
      await page.goto(`/${f.company.issuePrefix}/chats/${beta.id}`);
      await send(page, betaMessage);
      await idle(request, `/api/companies/${f.company.id}/chats/${beta.id}`);
      await page.goto(f.route);
      await send(page, alphaMessage);
      await idle(request, f.chatPath);

      // Reopen a settled chat from Tasks so the page and the cached conversation mount together.
      await page.goto(f.route);
      await expect(message(page, alphaMessage)).toBeVisible();
      await leaveChat(page);
      await openFromSidebar(page, alpha.name);
      await expectChat(page, f.company.name, alpha.name, alphaMessage);

      await openFromSidebar(page, beta.name);
      const allChats = await expectChat(page, f.company.name, beta.name, betaMessage);
      await expect(message(page, alphaMessage)).not.toBeVisible();
      await page.screenshot({ path: info.outputPath("open-chat.png") });
      await allChats.click();
      await expect(page).toHaveURL(new RegExp(`/${f.company.issuePrefix}/chats$`));
      await expect(page.locator("#main-content").getByRole("link", { name: new RegExp(beta.name) })).toBeVisible();

      await page.goto(f.route);
      await expectChat(page, f.company.name, alpha.name, alphaMessage);
    } finally {
      await f.restore();
    }
  });

  test(`${screen.name}: a missing agent shows only Chat before and after a visit to Tasks`, async ({ page, request }) => {
    const f = await setup(request);
    const route = `/${f.company.issuePrefix}/chats/missing-agent`;
    const expectNotice = async () => {
      await expect(page.getByText("Agent not found.", { exact: true })).toBeVisible();
      await expect(page).toHaveTitle(`Chat • ${f.company.name} • Paperclip`);
      await expect(page.getByRole("heading", { name: "Chat", exact: true })
        .or(page.getByRole("navigation", { name: "breadcrumb" }).getByRole("listitem").filter({ hasText: /^Chat$/ }))).toBeVisible();
      await expect(page.getByRole("link", { name: "All chats", exact: true })).toHaveCount(0);
    };
    try {
      await page.setViewportSize(screen);
      // Hold the real roster request until the route has rendered its loading state.
      const rosterUrl = `**/api/companies/${f.company.id}/agents`;
      const roster = Promise.withResolvers<void>();
      await page.route(rosterUrl, async (route) => {
        await roster.promise;
        await route.continue();
      }, { times: 1 });
      try {
        await Promise.all([page.waitForRequest(rosterUrl), page.goto(route)]);
        await expect(page.getByText("Loading conversation…")).toBeVisible();
      } finally {
        roster.resolve();
      }
      await expectNotice();
      await leaveChat(page);
      // Browser Back remounts the same route with the roster still in the query cache.
      await page.goBack();
      await expectNotice();
    } finally {
      await f.restore();
    }
  });
}
