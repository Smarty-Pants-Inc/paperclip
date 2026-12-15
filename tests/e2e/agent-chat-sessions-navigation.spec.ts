import { expect, test, type Page } from "@playwright/test";

import { createLocalAgentJwt } from "../../server/src/agent-auth-jwt";

import { idle, json, send, setup } from "./agent-chat.shared";

test.use({ trace: "retain-on-failure" });
test.setTimeout(120_000);

/**
 * An open chat is drawn alone; the chat list beside it is a remembered,
 * off-by-default choice behind the breadcrumb bar toggle.
 */
async function showChatListBeside(page: Page) {
  const show = page.getByRole("button", { name: "Show chat list", exact: true });
  await expect(show).toHaveAttribute("aria-pressed", "false");
  await show.click();
  await expect(page.getByRole("button", { name: "Hide chat list", exact: true })).toHaveAttribute("aria-pressed", "true");
  await expect(page.getByRole("complementary", { name: "Chat contacts", exact: true })).toBeVisible();
}

/**
 * Agent chat session reset and sidebar navigation coverage split out of
 * agent-chat-sessions.spec.ts so serial E2E shards stay under 75s.
 */
test("Stop then queued /new resets unpause the conversation without losing history", async ({
  page,
  request,
}) => {
  const f = await setup(request);
  try {
    await page.goto(f.route);
    await send(page, { action: "hold" });
    await expect
      .poll(async () => {
        const chat = await json(await request.get(f.chatPath));
        return (
          chat &&
          (
            await json(await request.get(`/api/issues/${chat.id}/comments`))
          ).some(
            (c: any) => c.body === "Provider is streaming and ready to stop.",
          )
        );
      }, { timeout: 30_000 })
      .toBe(true);
    const issue = await json(await request.get(f.chatPath));
    const active = (
      await json(await request.get(`/api/issues/${issue.id}/live-runs`))
    )[0];
    await page.getByTestId("task-chat-composer-stop").click();
    await expect
      .poll(
        async () =>
          (await json(await request.get(`/api/heartbeat-runs/${active.id}`)))
            .status,
      )
      .toBe("cancelled");
    const staleToken = createLocalAgentJwt(
      f.agent.id,
      f.company.id,
      "process",
      active.id,
    );
    expect(staleToken).toBeTruthy();
    const late = await request.post(`/api/issues/${issue.id}/comments`, {
      headers: { Authorization: `Bearer ${staleToken}` },
      data: { body: "Forbidden late response" },
    });
    expect([403, 409]).toContain(late.status());
    const mutation = await request.post(
      `/api/companies/${f.company.id}/projects`,
      {
        headers: { Authorization: `Bearer ${staleToken}` },
        data: { name: "Cancelled project" },
      },
    );
    expect([403, 409]).toContain(mutation.status());
    expect(
      await json(await request.get(`/api/companies/${f.company.id}/projects`)),
    ).toHaveLength(0);
    await send(page, "/new");
    await send(page, "/new");
    await send(page, "Fresh followup");
    await idle(request, f.chatPath, 2);
    const fresh = await json(await request.get(f.chatPath));
    expect(fresh.id).toBe(issue.id);
    expect(fresh.conversationSessionGeneration).toBe(2);
    const reply = page.getByText("Reply generation 2: Fresh followup", { exact: true });
    const dividers = page.getByText("New session", { exact: true });
    await expect(reply).toBeVisible();
    await expect(dividers).toHaveCount(2);
    expect(await dividers.evaluateAll((rows, answer) => rows.every(row =>
      Boolean(row.compareDocumentPosition(answer) & Node.DOCUMENT_POSITION_FOLLOWING)), await reply.elementHandle())).toBe(true);
    await page.reload();
    await expect(dividers).toHaveCount(2);
    await expect(page.getByText("/new", { exact: true })).toHaveCount(0);
    await expect(
      page.getByRole("separator", { name: "Run completed", exact: true }),
    ).toHaveCount(0);
    const runs = await json(
      await request.get(`/api/companies/${f.company.id}/heartbeat-runs`),
    );
    const detailed = await Promise.all(
      runs.map((run: any) =>
        request.get(`/api/heartbeat-runs/${run.id}`).then(json),
      ),
    );
    expect(
      detailed.filter((run) => run.contextSnapshot?.conversationReset),
    ).toHaveLength(2);
    expect(
      detailed
        .filter((run) => run.contextSnapshot?.conversationReset)
        .every((run) => !run.sessionIdAfter),
    ).toBe(true);
  } finally {
    await f.restore();
  }
});

test("Coordinator agent switching preserves drafts and opens one conversation only on send", async ({ page, request }) => {
  const f = await setup(request, { agentCount: 2 });
  try {
    await page.goto(f.route);
    await expect(page.getByRole("navigation", { name: "Workspace navigation" })).toBeVisible();
    const editor = page.getByTestId("task-chat-composer-input").locator('[contenteditable="true"]');
    const contacts = page.getByRole("complementary", { name: "Chat contacts", exact: true });
    const switchTo = async (name: string) => {
      const contact = contacts.getByRole("link", { name: `Open chat with ${name}`, exact: true });
      await contact.click();
      await expect(contact).toHaveAttribute("aria-current", "page");
    };
    // An open chat is drawn alone; the list beside it is an opt-in toggle.
    await expect(page.getByRole("link", { name: "All chats", exact: true })).toHaveAttribute("href", /\/chats$/);
    await expect(contacts).toHaveCount(0);
    await showChatListBeside(page);
    await expect(contacts.getByRole("button", { name: "Add chat", exact: true })).toHaveCount(0);
    await editor.fill("Unsent Coordinator draft for Alpha");
    await switchTo("Beta");
    await expect(editor).toHaveText("");
    expect(await json(await request.get(`/api/companies/${f.company.id}/chats/${f.agents[1].id}`))).toBeNull();
    await switchTo("Alpha");
    await expect(editor).toContainText("Unsent Coordinator draft for Alpha");
    await page.reload();
    await expect(editor).toContainText("Unsent Coordinator draft for Alpha");
    // The list-beside choice is remembered across reloads.
    await expect(page.getByRole("button", { name: "Hide chat list", exact: true })).toHaveAttribute("aria-pressed", "true");
    expect(await json(await request.get(f.chatPath))).toBeNull();
    await editor.fill("");
    await send(page, "Coordinator conversation acceptance");
    await idle(request, f.chatPath);
    const chat = await json(await request.get(f.chatPath));
    await switchTo("Beta");
    await switchTo("Alpha");
    await expect(page.getByText("Coordinator conversation acceptance", { exact: true })).toBeVisible();
    expect((await json(await request.get(f.chatPath))).id).toBe(chat.id);
    expect(await json(await request.get(`/api/companies/${f.company.id}/chats`))).toHaveLength(1);
  } finally {
    await f.restore();
  }
});

test("secondary chat navigation preserves layout, unique conversations, history, and drafts", async ({
  page,
  request,
}) => {
  const originalExperimental = await json(await request.get("/api/instance/settings/experimental"));
  const f = await setup(request, { agentCount: 6 });
  const originalWorkspace = await json(await request.get("/api/workspace-preferences/me"));
  try {
    await page.route("**/api/workspace-preferences/me", (route) =>
      route.fulfill({
        json: { ...originalWorkspace, coordinatorWorkspaceEnabled: false },
      }),
    );
    await page.route("**/api/instance/settings/experimental", (route) =>
      route.fulfill({
        json: { ...originalExperimental, enableStreamlinedUi: true },
      }),
    );
    await page.goto(`/${f.company.issuePrefix}/dashboard`);
    const chatNavLink = page.getByRole("link", { name: /^Chat(?:\s|$)/ });
    await chatNavLink.click();
    // Chat is the list of all chats, as the page; it does not open a chat by itself.
    await expect(page).toHaveURL(new RegExp(`/${f.company.issuePrefix}/chats$`));
    await expect(page.getByRole("heading", { name: "Chat", exact: true })).toBeVisible();
    expect(await json(await request.get(`/api/companies/${f.company.id}/primary-agent/me`))).toMatchObject({
      primaryAgentId: f.agents[0].id, initialized: true,
    });
    const sidebar = page.getByRole("complementary", { name: "Chat contacts", exact: true });
    const nav = sidebar.getByRole("navigation", { name: "Agent conversations" });
    const chatLinks = nav.getByRole("link");
    const chatNames = ["Alpha", "Beta", "Delta", "Epsilon", "Gamma", "Zeta"];
    const alphaLink = nav.getByRole("link", { name: "Open chat with Alpha", exact: true });
    const betaLink = nav.getByRole("link", { name: "Open chat with Beta", exact: true });
    await expect(chatLinks).toHaveCount(chatNames.length);
    for (const [index, name] of chatNames.entries()) {
      await expect(chatLinks.nth(index)).toHaveAccessibleName(`Open chat with ${name}`);
      await expect(chatLinks.nth(index)).not.toHaveAttribute("aria-current", "page");
    }
    expect(await json(await request.get(f.chatPath))).toBeNull();
    expect(await json(await request.get(`/api/companies/${f.company.id}/heartbeat-runs`))).toHaveLength(0);
    await alphaLink.click();
    await expect(page).toHaveURL(new RegExp(`/chats/${f.agents[0].urlKey}$`));
    await expect(sidebar).toHaveCount(0);
    await showChatListBeside(page);
    await expect(alphaLink).toHaveAttribute("aria-current", "page");
    expect(await json(await request.get(f.chatPath))).toBeNull();
    expect(await json(await request.get(`/api/companies/${f.company.id}/heartbeat-runs`))).toHaveLength(0);
    await expect(chatLinks).toHaveCount(chatNames.length);
    const landingBounds = await sidebar.boundingBox();
    const chatListPath = `/api/companies/${f.company.id}/chats`;
    const betaPath = `${chatListPath}/${f.agents[1].id}`;
    await nav.getByText("Beta", { exact: true }).click({ force: true });
    await expect(betaLink).toHaveAttribute("aria-current", "page");
    expect(await sidebar.boundingBox()).toEqual(landingBounds);
    expect(await json(await request.get(betaPath))).toBeNull();
    expect(await json(await request.get(chatListPath))).toHaveLength(0);
    expect(await json(await request.get(`/api/companies/${f.company.id}/heartbeat-runs`))).toHaveLength(0);
    await betaLink.click();
    expect(await json(await request.get(betaPath))).toBeNull();
    await send(page, "Beta conversation acceptance");
    const beta = await idle(request, betaPath);
    expect(beta.conversationAgentId).toBe(f.agents[1].id);
    expect(await json(await request.get(chatListPath))).toHaveLength(1);
    await alphaLink.click();
    await expect(alphaLink).toHaveAttribute("aria-current", "page");
    await betaLink.click();
    await expect(betaLink).toHaveAttribute("aria-current", "page");
    expect((await json(await request.get(betaPath))).id).toBe(beta.id);
    expect(await json(await request.get(chatListPath))).toHaveLength(1);
    await alphaLink.click();
    await expect(alphaLink).toHaveAttribute("aria-current", "page");
    await expect(chatLinks).toHaveCount(chatNames.length);
    const editor = page.getByTestId("task-chat-composer-input").locator('[contenteditable="true"]');
    await editor.fill("Unsent draft for Alpha");
    await betaLink.click();
    await expect(editor).toHaveText("");
    await alphaLink.click();
    await expect(editor).toContainText("Unsent draft for Alpha");

    const search = sidebar.getByRole("textbox", { name: "Search chats", exact: true });
    await search.fill("No matching agent");
    await expect(sidebar.getByText("No agents found", { exact: true })).toBeVisible();
    await search.fill("Beta");
    await expect(chatLinks).toHaveCount(1);
    await expect(betaLink).toBeVisible();
    await search.press("Escape");
    await expect(chatLinks).toHaveCount(chatNames.length);
    await page.reload();
    await expect(editor).toContainText("Unsent draft for Alpha");
    await expect(chatLinks).toHaveCount(chatNames.length);

    await chatNavLink.click();
    await expect(page).toHaveURL(new RegExp(`/${f.company.issuePrefix}/chats$`));
    await alphaLink.click();
    await expect(alphaLink).toHaveAttribute("aria-current", "page");
    await expect(editor).toContainText("Unsent draft for Alpha");
    expect(await sidebar.boundingBox()).toEqual(landingBounds);
    await page.goto(`/${f.company.issuePrefix}/dashboard`);
    await expect(page).toHaveURL(/\/dashboard$/);
    await json(await request.post(`/api/issues/${beta.id}/comments`, {
      data: {
        body: "Background activity",
        clientRequestId: "00000000-0000-4000-8000-000000000099",
      },
    }));
    await idle(request, betaPath);
    await chatNavLink.click();
    await expect(page).toHaveURL(new RegExp(`/${f.company.issuePrefix}/chats$`));
    await betaLink.click();
    await expect(betaLink).toHaveAttribute("aria-current", "page");
    await expect(page.getByText("Background activity", { exact: true })).toBeVisible();
    expect((await json(await request.get(betaPath))).id).toBe(beta.id);
    expect(await json(await request.get(chatListPath))).toHaveLength(1);
    await json(await request.post(`/api/agents/${f.agents[1].id}/terminate`));
    await page.goto(`/${f.company.issuePrefix}/chats`);
    const betaRow = nav.locator(".agent-contact-row").filter({
      has: page.getByRole("link", { name: "Open chat with Beta", exact: true }),
    });
    await expect(betaRow).toContainText("Terminated");
    await betaLink.click();
    await expect(page).toHaveURL(new RegExp(`/chats/${f.agents[1].id}$`));
    await expect(page.getByText("Background activity", { exact: true })).toBeVisible();
    await page.reload();
    await expect(page.getByText("Background activity", { exact: true })).toBeVisible();
  } finally {
    await f.restore();
  }
});

test("chat list row kebab menu sits left of the pin and opens the agent configuration page", async ({
  page,
  request,
}) => {
  const f = await setup(request, { agentCount: 2 });
  try {
    await page.goto(f.route);
    await showChatListBeside(page);
    const contacts = page.getByRole("complementary", { name: "Chat contacts", exact: true });
    const nav = contacts.getByRole("navigation", { name: "Agent conversations" });
    const betaLink = nav.getByRole("link", { name: "Open chat with Beta", exact: true });
    const betaMenuButton = nav.getByRole("button", { name: "More actions for Beta", exact: true });
    const betaPinButton = nav.getByRole("button", { name: "Pin Beta", exact: true });

    await betaLink.hover();
    await expect(betaMenuButton).toBeVisible();
    await expect(betaPinButton).toBeVisible();
    const unpinnedMenuBox = await betaMenuButton.boundingBox();
    const unpinnedPinBox = await betaPinButton.boundingBox();
    expect(unpinnedMenuBox).not.toBeNull();
    expect(unpinnedPinBox).not.toBeNull();
    expect(unpinnedMenuBox!.x + unpinnedMenuBox!.width).toBeLessThanOrEqual(unpinnedPinBox!.x + 1);

    await betaPinButton.click();
    const betaUnpinButton = nav.getByRole("button", { name: "Unpin Beta", exact: true });
    const betaReorderButton = nav.getByRole("button", { name: "Reorder pinned Beta", exact: true });
    await betaLink.hover();
    await expect(betaUnpinButton).toBeVisible();
    await expect(betaReorderButton).toBeVisible();
    const pinnedMenuBox = await betaMenuButton.boundingBox();
    const pinnedPinBox = await betaUnpinButton.boundingBox();
    expect(pinnedMenuBox).not.toBeNull();
    expect(pinnedPinBox).not.toBeNull();
    expect(pinnedMenuBox!.x + pinnedMenuBox!.width).toBeLessThanOrEqual(pinnedPinBox!.x + 1);

    await betaMenuButton.click();
    const menuItems = page.getByRole("menuitem");
    await expect(menuItems).toHaveCount(1);
    await expect(menuItems.first()).toHaveText("Configure Beta");
    await menuItems.first().click();
    await expect(page).toHaveURL(/\/agents\/[^/]+\/runtime$/);
    await expect(page.getByRole("heading", { name: "Harness / Runtime", exact: true })).toBeVisible();
  } finally {
    await f.restore();
  }
});
