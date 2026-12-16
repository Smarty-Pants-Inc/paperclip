import { expect, test } from "@playwright/test";
import { idle, json, send, setup } from "./agent-chat.shared";

test.use({ trace: "retain-on-failure" });
test.setTimeout(120_000);

test("answering questions in chat and inbox updates both open surfaces", async ({ page, request, context }) => {
  const f = await setup(request);
  const inbox = await context.newPage();
  try {
    await page.goto(f.route);
    for (const answerIn of ["chat", "inbox"] as const) {
      await send(page, { action: "question" });
      await expect(page.getByRole("radio", { name: "Garden club", exact: true }).last()).toBeVisible({ timeout: 45_000 });
      if (answerIn === "chat") await inbox.goto(`/${f.company.issuePrefix}/decisions`);
      const inboxQuestion = inbox.getByRole("radio", { name: "Garden club", exact: true });
      await expect(inboxQuestion).toBeVisible({ timeout: 20_000 });
      const answeringPage = answerIn === "chat" ? page : inbox;
      await answeringPage.getByRole("radio", { name: "Garden club", exact: true }).last().click();
      await answeringPage.getByRole("button", { name: "Submit answers", exact: true }).last().click();
      await expect(inboxQuestion).toHaveCount(0, { timeout: 20_000 });
      await expect(page.getByRole("radio", { name: "Garden club", exact: true })).toHaveCount(0, { timeout: 20_000 });
      const chat = await json(await request.get(f.chatPath));
      await expect.poll(async () => {
        const feed = await json(await request.get(`/api/companies/${f.company.id}/attention?all=true&view=mine`));
        return feed.items.filter((item: any) => item.sourceKind === "issue_thread_interaction" && item.relatedIssue?.id === chat.id).length;
      }).toBe(0);
      await idle(request, f.chatPath, answerIn === "chat" ? 2 : 4);
    }
  } finally { await inbox.close(); await f.restore(); }
});

test("a routine delivers a first digest, unread state, source link and replyable history", async ({ page, request }) => {
  const f = await setup(request, { agentCount: 2 });
  try {
    await page.goto(`/${f.company.issuePrefix}/chats/${f.agents[1].id}`);
    await expect(page.getByTestId("task-chat-thread").locator(':scope > [aria-busy="false"]')).toBeVisible({ timeout: 20_000 });
    await expect(page.getByTestId("task-chat-composer-input")).toBeVisible();
    const routine = await json(await request.post(`/api/companies/${f.company.id}/routines`, { data: {
      title: "Morning PR review", description: "proactive-digest-fixture", assigneeAgentId: f.agent.id,
    } }));
    await json(await request.post(`/api/routines/${routine.id}/run`, { data: { idempotencyKey: "browser-morning" } }));
    await expect(page.getByLabel(/unread chats/)).toBeVisible({ timeout: 45_000 });
    await expect(page.getByLabel(/unread chats/)).toBeVisible();
    let chat: any;
    await expect.poll(async () => {
      chat = await json(await request.get(f.chatPath));
      return chat?.isUnreadForMe;
    }).toBe(true);
    const comments = await json(await request.get(`/api/issues/${chat.id}/comments`));
    const digest = comments.find((c: any) => c.metadata?.chatMessage);
    expect(digest.authorAgentId).toBe(f.agent.id);
    const sourceId = digest.metadata.chatMessage.sourceTaskId;
    const source = await json(await request.get(`/api/issues/${sourceId}`));
    expect(source.originKind).toBe("routine_execution");
    expect(await json(await request.get(`/api/issues/${chat.id}/runs`))).toEqual([]);
    await page.reload();
    await expect(page.getByLabel(/unread chats/)).toBeVisible();
    await page.goto(f.route);
    await expect(page.getByText("Morning PR digest", { exact: true })).toBeVisible();
    const sourceLink = page.getByRole("link", { name: `From ${source.identifier}`, exact: true });
    await expect(sourceLink).toBeVisible();
    await expect.poll(async () => (await json(await request.get(f.chatPath))).isUnreadForMe).toBe(false);
    await sourceLink.click();
    await expect(page).toHaveURL(new RegExp(`/issues/${source.identifier}`));
    await expect(page.getByText("Digest delivered.", { exact: true })).toBeVisible();
    const identity = page.getByTestId("task-chat-agent-identity").filter({ hasText: f.agent.name }).first();
    const chatPath = `/${f.company.issuePrefix}/chats/${f.agent.urlKey}`;
    await expect(identity).toHaveAccessibleName(f.agent.name);
    await expect(identity).toHaveAttribute("href", chatPath);
    await identity.click();
    await expect(page).toHaveURL(chatPath);
    await expect(page.getByText("Morning PR digest", { exact: true })).toBeVisible();
    await expect(identity).toHaveAttribute("href", `/${f.company.issuePrefix}/agents/${f.agent.id}/overview`);
    await send(page, { action: "digest-followup", text: "Which was the first PR?" });
    await idle(request, f.chatPath, 2);
    await expect(page.getByText("The first PR in your morning digest is PR 123.", { exact: true })).toBeVisible({ timeout: 45_000 });
  } finally { await f.restore(); }
});

test("a pasted message shows as typed to the sender and another viewer; an agent reply keeps its Markdown", async ({ page, request, browser }, testInfo) => {
  const f = await setup(request);
  const typed = "2**8 + 3**2";
  const viewerContext = await browser.newContext({ baseURL: testInfo.project.use.baseURL });
  const viewer = await viewerContext.newPage();
  const screens = [page, viewer];
  const humanBubble = (screen: typeof page) => screen.getByTestId("task-chat-human-bubble").last();
  const agentBold = (screen: typeof page) => screen.getByTestId("task-chat-agent-bubble").last().locator("strong");
  const expectShown = async () => {
    for (const screen of screens) {
      await expect(humanBubble(screen)).toHaveText(typed, { timeout: 45_000 });
      await expect(humanBubble(screen).locator("strong")).toHaveCount(0);
      await expect(agentBold(screen)).toHaveText("8 + 3", { timeout: 45_000 });
    }
  };
  try {
    for (const screen of screens) {
      await screen.goto(f.route);
      await expect(screen.getByTestId("task-chat-composer-input").last()).toBeVisible({ timeout: 20_000 });
    }
    const input = page.getByTestId("task-chat-composer-input").last().locator('[contenteditable="true"],textarea').first();
    await input.click();
    await input.evaluate((element, text) => {
      const data = new DataTransfer();
      data.setData("text/plain", text);
      element.dispatchEvent(new ClipboardEvent("paste", { clipboardData: data, bubbles: true, cancelable: true }));
    }, typed);
    await expect(input).toHaveText(typed);
    await page.getByTestId("task-chat-composer-send").last().click();
    // Live: the sender's and the other viewer's bubbles, before any reload.
    await expectShown();
    const chat = await idle(request, f.chatPath, 1);
    const comments = await json(await request.get(`/api/issues/${chat.id}/comments`));
    const sent = comments.find((c: any) => c.authorUserId);
    expect(sent.body).toBe(typed);
    expect(sent.metadata?.bodyFormat).toBe("plain");
    expect(comments.find((c: any) => c.authorAgentId).metadata?.bodyFormat).toBeUndefined();
    // After a reload of both screens.
    for (const screen of screens) await screen.reload();
    await expectShown();
    // A message stored without the marker (every row before this change) is still read as Markdown.
    await json(await request.post(`/api/issues/${chat.id}/comments`, { data: { body: typed, clientRequestId: crypto.randomUUID() } }));
    await idle(request, f.chatPath, 2);
    for (const screen of screens) {
      await screen.reload();
      await expect(humanBubble(screen)).toHaveText("28 + 32", { timeout: 45_000 });
      await expect(humanBubble(screen).locator("strong")).toHaveText("8 + 3");
    }
  } finally { await viewerContext.close(); await f.restore(); }
});

test("a task comment from the plain composer is marked plain; any other format is refused", async ({ request }) => {
  const f = await setup(request);
  try {
    const task = await json(await request.post(`/api/companies/${f.company.id}/issues`, { data: { title: "Plain comment" } }));
    const typed = "dir C:\\Users\\me\\*.txt";
    const patch = (commentBodyFormat?: string) => request.patch(`/api/issues/${task.id}`, { data: {
      comment: typed, literalComment: true, commentClientRequestId: crypto.randomUUID(), ...(commentBodyFormat ? { commentBodyFormat } : {}),
    } });
    expect((await patch("html")).status()).toBe(400);
    await json(await patch());
    await json(await patch("plain"));
    const comments = (await json(await request.get(`/api/issues/${task.id}/comments`))).filter((c: any) => c.body === typed);
    expect(comments.map((c: any) => c.metadata?.bodyFormat ?? null).sort()).toEqual([null, "plain"]);
  } finally { await f.restore(); }
});
