import { expect, test } from "@playwright/test";
import { idle, json, setup } from "./agent-chat.shared";

// Fork-only: how a message from the plain chat composer is stored and drawn (this fork's plain composer; a
// marked message shows as typed, an agent reply and an unmarked row stay Markdown). Real server, real browser.
test.use({ trace: "retain-on-failure" });
test.setTimeout(120_000);

test("a plain composer message shows as typed to the sender and another viewer, an agent reply keeps its Markdown, and the task comment route marks only plain", async ({ page, request, browser }, testInfo) => {
  const f = await setup(request);
  const typed = "2**8 + 3**2";
  const viewerContext = await browser.newContext({ baseURL: testInfo.project.use.baseURL });
  const viewer = await viewerContext.newPage();
  const screens = [page, viewer];
  const humanBubble = (screen: typeof page) => screen.getByTestId("task-chat-human-bubble").last();
  const agentBold = (screen: typeof page) => screen.getByTestId("task-chat-agent-bubble").last().locator("strong");
  const expectShown = () => Promise.all(screens.map(async (screen) => {
    await expect(humanBubble(screen)).toHaveText(typed, { timeout: 45_000 });
    await expect(humanBubble(screen).locator("strong")).toHaveCount(0);
    await expect(agentBold(screen)).toHaveText("8 + 3", { timeout: 45_000 });
  }));
  try {
    await Promise.all(screens.map(async (screen) => {
      await screen.goto(f.route);
      await expect(screen.getByTestId("task-chat-composer-input").last()).toBeVisible({ timeout: 20_000 });
    }));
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
    await Promise.all(screens.map((screen) => screen.reload()));
    await expectShown();
    // A message stored without the marker (every row before this change) is still read as Markdown.
    await json(await request.post(`/api/issues/${chat.id}/comments`, { data: { body: typed, clientRequestId: crypto.randomUUID() } }));
    await idle(request, f.chatPath, 2);
    await Promise.all(screens.map(async (screen) => {
      await screen.reload();
      await expect(humanBubble(screen)).toHaveText("28 + 32", { timeout: 45_000 });
      await expect(humanBubble(screen).locator("strong")).toHaveText("8 + 3");
    }));
    // The task comment route (same company): `html` is refused, `plain` stores the marker, no flag stores none.
    const task = await json(await request.post(`/api/companies/${f.company.id}/issues`, { data: { title: "Plain comment" } }));
    const path = "dir C:\\Users\\me\\*.txt";
    const patch = (commentBodyFormat?: string) => request.patch(`/api/issues/${task.id}`, { data: {
      comment: path, literalComment: true, commentClientRequestId: crypto.randomUUID(), ...(commentBodyFormat ? { commentBodyFormat } : {}),
    } });
    expect((await patch("html")).status()).toBe(400);
    await json(await patch());
    await json(await patch("plain"));
    const taskComments = (await json(await request.get(`/api/issues/${task.id}/comments`))).filter((c: any) => c.body === path);
    expect(taskComments.map((c: any) => c.metadata?.bodyFormat ?? null).sort()).toEqual([null, "plain"]);
  } finally { await viewerContext.close(); await f.restore(); }
});
