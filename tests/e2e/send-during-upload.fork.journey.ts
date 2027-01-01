import { expect, test, type Page } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

const waiting = "This message goes out as soon as the upload is finished.";
const failed = "The upload failed, so this message wasn't sent. Try the upload again, or remove the file.";
const picture = (name: string) => ({
  name, mimeType: "image/png",
  buffer: Buffer.from("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+ip1sAAAAASUVORK5CYII=", "base64"),
});

// Pause the network, not the app. Successful requests go to the real attachment endpoint.
async function gateUploads(page: Page) {
  const gates = new Map<string, (fail: boolean) => void>();
  await page.route(/\/(?:issues\/[^/]+\/attachments|assets\/images)$/, async route => {
    const request = route.request();
    if (request.method() !== "POST") return route.continue();
    const name = /filename="([^"]+)"/.exec(request.postDataBuffer()!.toString("latin1"))![1]!;
    const fail = await new Promise<boolean>(resolve => gates.set(name, resolve));
    gates.delete(name);
    if (fail) await route.abort("failed");
    else await route.continue();
  });
  return async (name: string, fail = false) => {
    await expect.poll(() => gates.has(name)).toBe(true);
    gates.get(name)!(fail);
  };
}

for (const phone of [false, true]) test.describe(phone ? "phone" : "desktop", () => {
  test.use({ viewport: phone ? { width: 390, height: 844 } : { width: 1280, height: 880 }, isMobile: phone, hasTouch: phone });

  for (const outcome of ["upload last", "pause check last", "paused"]) {
    test(`first picture creates the chat: ${outcome}`, async ({ page, request }) => {
      const f = await setup(request);
      const releaseUpload = await gateUploads(page);
      // The upload itself must create the conversation. Let Send arrive before
      // its ID, and control the two real network requests independently.
      let createChat!: () => void;
      let checkPause!: () => void;
      const creation = new Promise<void>(resolve => { createChat = resolve; });
      const pause = new Promise<void>(resolve => { checkPause = resolve; });
      await page.route(`**${f.chatPath}`, async route => {
        if (route.request().method() === "POST") await creation;
        await route.continue();
      });
      await page.route("**/issues/*/tree-control/state", async route => {
        await pause;
        await route.continue();
      });
      const sent: string[][] = [];
      page.on("request", req => {
        if (req.method() === "POST" && req.url().endsWith("/comments")) sent.push(req.postDataJSON().attachmentIds);
      });
      try {
        await page.goto(f.route);
        const dock = page.getByTestId("task-chat-composer-dock").last();
        const editor = dock.getByRole("textbox", { name: "editable markdown" });
        await expect(editor).toBeEditable();
        await dock.locator('input[type="file"]').setInputFiles(picture("first.png"));
        const text = "My first picture";
        await editor.fill(text);
        const send = dock.getByTestId("task-chat-composer-send");
        if (phone) await send.tap();
        else await send.click();
        await expect(dock.getByText(waiting, { exact: true })).toBeVisible();
        createChat();
        await expect(dock).toHaveAttribute("inert", "");
        const chat = await json(await request.get(f.chatPath));
        if (outcome !== "upload last") {
          await releaseUpload("first.png");
          await expect(dock.getByText("Uploading first.png…")).toHaveCount(0);
          expect(sent).toHaveLength(0);
          if (outcome === "paused") {
            await json(await request.post(`/api/issues/${chat.id}/tree-holds`, { data: { mode: "pause" } }));
          }
          checkPause();
        } else {
          checkPause();
          await expect(dock).not.toHaveAttribute("inert", "");
          expect(sent).toHaveLength(0);
          await releaseUpload("first.png");
        }
        const comments = () => request.get(`/api/issues/${chat.id}/comments`).then(json)
          .then(items => items.filter((item: { authorAgentId: string | null; body: string }) =>
            !item.authorAgentId && item.body.startsWith(text)));
        if (outcome === "paused") {
          await expect(dock.getByTestId("paused-composer-takeover")).toBeVisible();
          await expect(dock.getByText(waiting, { exact: true })).toHaveCount(0);
          expect(await comments()).toHaveLength(0);
          expect(sent).toHaveLength(0);
          return;
        }
        await expect.poll(comments).toHaveLength(1);
        const [comment] = await comments();
        const files = await json(await request.get(`/api/issues/${chat.id}/attachments`));
        expect(files).toEqual([expect.objectContaining({ originalFilename: "first.png", issueCommentId: comment.id })]);
        expect(sent).toEqual([[files[0].id]]);
        await expect(dock.getByText(waiting, { exact: true })).toHaveCount(0);
      } finally {
        createChat();
        checkPause();
        await f.restore();
      }
    });
  }

  for (const scenario of ["Enter twice", "Send two", "failure", "edit", "add", "remove", "switch chat", "stop", "model", "new chat", "new task", "new chat failure", "new task failure"]) {
    test(`upload: ${scenario}`, async ({ page, request }) => {
      const f = await setup(request, { agentCount: 2 });
      const newChat = scenario.startsWith("new chat");
      const newTask = scenario.startsWith("new task");
      const failure = scenario.endsWith("failure");
      const settings = newChat && await json(await request.get("/api/instance/settings/experimental"));
      try {
        if (newChat) await json(await request.patch("/api/instance/settings/experimental", { data: { enableResponsibilities: true } }));
        if (scenario === "model") await json(await request.patch(`/api/agents/${f.agent.id}`, {
          data: { adapterType: "codex_local", adapterConfig: { model: "gpt-5.1-codex-mini" } },
        }));
        const chat = await json(await request.post(f.chatPath));
        const comments = `/api/issues/${chat.id}/comments`;
        const release = await gateUploads(page);
        const text = "Look at the picture";
        const posted: unknown[] = [];
        page.on("request", req => {
          if (req.method() === "POST" && /\/(comments|issues)$/.test(req.url())) posted.push(req.postDataJSON());
        });
        if (scenario === "stop") await json(await request.post(comments, { data: {
          body: `fixture:${Buffer.from(JSON.stringify({ action: "hold" })).toString("base64url")}`,
          clientRequestId: crypto.randomUUID(),
        } }));
        await page.goto(newChat ? `/${f.company.issuePrefix}/responsibilities` : f.route);
        if (newTask) {
          await page.getByRole("button", { name: "New task", exact: true }).first().click();
          await expect(page.getByRole("dialog", { name: "New task" })).toBeVisible();
        }
        const surface = newTask ? page.getByRole("dialog", { name: "New task" })
          : newChat ? page.locator("[data-dashboard-chat]") : page;
        const card = surface.locator(".paperclip-task-chat-composer").last();
        const editor = card.getByTestId("task-chat-composer-input").locator('[contenteditable="true"],textarea').first();
        const pick = card.locator('input[type="file"]');
        const stop = card.getByTestId("task-chat-composer-stop");
        await expect(editor).toBeVisible({ timeout: 30_000 });
        if (scenario === "stop") await expect(stop).toBeVisible();
        const two = scenario === "Send two" || failure;
        await pick.setInputFiles(two ? [picture("a.png"), picture("b.png")] : picture("a.png"));
        await editor.fill(text);
        if (scenario === "Send two") {
          const send = card.getByTestId("task-chat-composer-send");
          await expect(send).toBeEnabled();
          if (phone) await send.tap();
          else await send.click();
        } else await editor.press("Enter");
        if (scenario === "Enter twice") await editor.press("Enter");
        const notice = page.getByText(waiting, { exact: true });
        await expect(notice).toBeInViewport();
        expect(posted).toHaveLength(0);
        if (two) {
          await release("b.png");
          await expect(card.getByText("Uploading b.png…")).toHaveCount(0);
          await expect(notice).toBeVisible();
          expect(posted).toHaveLength(0);
        }
        if (scenario === "model") {
          await card.getByRole("button", { name: /Select model and effort|Model and level:|Model:/ }).click();
          await page.getByLabel("Choose exact model").click();
          await page.getByLabel("Search or paste a model ID").fill("alternate-model");
          await page.getByRole("button", { name: /Use exact ID/ }).click();
          await page.keyboard.press("Escape");
        }
        if (scenario === "edit") {
          await editor.press("End");
          await editor.press("x");
        }
        if (scenario === "add") await pick.setInputFiles(picture("c.png"));
        if (scenario === "remove") await card.getByLabel("Remove a.png").click();
        if (scenario === "stop") await stop.click();
        if (scenario === "switch chat") await page.goto(`/${f.company.issuePrefix}/chats/${f.agents[1].id}`);
        const success = ["Enter twice", "Send two", "new chat", "new task"].includes(scenario);
        if (!success && !failure) await expect(notice).toHaveCount(0);
        await release("a.png", failure);
        if (scenario === "add") await release("c.png");
        await expect(card.getByText(/^Uploading /)).toHaveCount(0);
        await expect(notice).toHaveCount(0);
        if (scenario === "new task") {
          await expect(page.getByRole("dialog", { name: "New task" })).toHaveCount(0);
          const tasks = () => request.get(`/api/companies/${f.company.id}/issues`).then(json)
            .then(items => items.filter((item: { description: string }) => item.description?.startsWith(text)));
          await expect.poll(tasks).toHaveLength(1);
          expect(await json(await request.get(`/api/issues/${(await tasks())[0].id}/attachments`))).toHaveLength(1);
          return;
        }
        if (success) {
          if (newChat) await expect(page).toHaveURL(/\/chats\//);
          await expect(page.getByText(text, { exact: false }).first()).toBeVisible();
          await expect.poll(async () => (await json(await request.get(comments)))
            .filter((item: { body: string; authorAgentId: string | null }) => !item.authorAgentId && item.body.startsWith(text))).toHaveLength(1);
          expect(posted).toEqual([expect.objectContaining({
            attachmentIds: two ? [expect.any(String), expect.any(String)] : [expect.any(String)],
          })]);
          return;
        }
        if (failure) {
          await expect(page.getByText(failed, { exact: true })).toBeInViewport();
          await expect(card.getByLabel("Remove b.png")).toBeVisible();
          await card.getByLabel("Retry a.png").click();
          await release("a.png");
          await expect(card.getByText(/^Uploading /)).toHaveCount(0);
          await expect(page.getByText(failed, { exact: true })).toHaveCount(0);
        }
        if (scenario !== "switch chat") await expect(editor).toContainText(text);
        expect(posted).toHaveLength(0);
      } finally {
        if (newChat) await json(await request.patch("/api/instance/settings/experimental", { data: { enableResponsibilities: settings.enableResponsibilities } }));
        await f.restore();
      }
    });
  }
});
