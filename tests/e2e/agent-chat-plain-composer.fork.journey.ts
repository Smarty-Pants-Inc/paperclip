import { expect, test } from "@playwright/test";
import { idle, json, send, setup } from "./agent-chat.shared";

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

test("pasting image syntax and restoring the unsent draft load only local images", async ({ page, request }) => {
  const f = await setup(request);
  try {
    const task = await json(await request.post(`/api/companies/${f.company.id}/issues`, { data: {
      title: "Unsent draft", status: "todo", assigneeUserId: null,
    } }));
    const requests: string[] = [];
    await page.context().route(/^https?:\/\/example\.test\//, route => {
      requests.push(route.request().url());
      return route.abort();
    });
    await page.goto(`/${f.company.issuePrefix}/issues/${task.identifier}`);
    const input = page.getByTestId("task-chat-composer-input").last().locator('[contenteditable="true"]').first();
    await input.click();
    const remote = String.raw`![screen\].png](https://example.test/a.png)`;
    const draft = `${remote}\n![local](/favicon-32x32.png)`;
    await page.context().grantPermissions(["clipboard-read", "clipboard-write"], { origin: new URL(page.url()).origin });
    await page.evaluate(text => navigator.clipboard.writeText(text), draft);
    await input.press("ControlOrMeta+v");
    await expect.poll(() => page.evaluate(key => localStorage.getItem(key), `paperclip:issue-comment-draft:${task.id}`)).toBe(draft);
    const checkDraft = async () => {
      await expect(input.locator('img[src="/favicon-32x32.png"]')).toBeVisible();
      expect.soft(await input.textContent()).toContain(remote);
      expect.soft(requests).toEqual([]);
    };
    await checkDraft();
    await page.reload();
    await checkDraft();
  } finally { await f.restore(); }
});

test("delivered plain messages keep remote images literal and preserve document links for both viewers", async ({ page, request, browser }, testInfo) => {
  const f = await setup(request);
  const viewer = await browser.newPage({ baseURL: testInfo.project.use.baseURL });
  const screens = [page, viewer];
  const remote = "![x](https://example.test/a.png)";
  const href = "/PAP/issues/PAP-1271#document-output";
  const requests: string[] = [];
  try {
    // An unassigned task uses the plain chat composer without an agent echoing the image as Markdown.
    const task = await json(await request.post(`/api/companies/${f.company.id}/issues`, { data: {
      title: "Saved document", status: "todo", assigneeUserId: null,
    } }));
    await Promise.all(screens.map(async (screen, index) => {
      await screen.context().route(/^https?:\/\/example\.test\//, route => {
        requests.push(`${index ? "viewer" : "sender"}: ${route.request().url()}`);
        return route.abort();
      });
      await screen.goto(`/${f.company.issuePrefix}/issues/${task.identifier}`);
      await expect(screen.getByTestId("task-chat-composer-input").last()).toBeVisible({ timeout: 20_000 });
    }));
    const uuidHref = `/issues/${task.id}#document-output`;
    await send(page, `${remote}\n[Saved document](${href})\n[Task output](${uuidHref})\n![local](/favicon-32x32.png)`);
    const check = () => Promise.all(screens.map(async screen => {
      const message = screen.getByTestId("task-chat-human-bubble").last().locator('[data-body-format="plain"]');
      const link = message.getByRole("link", { name: "Saved document" });
      await expect(link).toBeVisible({ timeout: 30_000 });
      await expect.poll(() => message.locator('img[alt="local"]').evaluate((image: HTMLImageElement) => image.naturalWidth)).toBeGreaterThan(0);
      expect.soft(await link.getAttribute("href")).toBe(href);
      await expect(message.getByRole("link", { name: "Task output" })).toHaveAttribute("href", `/${f.company.issuePrefix}${uuidHref}`);
      expect.soft(await message.textContent()).toContain(remote);
      expect.soft(requests).toEqual([]);
    }));
    await check();
    await Promise.all(screens.map(screen => screen.reload()));
    await check();
  } finally { await viewer.close(); await f.restore(); }
});

test("a queued plain message keeps external images literal and shows its screenshot below the text", async ({ page, request }, testInfo) => {
  const f = await setup(request);
  try {
    // Keep the task running so the next comment waits in the real queue.
    await json(await request.patch(`/api/agents/${f.agent.id}`, { data: {
      adapterConfig: { command: process.execPath, args: ["-e", "setInterval(() => console.log('Working'), 250)"], graceSec: 1 },
      replaceAdapterConfig: true,
    } }));
    const task = await json(await request.post(`/api/companies/${f.company.id}/issues`, { data: {
      title: "Queued screenshot", status: "todo", assigneeAgentId: f.agent.id,
    } }));
    const requests: string[] = [];
    await page.context().route(/^https?:\/\/example\.test\//, route => {
      requests.push(route.request().url());
      return route.abort();
    });
    await page.goto(`/${f.company.issuePrefix}/issues/${task.identifier}`);
    await expect(page.getByTestId("task-chat-composer-stop").last()).toBeVisible({ timeout: 30_000 });
    const screenshot = await json(await request.post(`/api/companies/${f.company.id}/issues/${task.id}/attachments`, {
      multipart: { file: { name: "screen].png", mimeType: "image/png", buffer: await page.screenshot() } },
    }));
    const literal = "![x](https://example.test/a.png)\n![y](http://example.test/b.png)\n![z](//example.test/c.png)";
    const note = await json(await request.post(`/api/companies/${f.company.id}/issues/${task.id}/attachments`, {
      multipart: { file: { name: "note.txt", mimeType: "text/plain", buffer: Buffer.from("Screenshot notes") } },
    }));
    // The unclosed fence covers the example, not the upload block appended by the composer.
    const code = "```text\n![example](/favicon-16x16.png)";
    const fileLink = `[note.txt](${note.contentPath})`;
    const body = `${literal}\n![local](/favicon-32x32.png)\n${code}\n\n![screen\\].png](${screenshot.contentPath})\n${fileLink}`;
    const comment = await json(await request.post(`/api/issues/${task.id}/comments`, { data: {
      body, bodyFormat: "plain", attachmentIds: [screenshot.id, note.id], clientRequestId: crypto.randomUUID(),
    } }));
    const row = page.getByTestId(`task-chat-queued-message-${comment.id}`);
    const text = row.locator('[data-body-format="plain"]');
    await expect(text).toBeVisible({ timeout: 30_000 });
    const image = row.getByRole("img", { name: "screen].png" });
    for (const name of ["screen].png", "local"]) {
      await expect.poll(() => row.getByRole("img", { name }).evaluate((img: HTMLImageElement) => img.naturalWidth)).toBeGreaterThan(0);
    }
    expect.soft(requests).toEqual([]);
    expect(await text.textContent()).toBe(`${literal}\n\n${code}\n\n${fileLink}`);
    await expect(row.getByRole("img", { name: "example" })).toHaveCount(0);
    const queuedGeometry = () => page.evaluate(async ({ commentId }) => {
      const nextFrame = () => new Promise<void>(resolve => requestAnimationFrame(() => resolve()));
      const read = () => {
        const row = document.querySelector(`[data-testid="task-chat-queued-message-${commentId}"]`);
        const text = row?.querySelector('[data-body-format="plain"]');
        const image = [...(row?.querySelectorAll("img") ?? [])].find(img => img.getAttribute("alt") === "screen].png");
        if (!row || !text || !image) return null;
        const rowBox = row.getBoundingClientRect();
        const textBox = text.getBoundingClientRect();
        const imageBox = image.getBoundingClientRect();
        const imageElement = image as HTMLImageElement;
        return {
          rowTop: rowBox.top,
          textBottom: textBox.bottom,
          imageTop: imageBox.top,
          imageLoaded: imageElement.complete && imageElement.naturalWidth > 0,
        };
      };
      await nextFrame();
      const before = read();
      await nextFrame();
      const after = read();
      if (!before || !after) return null;
      return {
        ...after,
        settled: Math.abs(after.rowTop - before.rowTop) < 0.01,
        belowText: after.imageTop >= after.textBottom,
      };
    }, { commentId: comment.id });
    for (const width of [1280, 390]) {
      await page.setViewportSize({ width, height: 844 });
      await expect(image).toBeInViewport({ ratio: 1 });
      await expect.poll(async () => {
        const geometry = await queuedGeometry();
        return Boolean(geometry?.imageLoaded && geometry.settled && geometry.belowText);
      }, { message: `the queued screenshot sits below the text with a settled layout at ${width}px`, timeout: 15_000 }).toBe(true);
      await row.screenshot({ path: testInfo.outputPath(`queued-${width}.png`) });
    }
    expect(requests).toEqual([]);
  } finally { await f.restore(); }
});

test("a plain message document link opens the plan in the sidebar", async ({ page, request }) => {
  const f = await setup(request);
  const preferenceUrl = `/api/companies/${f.company.id}/workspace-preferences/me`;
  const originalPreference = await json(await request.get("/api/workspace-preferences/me"));
  const mustEnableCoordinator = originalPreference.coordinatorWorkspaceEnabled !== true;
  try {
    if (mustEnableCoordinator) {
      await json(await request.put(preferenceUrl, { data: { coordinatorWorkspaceEnabled: true } }));
    }
    const task = await json(await request.post(`/api/companies/${f.company.id}/issues`, { data: {
      title: "Plain link to plan", status: "todo", assigneeUserId: null,
    } }));
    await json(await request.put(`/api/issues/${task.id}/documents/plan`, { data: {
      title: "Plan", format: "markdown", body: "# Plan\n\nOpen the plan from chat.",
    } }));
    await page.goto(`/${f.company.issuePrefix}/issues/${task.identifier}`);
    await expect(page.getByTestId("task-chat-composer-input").last()).toBeVisible({ timeout: 20_000 });
    await expect(page.getByTestId("issue-plan-document")).toHaveCount(0);
    await send(page, "[Plan](#document-plan)");
    const message = page.getByTestId("task-chat-human-bubble").last().locator('[data-body-format="plain"]');
    const link = message.getByRole("link", { name: "Plan", exact: true });
    await expect(link).toBeVisible({ timeout: 30_000 });
    await expect(link).toHaveAttribute("data-sidebar-document-link", "true");
    await link.click();
    await expect(page).toHaveURL(/#document-plan$/);
    const plan = page.getByTestId("issue-plan-document");
    await expect(plan).toBeVisible();
    await expect(plan).toContainText("Open the plan from chat.");
    await expect(page.locator('[role="tab"][data-side-panel-tab-target="document:plan"]')).toHaveAttribute("aria-selected", "true");
  } finally {
    if (mustEnableCoordinator) {
      await json(await request.put(preferenceUrl, { data: { coordinatorWorkspaceEnabled: originalPreference.coordinatorWorkspaceEnabled } }));
    }
    await f.restore();
  }
});

test("a plain message links task references in every supported form to their tasks", async ({ page, request }, testInfo) => {
  const f = await setup(request);
  try {
    const host = await json(await request.post(`/api/companies/${f.company.id}/issues`, { data: {
      title: "Task reference host", status: "todo", assigneeUserId: null,
    } }));
    const referenced = [];
    for (const title of ["Bare reference", "Path reference", "Scheme reference"]) {
      referenced.push(await json(await request.post(`/api/companies/${f.company.id}/issues`, { data: {
        title, status: "todo", assigneeUserId: null,
      } })));
    }
    await page.goto(`/${f.company.issuePrefix}/issues/${host.identifier}`);
    await expect(page.getByTestId("task-chat-composer-input").last()).toBeVisible({ timeout: 20_000 });
    const tokens = [
      referenced[0].identifier,
      `/issues/${referenced[1].identifier}`,
      `issue://${referenced[2].identifier}`,
    ];
    const body = `See ${tokens[0]}, ${tokens[1]} and ${tokens[2]}.`;
    await send(page, body);
    const message = page.getByTestId("task-chat-human-bubble").last().locator('[data-body-format="plain"]');
    await expect(message).toBeVisible({ timeout: 30_000 });
    for (const [index, ref] of referenced.entries()) {
      const link = message.locator(`a[href="/${f.company.issuePrefix}/issues/${ref.identifier}"]`);
      await expect(link).toHaveCount(1);
      expect(await link.textContent()).toBe(tokens[index]);
    }
    await expect(message.locator("a")).toHaveCount(3);
    await expect(message).toHaveText(body);
    await message.screenshot({ path: testInfo.outputPath("plain-task-references.png") });
  } finally { await f.restore(); }
});

test("a plain message file reference in prose keeps its file chip and opens the file", async ({ page, request }, testInfo) => {
  const f = await setup(request);
  try {
    const task = await json(await request.post(`/api/companies/${f.company.id}/issues`, { data: {
      title: "File reference in prose", status: "todo", assigneeUserId: null,
    } }));
    const attachment = await json(await request.post(`/api/companies/${f.company.id}/issues/${task.id}/attachments`, {
      multipart: { file: { name: "notes.txt", mimeType: "text/plain", buffer: Buffer.from("Notes from the uploaded file.\n") } },
    }));
    expect(attachment.contentPath).toBe(`/api/attachments/${attachment.id}/content`);
    await page.goto(`/${f.company.issuePrefix}/issues/${task.identifier}`);
    await expect(page.getByTestId("task-chat-composer-input").last()).toBeVisible({ timeout: 20_000 });
    const body = `See [notes.txt](${attachment.contentPath}) for details.`;
    await send(page, body);
    const row = page.locator('[data-conversation-message="human"]').last();
    const message = row.getByTestId("task-chat-human-bubble").last().locator('[data-body-format="plain"]');
    await expect(message).toBeVisible({ timeout: 30_000 });
    await expect(message).toHaveText(body);
    await expect(message.locator("a")).toHaveCount(0);
    // The bubble is drawn as soon as the person sends; the saved comment follows. Wait for that save, bounded.
    const savedComments = async () => (await json(await request.get(`/api/issues/${task.id}/comments`))).filter((c: any) => c.body === body);
    await expect.poll(async () => (await savedComments()).length, { timeout: 15_000 }).toBe(1);
    const comments = await savedComments();
    expect(comments).toHaveLength(1);
    expect(comments[0].metadata?.bodyFormat).toBe("plain");
    const chip = row.getByRole("link", { name: "Open notes.txt", exact: true });
    await expect(chip).toBeVisible();
    await expect(chip).toHaveAttribute("href", attachment.openPath ?? attachment.contentPath);
    await row.screenshot({ path: testInfo.outputPath("plain-prose-file-chip.png") });
    await chip.click();
    await expect(page.getByRole("tab", { name: "notes.txt", exact: true })).toHaveAttribute("aria-selected", "true");
    await expect(page.getByLabel("notes.txt raw text")).toContainText("Notes from the uploaded file.");
    await page.screenshot({ path: testInfo.outputPath("plain-prose-file-open.png"), fullPage: true });
  } finally { await f.restore(); }
});

test("a web link in a plain message ends before a closing bracket that is not part of the address", async ({ page, request }) => {
  const f = await setup(request);
  const cases = [
    ["[see https://example.com/list[1]]", "https://example.com/list[1]"],
    ["see https://example.com/list[1]", "https://example.com/list[1]"],
    ["[https://example.com/a]", "https://example.com/a"],
    ["(https://example.com/a_(b))", "https://example.com/a_(b)"],
  ] as const;
  const check = async () => {
    for (const [index, [typed, address]] of cases.entries()) {
      const message = page.getByTestId("task-chat-human-bubble").nth(index).locator('[data-body-format="plain"]');
      await expect(message).toHaveText(typed, { timeout: 30_000 });
      await expect(message.locator("a")).toHaveCount(1);
      await expect.soft(message.locator("a")).toHaveAttribute("href", address);
    }
  };
  try {
    await page.goto(f.route);
    for (const [index, [typed]] of cases.entries()) {
      await send(page, typed);
      await idle(request, f.chatPath, index + 1);
    }
    await check();
    await page.setViewportSize({ width: 390, height: 844 });
    await page.reload();
    await check();
  } finally { await f.restore(); }
});
