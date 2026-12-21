import { test, expect, type Browser, type BrowserContext, type Page } from "@playwright/test";

// Fork-only: a person's unsent draft files stay private to that person until
// the message is sent. Two made-up members on one task on a throwaway
// authenticated server; real sign-in, file storage, comments, and task UI.
const runId = Date.now();
const ann = { name: "Ann Archer", email: `ann-${runId}@example.test`, password: "draft-ann-password" };
const bea = { name: "Bea Burns", email: `bea-${runId}@example.test`, password: "draft-bea-password" };
const BASE_URL = process.env.PAPERCLIP_E2E_BASE_URL ?? `http://127.0.0.1:${Number(process.env.PAPERCLIP_E2E_PORT ?? 3199)}`;
const DRAFT_NAME = "unsent-draft.txt";
const TASK_LEVEL_NAME = "task-level.txt";

/** The person's own browser calls the product's API, as the app does (same origin, the person's session). */
async function call<T = unknown>(page: Page, method: string, url: string, data?: unknown) {
  const result = await page.evaluate(async ({ method, url, data }) => {
    const response = await fetch(url, {
      method,
      credentials: "include",
      headers: data === undefined ? undefined : { "Content-Type": "application/json" },
      body: data === undefined ? undefined : JSON.stringify(data),
    });
    return { status: response.status, text: await response.text() };
  }, { method, url, data });
  let body: unknown = null;
  try { body = result.text ? JSON.parse(result.text) : null; } catch { body = result.text; }
  return { status: result.status, body: body as T };
}

async function ok<T = unknown>(page: Page, method: string, url: string, data?: unknown) {
  const result = await call<T>(page, method, url, data);
  if (result.status >= 300) throw new Error(`${method} ${url} answered ${result.status}`);
  return result.body;
}

/** The sign-up page, as a person uses it. */
async function signUp(page: Page, person: typeof ann) {
  await page.goto("/auth");
  await page.getByRole("button", { name: "Create one" }).click();
  await page.getByLabel("Name").fill(person.name);
  await page.getByLabel("Email").fill(person.email);
  await page.getByLabel("Password").fill(person.password);
  await page.getByRole("button", { name: "Create Account" }).click();
  await expect(page).not.toHaveURL(/\/auth/, { timeout: 30_000 });
}

function taskPanel(page: Page) {
  return page.locator("aside").filter({ has: page.getByRole("button", { name: "Open a new tab", exact: true }) });
}

/** Open the task's right-hand pane on its Artifacts tab, as a reader does. */
async function openArtifacts(page: Page) {
  const panel = taskPanel(page);
  if (!(await panel.isVisible().catch(() => false))) {
    const show = page.getByRole("button", { name: "Show properties", exact: true });
    if (await show.isVisible().catch(() => false)) await show.click();
  }
  await expect(panel).toBeVisible({ timeout: 20_000 });
  const tab = panel.getByRole("tab", { name: "Artifacts", exact: true });
  if (!(await tab.count()) || await tab.getAttribute("aria-selected") !== "true") {
    const option = panel.getByRole("option", { name: /^Artifacts(?: Already open)?$/ });
    if (await option.count()) await option.first().click();
    else await tab.click();
  }
  await expect(panel.getByRole("tab", { name: "Artifacts", exact: true })).toHaveAttribute("aria-selected", "true");
  return panel;
}

async function newMember(browser: Browser, who: string) {
  const context: BrowserContext = await browser.newContext({ baseURL: BASE_URL, viewport: { width: 1440, height: 960 } });
  return { context, page: await context.newPage(), who };
}

test.use({ screenshot: "only-on-failure", video: "off", trace: "off" });
test.setTimeout(300_000);

test("a person's unsent draft file stays private to them until the message is sent", async ({ browser }) => {
  const a = await newMember(browser, "ann");
  const b = await newMember(browser, "bea");
  try {
    // Ann signs up and claims the new server, makes a TEST company, and invites Bea.
    await signUp(a.page, ann);
    await ok(a.page, "POST", "/api/bootstrap/claim", {});
    const company = await ok<{ id: string; issuePrefix: string }>(a.page, "POST", "/api/companies", {
      name: `TEST draft files ${runId}`,
    });
    await ok(a.page, "PATCH", "/api/instance/settings/experimental", {
      enableAgentChat: true,
      enableClassicTaskInterface: false,
    });
    const invite = await ok<{ token: string }>(a.page, "POST", `/api/companies/${company.id}/invites`, {
      allowedJoinTypes: "human",
      humanRole: "operator",
    });
    await signUp(b.page, bea);
    await ok(b.page, "POST", `/api/invites/${invite.token}/accept`, { requestType: "human" });

    const title = `Unsent draft privacy ${runId}`;
    const task = await ok<{ id: string; identifier: string }>(a.page, "POST", `/api/companies/${company.id}/issues`, {
      title,
      status: "todo",
      assigneeUserId: null,
    });

    // A task-level file attached to the task itself is meant for every reader.
    const taskLevel = await a.page.evaluate(async ({ companyId, issueId, name }) => {
      const form = new FormData();
      form.append("file", new File([`A task-level reference for everyone.\n`], name, { type: "text/plain" }));
      form.append("issueLevel", "true");
      const response = await fetch(`/api/companies/${companyId}/issues/${issueId}/attachments`, {
        method: "POST",
        credentials: "include",
        body: form,
      });
      return { status: response.status, body: await response.json() };
    }, { companyId: company.id, issueId: task.id, name: TASK_LEVEL_NAME });
    expect(taskLevel.status, "task-level upload").toBe(201);
    expect(taskLevel.body).toMatchObject({ originalFilename: TASK_LEVEL_NAME, issueCommentId: null });

    // Ann opens the task and attaches a file in the chat composer without sending it.
    await a.page.goto(`/${company.issuePrefix}/issues/${task.identifier}`);
    await expect(a.page.getByRole("heading", { name: title, exact: true })).toBeVisible({ timeout: 45_000 });
    await expect(a.page.getByTestId("task-chat-composer-input").last()).toBeVisible({ timeout: 20_000 });
    const uploadPrompt = a.page.waitForResponse((response) =>
      response.request().method() === "POST" &&
      new URL(response.url()).pathname.endsWith(`/issues/${task.id}/attachments`));
    await a.page.getByTestId("task-chat-composer-add").last().click();
    const chooserPrompt = a.page.waitForEvent("filechooser");
    await a.page.getByRole("menuitem", { name: "Files and images", exact: true }).click();
    await (await chooserPrompt).setFiles({
      name: DRAFT_NAME,
      mimeType: "text/plain",
      buffer: Buffer.from("Only Ann should see this before sending.\n"),
    });
    const uploadResponse = await uploadPrompt;
    expect(uploadResponse.status(), "draft upload").toBe(201);
    const draft = await uploadResponse.json() as { id: string; issueCommentId: string | null; contentPath: string };
    expect(draft.issueCommentId).toBeNull();
    const annComposerFiles = a.page.getByTestId("task-chat-composer-attachments").last();
    await expect(annComposerFiles).toContainText(DRAFT_NAME, { timeout: 20_000 });
    await expect(annComposerFiles).not.toContainText("Uploading");

    // Ann can still see and list her own unsent draft.
    const annAttachments = await ok<Array<{ id: string; issueCommentId: string | null }>>(a.page, "GET", `/api/issues/${task.id}/attachments`);
    expect(annAttachments.map((row) => row.id)).toEqual(expect.arrayContaining([draft.id, taskLevel.body.id]));
    expect(annAttachments.find((row) => row.id === draft.id)?.issueCommentId).toBeNull();

    // Bea opens the same task. Her attachments reads must not list Ann's unsent draft,
    // while the task-level file remains visible to her.
    await b.page.goto(`/${company.issuePrefix}/issues/${task.identifier}`);
    await expect(b.page.getByRole("heading", { name: title, exact: true })).toBeVisible({ timeout: 45_000 });
    await expect(b.page.getByTestId("task-chat-composer-input").last()).toBeVisible({ timeout: 20_000 });
    const beaAttachments = await ok<Array<{ id: string; originalFilename: string | null; issueCommentId: string | null }>>(
      b.page, "GET", `/api/issues/${task.id}/attachments`,
    );
    expect(beaAttachments.some((row) => row.id === taskLevel.body.id), "Bea sees the task-level file").toBe(true);
    expect.soft(beaAttachments.some((row) => row.id === draft.id), "Bea's attachments API omits Ann's unsent draft").toBe(false);
    const beaBootstrap = await ok<{ items: Array<{ issue: { id: string }; attachments: Array<{ id: string }> }> }>(
      b.page, "GET", `/api/companies/${company.id}/issues/chat-bootstrap?ids=${task.id}`,
    );
    const bootAttachments = beaBootstrap.items.find((item) => item.issue.id === task.id)?.attachments ?? [];
    expect.soft(bootAttachments.some((row) => row.id === draft.id), "Bea's task bootstrap omits Ann's unsent draft").toBe(false);

    // Bea's Artifacts panel shows the task-level file, never Ann's unsent draft.
    const beaPanel = await openArtifacts(b.page);
    await expect(beaPanel.getByText(TASK_LEVEL_NAME).first()).toBeVisible({ timeout: 20_000 });
    expect.soft(await beaPanel.getByText(DRAFT_NAME).count(), "Bea's Artifacts panel omits Ann's unsent draft").toBe(0);

    // Ann's own draft restores after reload, still unsent and unbound.
    await a.page.reload();
    await expect(a.page.getByRole("heading", { name: title, exact: true })).toBeVisible({ timeout: 45_000 });
    const restoredComposerFiles = a.page.getByTestId("task-chat-composer-attachments").last();
    await expect(restoredComposerFiles).toContainText(DRAFT_NAME, { timeout: 20_000 });
    await expect(restoredComposerFiles).not.toContainText("Uploading");
    const annAfterReload = await ok<Array<{ id: string; issueCommentId: string | null }>>(a.page, "GET", `/api/issues/${task.id}/attachments`);
    expect(annAfterReload.find((row) => row.id === draft.id)?.issueCommentId).toBeNull();

    // Ann sends the message with the file. Once bound to the sent comment, Bea can read it.
    const editor = a.page.getByTestId("task-chat-composer-input").last().locator('[contenteditable="true"],textarea').first();
    await editor.fill("Here is the file now.");
    await a.page.getByTestId("task-chat-composer-send").last().click();
    await expect(a.page.getByText("Here is the file now.").first()).toBeVisible({ timeout: 20_000 });
    await expect.poll(async () => {
      const rows = await ok<Array<{ id: string; issueCommentId: string | null }>>(b.page, "GET", `/api/issues/${task.id}/attachments`);
      return rows.find((row) => row.id === draft.id)?.issueCommentId ?? null;
    }, { timeout: 20_000 }).not.toBeNull();
    const contentStatus = await b.page.evaluate(async (path) => {
      const response = await fetch(path, { credentials: "include" });
      return response.status;
    }, draft.contentPath);
    expect(contentStatus, "Bea can read the sent file").toBe(200);
    await b.page.reload();
    await expect(b.page.getByRole("heading", { name: title, exact: true })).toBeVisible({ timeout: 45_000 });
    const beaPanelAfterSend = await openArtifacts(b.page);
    await expect(beaPanelAfterSend.getByText(DRAFT_NAME).first()).toBeVisible({ timeout: 20_000 });
    await expect(beaPanelAfterSend.getByText(TASK_LEVEL_NAME).first()).toBeVisible({ timeout: 20_000 });
  } finally {
    await a.context.close();
    await b.context.close();
  }
});
