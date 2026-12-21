import { randomUUID } from "node:crypto";
import { expect, test, type APIRequestContext, type Page } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";
import { expectTaskPanelTab } from "./helpers/task-panel-tabs";

// Fork-only: removing a file or image from the task chat composer before
// sending must discard the unbound upload the composer made for this draft.
test.use({ trace: "retain-on-failure" });
test.setTimeout(120_000);

const PNG = Buffer.from(
  "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAusB9Y9l9ZkAAAAASUVORK5CYII=",
  "base64",
);
const PDF = Buffer.from("%PDF-1.4\n1 0 obj<<>>endobj\ntrailer<<>>\n%%EOF\n");

async function createTask(request: APIRequestContext, companyId: string, companyPrefix: string) {
  const task = await json(
    await request.post(`/api/companies/${companyId}/issues`, {
      data: {
        title: `Remove composer attachments ${randomUUID().slice(0, 8)}`,
        status: "todo",
        assigneeAgentId: null,
        assigneeUserId: null,
      },
    }),
  );
  return { task, route: `/${companyPrefix}/issues/${task.identifier}` };
}

async function openComposer(page: Page, route: string) {
  await page.goto(route);
  await expect(page.getByTestId("task-chat-composer-input").last()).toBeVisible({ timeout: 30_000 });
}

async function ensureArtifactsPanel(page: Page, mobile: boolean) {
  const panel = mobile
    ? page.getByTestId("mobile-task-side-panel")
    : page.locator("aside").filter({ has: page.getByRole("button", { name: "Open a new tab", exact: true }) });
  if (!(await panel.isVisible().catch(() => false))) {
    const show = page.getByRole("button", { name: "Show properties", exact: true });
    if (await show.isVisible().catch(() => false)) {
      await show.click();
    } else {
      await page.getByRole("button", { name: "More actions", exact: true }).click();
      await page.getByRole("button", { name: "Properties", exact: true }).click();
    }
  }
  const artifactsOption = page.locator('[role="option"][data-value="Artifacts"]:visible').last();
  const alreadyOnArtifacts = mobile
    ? await panel.getByRole("tabpanel", { name: "Artifacts" }).isVisible().catch(() => false)
    : await panel.getByRole("tab", { name: "Artifacts", exact: true }).isVisible().catch(() => false);
  if (!alreadyOnArtifacts) {
    if (!(await artifactsOption.isVisible().catch(() => false))) {
      await panel.getByRole("button", { name: "Open a new tab", exact: true }).click();
    }
    await page.locator('[role="option"][data-value="Artifacts"]:visible').last().click();
  }
  await expectTaskPanelTab(panel, mobile, "Artifacts");
  return panel;
}

async function closeMobilePanel(page: Page, mobile: boolean) {
  if (!mobile) return;
  await page
    .getByTestId("mobile-task-side-panel")
    .getByRole("button", { name: "Close side panel", exact: true })
    .click();
  await expect(page.getByTestId("mobile-task-side-panel")).toBeHidden();
}

async function listAttachments(request: APIRequestContext, taskId: string) {
  return json(await request.get(`/api/issues/${taskId}/attachments`)) as Promise<Array<{ id: string; originalFilename: string | null }>>;
}

for (const mobile of [false, true]) {
  test(`removing a PNG and a PDF from the task chat composer before sending discards both uploads (mobile=${mobile})`, async ({ page, request }, testInfo) => {
    await page.setViewportSize(mobile ? { width: 390, height: 844 } : { width: 1440, height: 900 });
    const f = await setup(request);
    try {
      const { task, route } = await createTask(request, f.company.id, f.company.issuePrefix);
      await openComposer(page, route);

      await page.locator('input[type="file"]').last().setInputFiles([
        { name: "remove-me.png", mimeType: "image/png", buffer: PNG },
        { name: "remove-me.pdf", mimeType: "application/pdf", buffer: PDF },
      ]);
      await expect.poll(async () => (await listAttachments(request, task.id)).map((row) => row.originalFilename).sort()).toEqual(["remove-me.pdf", "remove-me.png"]);
      await expect(page.getByText("Uploading remove-me.png…", { exact: true })).toHaveCount(0);
      await expect(page.getByText("Uploading…", { exact: true })).toHaveCount(0);
      await expect(page.getByRole("button", { name: "Remove remove-me.png", exact: true })).toBeVisible();
      await expect(page.getByRole("button", { name: "Remove remove-me.pdf", exact: true })).toBeVisible();

      const panel = await ensureArtifactsPanel(page, mobile);
      await expect(panel.getByText("remove-me.png", { exact: true }).first()).toBeVisible();
      await expect(panel.getByText("remove-me.pdf", { exact: true }).first()).toBeVisible();
      await page.screenshot({ path: testInfo.outputPath("attachments-listed-in-artifacts.png"), fullPage: true });
      await closeMobilePanel(page, mobile);

      await page.getByRole("button", { name: "Remove remove-me.png", exact: true }).click();
      await expect.poll(async () => (await listAttachments(request, task.id)).map((row) => row.originalFilename)).toEqual(["remove-me.pdf"]);
      await expect(page.getByRole("button", { name: "Remove remove-me.png", exact: true })).toHaveCount(0);

      await page.getByRole("button", { name: "Remove remove-me.pdf", exact: true }).click();
      await expect.poll(async () => (await listAttachments(request, task.id)).length).toBe(0);
      await expect(page.getByRole("button", { name: "Remove remove-me.pdf", exact: true })).toHaveCount(0);
      await expect(page.getByTestId("task-chat-composer-attachments")).toHaveCount(0);
      await expect(page.getByTestId("task-chat-composer-images")).toHaveCount(0);

      const reopened = await ensureArtifactsPanel(page, mobile);
      await expect(reopened.getByText("remove-me.png", { exact: true })).toHaveCount(0);
      await expect(reopened.getByText("remove-me.pdf", { exact: true })).toHaveCount(0);
      await expect(reopened.getByText("Add files to this task", { exact: true })).toBeVisible();
      await page.screenshot({ path: testInfo.outputPath("attachments-gone-from-artifacts.png"), fullPage: true });
    } finally {
      await f.restore();
    }
  });

  test(`removing an in-flight task chat upload discards it as soon as the upload answers (mobile=${mobile})`, async ({ page, request }, testInfo) => {
    await page.setViewportSize(mobile ? { width: 390, height: 844 } : { width: 1440, height: 900 });
    const f = await setup(request);
    try {
      const { task, route } = await createTask(request, f.company.id, f.company.issuePrefix);
      await openComposer(page, route);

      let releaseUpload!: () => void;
      const heldUpload = new Promise<void>((resolve) => {
        releaseUpload = resolve;
      });
      let sawUpload = false;
      const attachmentPosts = `**/api/companies/${f.company.id}/issues/${task.id}/attachments`;
      await page.route(attachmentPosts, async (route) => {
        if (route.request().method() === "POST" && !sawUpload) {
          sawUpload = true;
          await heldUpload;
        }
        await route.continue();
      });

      await page.locator('input[type="file"]').last().setInputFiles({
        name: "in-flight.png",
        mimeType: "image/png",
        buffer: PNG,
      });
      await expect.poll(() => sawUpload).toBe(true);
      const remove = page.getByRole("button", { name: "Remove in-flight.png", exact: true });
      await expect(remove).toBeVisible();
      await remove.click();
      await expect(remove).toHaveCount(0);

      const uploadResponse = page.waitForResponse((response) =>
        response.request().method() === "POST" &&
        response.url().includes(`/api/companies/${f.company.id}/issues/${task.id}/attachments`),
      );
      releaseUpload();
      const uploaded = await uploadResponse;
      expect(uploaded.status()).toBe(201);
      const uploadedAttachment = await uploaded.json() as { id: string };

      await expect.poll(async () => (await listAttachments(request, task.id)).length).toBe(0);
      const content = await request.get(`/api/attachments/${uploadedAttachment.id}/content`);
      expect(content.status()).toBe(404);
      await expect(page.getByTestId("task-chat-composer-images")).toHaveCount(0);

      const panel = await ensureArtifactsPanel(page, mobile);
      await expect(panel.getByText("in-flight.png", { exact: true })).toHaveCount(0);
      await page.screenshot({ path: testInfo.outputPath("in-flight-removed.png"), fullPage: true });
    } finally {
      await f.restore();
    }
  });

  test(`a restored task chat draft keeps its attachment after reload (mobile=${mobile})`, async ({ page, request }, testInfo) => {
    await page.setViewportSize(mobile ? { width: 390, height: 844 } : { width: 1440, height: 900 });
    const f = await setup(request);
    try {
      const { task, route } = await createTask(request, f.company.id, f.company.issuePrefix);
      await openComposer(page, route);
      await page.locator('input[type="file"]').last().setInputFiles({
        name: "draft-restore.png",
        mimeType: "image/png",
        buffer: PNG,
      });
      await expect.poll(async () => (await listAttachments(request, task.id)).map((row) => row.originalFilename)).toEqual(["draft-restore.png"]);
      await expect(page.getByRole("button", { name: "Remove draft-restore.png", exact: true })).toBeVisible();

      await page.reload();
      await expect(page.getByTestId("task-chat-composer-input").last()).toBeVisible({ timeout: 30_000 });
      await expect(page.getByRole("button", { name: "Remove draft-restore.png", exact: true })).toBeVisible();
      expect((await listAttachments(request, task.id)).map((row) => row.originalFilename)).toEqual(["draft-restore.png"]);
      const panel = await ensureArtifactsPanel(page, mobile);
      await expect(panel.getByText("draft-restore.png", { exact: true }).first()).toBeVisible();
      await page.screenshot({ path: testInfo.outputPath("draft-restored.png"), fullPage: true });
    } finally {
      await f.restore();
    }
  });
}
