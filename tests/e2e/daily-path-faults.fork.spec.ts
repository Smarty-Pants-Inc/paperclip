import { randomUUID } from "node:crypto";
import { expect, test, type APIRequestContext, type APIResponse } from "@playwright/test";

async function json(response: APIResponse) {
  expect(response.ok(), `${response.status()} ${await response.text()}`).toBe(true);
  return response.json();
}

async function workspace(request: APIRequestContext, name: string) {
  const { id, issuePrefix } = await json(await request.post("/api/companies", { data: { name } }));
  const root = `/api/companies/${id}`;
  await json(await request.put(`${root}/workspace-preferences/me`, { data: { coordinatorWorkspaceEnabled: true } }));
  await json(await request.put(`${root}/sidebar-preferences/me`, {
    data: { expectedUserId: "local-board", expectedPinnedNavigation: null, pinnedNavigation: ["/issues", "/decisions", "/apps"] },
  }));
  const agent = await json(await request.post(`${root}/agents`, {
    data: {
      name: "Mira",
      adapterType: "process",
      adapterConfig: { command: "/usr/bin/false" },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } },
    },
  }));
  return { id, root, prefix: issuePrefix, url: `/${issuePrefix}/issues`, agentId: agent.id as string };
}

async function openNewTask(page: import("@playwright/test").Page) {
  await page.locator("aside.coordinator-sidebar").getByRole("button", { name: "New task", exact: true }).first().click();
  const dialog = page.getByRole("dialog", { name: "New task", exact: true });
  await expect(dialog).toBeVisible();
  return dialog;
}

test.describe("desktop daily path faults", () => {
  test.use({ viewport: { width: 1280, height: 800 } });

  test("new task offers a separate title field, not only a description composer", async ({ page, request }) => {
    const company = await workspace(request, `Daily path title ${randomUUID()}`);
    await page.goto(company.url);
    const dialog = await openNewTask(page);
    await expect(dialog.getByLabel("Task title")).toBeVisible();
    await expect(dialog.getByRole("textbox", { name: "editable markdown" })).toBeVisible();
  });

  test("Enter in New task does not submit the title before the description can be typed", async ({ page, request }) => {
    const company = await workspace(request, `Daily path enter ${randomUUID()}`);
    let submitted = false;
    page.on("request", (req) => {
      if (req.method() === "POST" && new URL(req.url()).pathname === `/api/companies/${company.id}/issues`) submitted = true;
    });
    await page.goto(company.url);
    const dialog = await openNewTask(page);
    const editor = dialog.getByRole("textbox", { name: "editable markdown" });
    await editor.click();
    await page.keyboard.type("Spring flyer draft", { delay: 10 });
    await page.keyboard.press("Enter");
    await expect(dialog).toBeVisible({ timeout: 2_000 });
    expect(submitted).toBe(false);
    await expect(editor).toHaveText("Spring flyer draft");
  });

});

test.describe("phone daily path faults", () => {
  test.use({ viewport: { width: 393, height: 852 }, isMobile: true, hasTouch: true });

  test("More workspace pages flyout stays inside the 393x852 viewport", async ({ page, request }) => {
    const company = await workspace(request, `Daily path phone more ${randomUUID()}`);
    await json(await request.put(`/api/companies/${company.id}/sidebar-preferences/me`, {
      data: {
        expectedUserId: "local-board",
        expectedPinnedNavigation: ["/issues", "/decisions", "/apps"],
        pinnedNavigation: ["new-task", "/search", "/issues", "/decisions", "/projects", "/apps", "/settings"],
      },
    }));
    await page.goto(company.url);
    await page.getByRole("button", { name: "Open sidebar" }).tap();
    await page.getByRole("button", { name: "More workspace pages" }).tap();
    const flyout = page.locator('[role="dialog"][aria-label="More workspace pages"]');
    await expect(flyout).toBeVisible();
    await expect.poll(async () => {
      const bounds = await flyout.boundingBox();
      return bounds ? Math.round(bounds.y) : null;
    }, { timeout: 3_000 }).toBeGreaterThanOrEqual(0);
    const box = (await flyout.boundingBox())!;
    expect(box.y, "flyout top is inside the viewport").toBeGreaterThanOrEqual(0);
    expect(box.y + box.height, "flyout bottom is inside the viewport").toBeLessThanOrEqual(852);
  });
});
