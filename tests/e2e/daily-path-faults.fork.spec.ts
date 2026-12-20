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
