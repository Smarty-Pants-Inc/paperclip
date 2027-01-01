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

const VIEWPORTS = [
  { width: 375, height: 812 },
  { width: 393, height: 852 },
] as const;

const PIN_SETS = [
  // More omits pinned destinations. Pinning Settings leaves Audit last.
  { label: "7 pins", pins: ["new-task", "/search", "/issues", "/decisions", "/projects", "/apps", "/settings"], last: "Audit", route: "activity" },
  { label: "3 pins", pins: ["/issues", "/decisions", "/apps"], last: "Settings", route: "company/settings" },
] as const;

test.describe("phone daily path faults", () => {
  for (const viewport of VIEWPORTS) {
    test.describe(`${viewport.width}x${viewport.height}`, () => {
      test.use({ viewport, isMobile: true, hasTouch: true });

      for (const { label, pins, last, route } of PIN_SETS) {
        test(`More workspace pages flyout scrolls to its last destination with ${label}`, async ({ page, request }) => {
          const company = await workspace(request, `Daily path phone more ${randomUUID()}`);
          await json(await request.put(`/api/companies/${company.id}/sidebar-preferences/me`, {
            data: {
              expectedUserId: "local-board",
              expectedPinnedNavigation: ["/issues", "/decisions", "/apps"],
              pinnedNavigation: [...pins],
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
          const viewportSize = page.viewportSize()!;
          expect(box.y, "flyout top is inside the viewport").toBeGreaterThanOrEqual(0);
          expect(box.y + box.height, "flyout bottom is inside the viewport").toBeLessThanOrEqual(viewportSize.height);
          expect(box.x, "flyout left is inside the viewport").toBeGreaterThanOrEqual(0);
          expect(box.x + box.width, "flyout right is inside the viewport").toBeLessThanOrEqual(viewportSize.width);

          const scroll = await flyout.evaluate(el => ({ scrollHeight: el.scrollHeight, clientHeight: el.clientHeight }));
          expect(scroll.scrollHeight, "flyout has destinations below its visible edge").toBeGreaterThan(scroll.clientHeight);
          await flyout.hover();
          await page.mouse.wheel(0, scroll.scrollHeight);
          await expect.poll(
            () => flyout.evaluate(el => Math.ceil(el.scrollTop + el.clientHeight) >= el.scrollHeight - 1),
            { timeout: 3_000 },
          ).toBe(true);
          expect(await flyout.evaluate(el => el.scrollTop), "scroll moved the flyout to its end").toBeGreaterThan(0);

          const lastDestination = flyout.getByRole("link").last();
          await expect(flyout.getByRole("link", { name: "Settings", exact: true })).toHaveCount(last === "Settings" ? 1 : 0);
          await expect(lastDestination).toHaveAccessibleName(last);
          await expect(lastDestination).toBeVisible();
          await expect(lastDestination).toBeInViewport({ ratio: 1 });
          const lastBox = (await lastDestination.boundingBox())!;
          expect(lastBox.y, "last destination top is inside the viewport").toBeGreaterThanOrEqual(0);
          expect(lastBox.y + lastBox.height, "last destination bottom is inside the viewport").toBeLessThanOrEqual(viewportSize.height);
          expect(lastBox.x, "last destination left is inside the viewport").toBeGreaterThanOrEqual(0);
          expect(lastBox.x + lastBox.width, "last destination right is inside the viewport").toBeLessThanOrEqual(viewportSize.width);
          expect(lastBox.y, "last destination top is inside the flyout").toBeGreaterThanOrEqual(box.y);
          expect(lastBox.y + lastBox.height, "last destination bottom is inside the flyout").toBeLessThanOrEqual(box.y + box.height);

          await lastDestination.tap();
          await expect(page).toHaveURL(new RegExp(`/${company.prefix}/${route}$`));
        });
      }
    });
  }
});
