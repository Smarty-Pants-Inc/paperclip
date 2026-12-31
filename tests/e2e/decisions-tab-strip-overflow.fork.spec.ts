import { expect, test, type APIRequestContext, type APIResponse } from "@playwright/test";

async function json(response: APIResponse) {
  expect(response.ok(), `${response.status()} ${await response.text()}`).toBe(true);
  return response.json();
}

async function seedForYouItem(request: APIRequestContext, companyId: string) {
  return await json(await request.post(`/api/companies/${companyId}/issues`, {
    data: { title: "Made-up blocked task that needs a decision", status: "blocked" },
  }));
}

test.describe("decisions tab strip at phone widths", () => {
  test.use({ isMobile: true, hasTouch: true });

  for (const viewport of [
    { width: 375, height: 812 },
    { width: 393, height: 852 },
    { width: 440, height: 956 },
  ]) {
    test(`keeps the decisions page inside a ${viewport.width}px viewport`, async ({ page, request }) => {
      const company = await json(await request.post("/api/companies", {
        data: { name: `Decisions tab strip ${viewport.width}` },
      }));
      const { coordinatorWorkspaceEnabled } = await json(await request.get("/api/workspace-preferences/me"));
      try {
        await json(await request.put(`/api/companies/${company.id}/workspace-preferences/me`, {
          data: { coordinatorWorkspaceEnabled: false },
        }));
        const task = await seedForYouItem(request, company.id);
        await page.setViewportSize(viewport);
        await page.goto(`/${company.issuePrefix}/decisions`);
        await expect(page.locator("[data-attention-row]").filter({ hasText: task.title })).toBeVisible();
        const tabList = page.locator('div[data-slot="tabs-list"]');
        await expect(tabList).toBeVisible();
        await expect(tabList.getByRole("tab", { name: /^For you/ })).toHaveAttribute("aria-selected", "true");

        const overflow = await page.evaluate(() => ({
          scrollWidth: document.documentElement.scrollWidth,
          innerWidth: window.innerWidth,
        }));
        expect(overflow.scrollWidth, `${overflow.scrollWidth}px page is wider than ${overflow.innerWidth}px viewport`)
          .toBeLessThanOrEqual(overflow.innerWidth);

        const tabRight = await tabList.evaluate((element) => element.getBoundingClientRect().right);
        expect(tabRight, "the tab strip must fit inside the viewport").toBeLessThanOrEqual(viewport.width);

        const everyone = tabList.getByRole("tab", { name: /^Everyone/ });
        await expect(everyone).toBeAttached();
        await tabList.evaluate((element) => {
          element.scrollLeft = element.scrollWidth;
        });
        await expect.poll(() => page.evaluate(() => window.scrollX)).toBe(0);
        await expect(everyone).toBeInViewport({ ratio: 0.99 });
      } finally {
        await request.put(`/api/companies/${company.id}/workspace-preferences/me`, {
          data: { coordinatorWorkspaceEnabled },
        }).catch(() => undefined);
        await request.delete(`/api/companies/${company.id}`).catch(() => undefined);
      }
    });
  }
});

test("the For you tab strip is unchanged in the desktop decisions layout", async ({ page, request }) => {
  const company = await json(await request.post("/api/companies", {
    data: { name: "Decisions tab strip desktop" },
  }));
  const { coordinatorWorkspaceEnabled } = await json(await request.get("/api/workspace-preferences/me"));
  try {
    await json(await request.put(`/api/companies/${company.id}/workspace-preferences/me`, {
      data: { coordinatorWorkspaceEnabled: false },
    }));
    const task = await seedForYouItem(request, company.id);
    await page.setViewportSize({ width: 1440, height: 900 });
    await page.goto(`/${company.issuePrefix}/decisions`);
    await expect(page.locator("[data-attention-row]").filter({ hasText: task.title })).toBeVisible();
    const tabList = page.locator('div[data-slot="tabs-list"]');
    await expect(tabList).toBeVisible();
    const overflow = await page.evaluate(() => ({
      scrollWidth: document.documentElement.scrollWidth,
      innerWidth: window.innerWidth,
    }));
    expect(overflow.scrollWidth).toBeLessThanOrEqual(overflow.innerWidth);
    const geometry = await tabList.evaluate((element) => {
      const rect = element.getBoundingClientRect();
      return {
        width: rect.width,
        left: rect.left,
        scrollWidth: element.scrollWidth,
        clientWidth: element.clientWidth,
      };
    });
    expect(geometry.width).toBeLessThanOrEqual(overflow.innerWidth);
    expect(geometry.scrollWidth).toBeLessThanOrEqual(geometry.clientWidth);
    for (const tab of await tabList.getByRole("tab").all()) {
      await expect(tab).toBeInViewport({ ratio: 1 });
    }
  } finally {
    await request.put(`/api/companies/${company.id}/workspace-preferences/me`, {
      data: { coordinatorWorkspaceEnabled },
    }).catch(() => undefined);
    await request.delete(`/api/companies/${company.id}`).catch(() => undefined);
  }
});
