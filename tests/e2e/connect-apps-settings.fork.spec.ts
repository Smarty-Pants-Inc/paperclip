import { expect, test, type APIRequestContext, type Page } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

// "Connect apps" lives in Settings, right after "Connections". Case 3 covers upstream's
// "Announcement well (N-13) › Slack stays hidden until both an idle return and real task creation".
const ANNOUNCEMENT_ID = "2026-12-17-slack";
const SETTLE_WAIT_MS = 4_500; // The well's 3 s settle time plus slack.
const ONE_PIXEL_PNG = Buffer.from(
  "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=",
  "base64",
);
const after = (labels: string[], name: string) => labels[labels.indexOf(name) + 1];

async function openSettings(page: Page, viaPhoneMenu: boolean) {
  if (viaPhoneMenu) await page.getByRole("button", { name: "Open sidebar" }).click();
  await page.getByRole("button", { name: "Open account menu" }).click();
  await page.getByRole("link", { name: "Settings", exact: true }).click();
}

async function expectAppsPage(page: Page, prefix: string) {
  await expect(page).toHaveURL(new RegExp(`/${prefix}/apps$`));
  await expect(page.getByRole("heading", { name: "Plugins" })).toBeVisible();
}

// Upstream's own feed fake: a TEST server cannot serve a TEST announcement.
async function mockAnnouncementFeed(page: Page, eligible: Set<string>) {
  await page.route((url) => url.pathname === "/api/announcements/current", (route) => {
    const companyId = new URL(route.request().url()).searchParams.get("companyId");
    return route.fulfill({ json: companyId && eligible.has(companyId) ? {
      id: ANNOUNCEMENT_ID,
      eyebrow: "Introducing Slack",
      title: "Chat with any agent in Slack",
      description: "Mention your agents in Slack and follow the work in Paperclip.",
      image: { path: `assets/${"a".repeat(64)}.png`, alt: "Two Paperclip agents chatting in Slack." },
      primaryAction: { kind: "route", label: "Connect Slack", path: "/apps" },
    } : null });
  });
  await page.route(`**/api/announcements/${ANNOUNCEMENT_ID}/image`, (route) =>
    route.fulfill({ contentType: "image/png", body: ONE_PIXEL_PNG }));
  await page.route(`**/api/announcements/${ANNOUNCEMENT_ID}/dismiss`, (route) => route.fulfill({ status: 204 }));
  await page.route("**/api/workspace-preferences/me", (route) => route.fulfill({ json: {
    userId: "local-board", coordinatorWorkspaceEnabled: false, updatedAt: null,
  } }));
}

async function withCompany(request: APIRequestContext, run: (f: Awaited<ReturnType<typeof setup>>) => Promise<void>) {
  const f = await setup(request);
  try { await run(f); } finally { await f.restore(); await request.delete(`/api/companies/${f.company.id}`).catch(() => {}); }
}

test.describe("Connect apps in Settings", () => {
  test("desktop: Settings lists Connect apps right after Connections and opens the company's apps page", async ({ page, request }) => {
    await page.setViewportSize({ width: 1440, height: 900 });
    await withCompany(request, async (f) => {
      await page.goto(f.route);
      await expect(page.getByRole("button", { name: "Open account menu" })).toBeVisible();
      await expect.soft(page.getByRole("link", { name: "Connect apps", exact: true })).toHaveCount(0);
      await openSettings(page, false);
      const settings = page.getByRole("navigation", { name: "Settings", exact: true });
      await expect(settings.getByRole("link", { name: "Connections", exact: true })).toBeVisible();
      const labels = (await settings.getByRole("link").allInnerTexts()).map((text) => text.trim());
      expect(after(labels, "Connections")).toBe("Connect apps");
      await settings.getByRole("link", { name: "Connect apps", exact: true }).click();
      await expectAppsPage(page, f.company.issuePrefix);
    });
  });

  test("phone: the settings picker offers Connect apps right after Connections and opens the company's apps page", async ({ page, request }) => {
    await page.setViewportSize({ width: 390, height: 844 });
    await withCompany(request, async (f) => {
      await page.goto(f.route);
      await openSettings(page, true);
      const picker = page.getByRole("combobox", { name: "Page section" });
      await expect(picker.locator("option", { hasText: "Connections" })).toHaveCount(1);
      const labels = (await picker.locator("option").allTextContents()).map((text) => text.trim());
      expect(after(labels, "Connections")).toBe("Connect apps");
      await picker.selectOption({ label: "Connect apps" });
      await expectAppsPage(page, f.company.issuePrefix);
    });
  });

  test("announcement: Slack stays hidden until both an idle return and real task creation, with Connect apps reached through Settings", async ({ page, request }) => {
    await page.setViewportSize({ width: 1440, height: 900 });
    const eligible = new Set<string>();
    await mockAnnouncementFeed(page, eligible);
    const company = await json(await request.post("/api/companies", { data: { name: `E2E-Connect-Apps-${Date.now()}` } }));
    try {
      // A company without agents lands on "Create your first agent"; add one so the normal shell renders.
      const agent = await json(await request.post(`/api/companies/${company.id}/agents`, {
        data: { name: "Chief of staff", role: "ceo", adapterType: "process", adapterConfig: { command: "true" } },
      }));
      await json(await request.post(`/api/companies/${company.id}/chats/${agent.id}/onboarding`, { data: {} }));
      const path = `/${company.issuePrefix}/chats/${agent.id}`;
      const well = page.getByRole("complementary", { name: "Paperclip announcements" });
      await page.clock.install();
      for (const navigate of [() => page.goto(path), () => page.reload()]) {
        await Promise.all([page.waitForResponse("**/api/announcements/current"), navigate()]);
        await page.clock.fastForward(SETTLE_WAIT_MS);
        await expect(well).toHaveCount(0);
      }
      await openSettings(page, false);
      await expect(page.getByRole("navigation", { name: "Settings", exact: true })
        .getByRole("link", { name: "Connect apps", exact: true })).toHaveAttribute("href", /\/apps$/);
      await page.getByRole("link", { name: "Back to app" }).click();
      await page.getByRole("link", { name: "Chat", exact: true }).click();
      await page.getByRole("link", { name: "Open chat with Chief of staff" }).click();
      await expect(page).toHaveURL(new RegExp(`/${company.issuePrefix}/chats/[^/]+$`));
      const now = await page.evaluate(() => Date.now());
      await page.clock.setSystemTime(now + 30 * 60_000);
      const returned = page.waitForResponse((response) => {
        const url = new URL(response.url());
        return url.pathname === "/api/announcements/current" && url.searchParams.get("companyId") === company.id;
      });
      await page.keyboard.press("Shift");
      expect(await (await returned).json()).toBeNull();
      await page.clock.fastForward(SETTLE_WAIT_MS);
      await expect(well).toHaveCount(0);
      await json(await request.post(`/api/companies/${company.id}/issues`, { data: { title: "Draft a launch email", status: "backlog" } }));
      eligible.add(company.id);
      await Promise.all([page.waitForResponse((r) => new URL(r.url()).pathname === "/api/announcements/current"), page.reload()]);
      await page.clock.fastForward(SETTLE_WAIT_MS);
      await expect(well.getByRole("link", { name: "Connect Slack" })).toBeVisible();
    } finally {
      await request.delete(`/api/companies/${company.id}`).catch(() => {});
    }
  });
});
