import { test, expect, request as pwRequest, type APIRequestContext, type Page } from "@playwright/test";

/**
 * Fork e2e for the lost coverage of the first-session announcement rule:
 * upstream `tests/e2e/announcement-first-session.spec.ts:78` stops at :93 because
 * it expects "Connect apps" in the sidebar, while the fork moved that entry into
 * Settings. This spec keeps the upstream setup and assertions and reaches
 * "Connect apps" through the account menu's Settings page instead.
 */

const PORT = Number(process.env.PAPERCLIP_E2E_PORT ?? 3199);
const BASE_URL = `http://127.0.0.1:${PORT}`;
const ANNOUNCEMENT_ID = "2026-12-17-slack";
const SETTLE_WAIT_MS = 4_500; // ANNOUNCEMENT_SETTLE_MS (3 s) plus slack.
const ONE_PIXEL_PNG = Buffer.from(
  "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=",
  "base64",
);

async function createCompany(board: APIRequestContext, name: string) {
  const res = await board.post(`${BASE_URL}/api/companies`, { data: { name: `${name}-${Date.now()}` } });
  if (!res.ok()) throw new Error(`POST /api/companies → ${res.status()}: ${await res.text()}`);
  const company = await res.json();
  // A company without agents lands on "Create your first agent"; add one so the normal shell renders.
  const agentRes = await board.post(`${BASE_URL}/api/companies/${company.id}/agents`, {
    data: { name: "Chief of staff", role: "ceo", adapterType: "process", adapterConfig: { command: "true" } },
  });
  if (!agentRes.ok()) throw new Error(`POST agents → ${agentRes.status()}: ${await agentRes.text()}`);
  const agent = await agentRes.json();
  return { agentId: agent.id as string, id: company.id as string, prefix: (company.issuePrefix ?? company.prefix) as string };
}

async function createIssue(board: APIRequestContext, companyId: string, data: Record<string, unknown>) {
  const res = await board.post(`${BASE_URL}/api/companies/${companyId}/issues`, { data });
  if (!res.ok()) throw new Error(`POST issues → ${res.status()}: ${await res.text()}`);
  return res.json() as Promise<{ id: string; identifier: string; originKind: string | null }>;
}

async function mockAnnouncementFeed(page: Page, eligibleCompanies: Set<string>) {
  await page.route(url => url.pathname === "/api/announcements/current", (route) => {
    const companyId = new URL(route.request().url()).searchParams.get("companyId");
    return route.fulfill({ json: companyId && eligibleCompanies.has(companyId) ? {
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

test.describe("Announcement well (N-13, Settings entry)", () => {
  let board: APIRequestContext;
  const companyIds: string[] = [];

  test.beforeAll(async () => {
    board = await pwRequest.newContext({ baseURL: BASE_URL });
  });

  test.afterAll(async () => {
    for (const id of companyIds) await board.delete(`${BASE_URL}/api/companies/${id}`).catch(() => {});
    await board.dispose();
  });

  test.beforeEach(async ({ page }) => {
    await page.setViewportSize({ width: 1440, height: 900 });
  });

  test("Slack stays hidden until both an idle return and real task creation, with Connect apps reached through Settings", async ({ page }) => {
    const eligible = new Set<string>();
    await mockAnnouncementFeed(page, eligible);
    const company = await createCompany(board, "E2E-Chat-Onboarding");
    companyIds.push(company.id);
    const start = await board.post(`${BASE_URL}/api/companies/${company.id}/chats/${company.agentId}/onboarding`, { data: {} });
    expect(start.ok(), await start.text()).toBe(true);
    const path = `/${company.prefix}/chats/${company.agentId}`;
    const well = page.getByRole("complementary", { name: "Paperclip announcements" });
    await page.clock.install();

    // Mirrors upstream :91-92: no announcement well on initial load and on reload.
    for (const navigate of [() => page.goto(path), () => page.reload()]) {
      await Promise.all([page.waitForResponse("**/api/announcements/current"), navigate()]);
      await page.clock.fastForward(SETTLE_WAIT_MS);
      await expect(well).toHaveCount(0);
    }

    // Replaces upstream :93: "Connect apps" is reached through the account menu's
    // Settings link, then from the Settings navigation to the apps page.
    await page.getByRole("button", { name: "Open account menu" }).click();
    await page.getByRole("link", { name: "Settings", exact: true }).click();
    await expect(page).toHaveURL(new RegExp(`/${company.prefix}/company/settings$`));
    const settingsNav = page.getByRole("navigation", { name: "Settings", exact: true });
    const connectApps = settingsNav.getByRole("link", { name: "Connect apps", exact: true });
    await expect(connectApps).toHaveAttribute("href", /\/apps$/);
    await connectApps.click();
    await expect(page).toHaveURL(new RegExp(`/${company.prefix}/apps$`));
    await expect(page.getByRole("heading", { name: "Plugins" })).toBeVisible();

    // Return to the onboarding chat through the app's own history; the callbacks
    // below assume the chat page, as upstream :94-110 does.
    await page.goBack();
    await expect(page).toHaveURL(new RegExp(`/${company.prefix}/company/settings$`));
    await page.goBack();
    await expect(page).toHaveURL(new RegExp(`/${company.prefix}/chats/${company.agentId}$`));

    // Mirrors upstream :94-104: a 30-minute idle return alone shows no well;
    // the announcement read carries the company id and returns null.
    const now = await page.evaluate(() => Date.now());
    await page.clock.setSystemTime(now + 30 * 60_000);
    const returned = page.waitForResponse(response => {
      const url = new URL(response.url());
      return url.pathname === "/api/announcements/current" && url.searchParams.get("companyId") === company.id;
    });
    await page.keyboard.press("Shift");
    expect(await (await returned).json()).toBeNull();
    await page.clock.fastForward(SETTLE_WAIT_MS);
    await expect(well).toHaveCount(0);

    // Mirrors upstream :106-110: after real task creation and an eligible feed,
    // a reload shows "Connect Slack" in the well.
    await createIssue(board, company.id, { title: "Draft a launch email", status: "backlog" });
    eligible.add(company.id);
    await Promise.all([
      page.waitForResponse(response => new URL(response.url()).pathname === "/api/announcements/current"),
      page.reload(),
    ]);
    await page.clock.fastForward(SETTLE_WAIT_MS);
    await expect(well.getByRole("link", { name: "Connect Slack" })).toBeVisible();
  });
});
