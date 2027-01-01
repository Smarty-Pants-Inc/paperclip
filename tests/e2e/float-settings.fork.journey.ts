import type { Page, TestInfo } from "@playwright/test";
import { expect, test, type Float, type Person } from "./float.shared";
import { goTo, openTask } from "./float.ways";

// The Dashboard and the pages that have no drawing of their own, with the Float look, as a person meets them: reached
// through the app's menus, on a computer and on a phone.

const WAIT = { timeout: 45_000 };
const onPhone = (page: Page) => page.viewportSize()!.width < 768;

async function picture(page: Page, testInfo: TestInfo, name: string) {
  await page.screenshot({ path: testInfo.outputPath(`${name}.png`), fullPage: true });
}

/** The page's own title. A top bar with one step in it repeats it, so look in the page. */
const title = (page: Page, name: string) => page.getByRole("main").getByRole("heading", { level: 1, name, exact: true });

/** An agent that runs a program that does nothing. No AI is called. */
const idleAgent = (float: Float, name: string) => float.owner.ok("POST", `/api/companies/${float.company.id}/agents`, {
  name,
  role: "general",
  adapterType: "process",
  adapterConfig: { command: process.execPath, args: ["-e", ""] },
});

async function openDashboard(person: Person) {
  const page = await person.open("/inbox");
  await goTo(page, "Dashboard");
  await expect(title(page, "Dashboard")).toBeVisible(WAIT);
  return page;
}

test("Dashboard: from the menu, without agents, then with an agent and a task", async ({ float }, testInfo) => {
  const { company, owner, member, reader } = float;
  let page = await openDashboard(owner);
  // A company without agents: as today, the app lays the offer of a first agent over the empty page.
  await expect(page.getByTestId("onboarding-wizard")).toContainText("Create your first agent", WAIT);
  await picture(page, testInfo, "dashboard-first-agent");

  await idleAgent(float, "Night Baker");
  await member.ok("POST", `/api/companies/${company.id}/issues`, { title: "Order new cards" });
  await page.reload();
  await expect(page.getByRole("heading", { name: "Now", exact: true })).toBeVisible(WAIT);
  await expect(page.getByRole("heading", { name: "Last 14 days", exact: true })).toBeVisible();
  await expect(page.getByRole("main").getByText("Order new cards").first()).toBeVisible(WAIT);
  await expect(page.getByTestId("onboarding-wizard")).toHaveCount(0);
  await picture(page, testInfo, "dashboard");
  // The four numbers are one kind of card, and each date under a chart is one line.
  const cards = page.getByRole("main").locator('div.grid[class~="xl:grid-cols-4"] > div.rounded-lg, div.grid[class~="xl:grid-cols-4"] > a > div.rounded-lg');
  await expect(cards).toHaveCount(4);
  for (const card of await cards.all()) await expect(card).not.toHaveCSS("box-shadow", "none");
  const dates = await page.getByRole("main").getByText(/^\d{1,2}\/\d{1,2}$/).all();
  expect(dates.length).toBeGreaterThan(0);
  for (const date of dates) expect((await date.boundingBox())!.height).toBeLessThan(20);
  await page.getByRole("link", { name: /Tasks In Progress/ }).click();
  await expect(page).toHaveURL(/\/issues/);

  page = await openDashboard(reader);
  await expect(page.getByRole("main").getByText("Order new cards").first()).toBeVisible(WAIT);
});

test("Dashboard stands where every Float page stands", async ({ float }, testInfo) => {
  await idleAgent(float, "Night Baker"); // without an agent the offer of a first one lies over the Dashboard
  const page = await float.owner.open("/inbox");
  const phone = onPhone(page);
  // On the computer also in a smaller window, where the column begins right beside the app's sidebar.
  for (const width of phone ? [page.viewportSize()!.width] : [1440, 1024]) {
    await page.setViewportSize({ width, height: page.viewportSize()!.height });
    await goTo(page, "Dashboard");
    await expect(title(page, "Dashboard")).toBeVisible(WAIT);
    const heading = (await title(page, "Dashboard").boundingBox())!;
    if (phone) {
      expect(Math.abs(heading.x - 16)).toBeLessThanOrEqual(1);
    } else {
      // The shared column, with its own side padding; the frame of the Float look decides where that column stands.
      await expect(page.getByRole("main").locator(".fl-page")).toBeVisible();
      const column = (await page.getByRole("main").locator(".fl-page").boundingBox())!;
      expect(Math.abs(heading.x - column.x - 28)).toBeLessThanOrEqual(1);
    }
    await picture(page, testInfo, `column-${width}`);
    // Once the Inbox is a Float page too, the two titles are at the same edge and height.
    await goTo(page, "Inbox");
    await page.waitForLoadState("networkidle").catch(() => {});
    if (await title(page, "Inbox").count()) {
      const inbox = (await title(page, "Inbox").boundingBox())!;
      expect(Math.abs(heading.x - inbox.x)).toBeLessThanOrEqual(1);
      expect(Math.abs(heading.y - inbox.y)).toBeLessThanOrEqual(1);
    }
  }
});

test("A page nobody drew carries the mark for the look, and a task does not", async ({ float }, testInfo) => {
  const { company, owner, member } = float;
  await idleAgent(float, "Night Baker");
  await member.ok("POST", `/api/companies/${company.id}/issues`, { title: "Order new cards" });
  const page = await owner.open("/goals");
  const main = page.locator("#main-content");
  await expect(main.getByRole("button").first()).toBeVisible(WAIT);
  await expect(main).toHaveClass(/\bfloat-shared\b/);
  await picture(page, testInfo, "goals");
  await openTask(page, "Order new cards");
  await expect(page).toHaveURL(/\/issues\/[^/]+$/, WAIT);
  await expect(main).not.toHaveClass(/\bfloat-shared\b/);
});
