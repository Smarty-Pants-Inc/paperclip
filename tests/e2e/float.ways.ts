import type { Page } from "@playwright/test";
import { expect } from "./float.shared";

// The ways through the app that more than one Float journey takes. Each piece changes some of them, so they stand here
// once: a journey says where it goes, not how the app looks on the way.

const narrow = (page: Page) => page.viewportSize()!.width < 768;
const bar = (page: Page) => page.getByRole("navigation", { name: "Mobile navigation" });
const LOAD = { timeout: 45_000 };
/** A name as a pattern takes it. */
const plain = (name: string) => name.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");

/** From a sidebar that is in view. Today's keeps some pages behind "More workspace pages", the short one shows them all. */
async function fromSidebar(page: Page, name: RegExp) {
  const link = page.getByRole("navigation", { name: "Workspace navigation" }).getByRole("link", { name }).first();
  const more = page.getByRole("button", { name: "More workspace pages" });
  await expect(link.or(more).first()).toBeVisible(LOAD);
  if (await link.isVisible()) return link.click();
  await more.click();
  await link.or(page.getByLabel("More workspace pages").getByRole("link", { name })).first().click();
}

/** One of the app's places, by its name: from the sidebar on a computer, from the bar or the panel behind it on a phone. */
export async function goTo(page: Page, place: "Inbox" | "Projects" | "Tasks" | "Agents" | "Routines" | "Dashboard") {
  const name = new RegExp(`^${place}(,|$)`); // the bar and the sidebar add what waits: "Inbox, 1 wait for you"
  if (!narrow(page)) return fromSidebar(page, name);
  // Until Float's own bar is there, a phone has the sidebar as a drawer.
  const ours = bar(page).locator(".fl-place-name").first();
  const drawer = page.getByRole("button", { name: "Open sidebar" });
  await expect(ours.or(drawer).first()).toBeVisible(LOAD);
  if (!(await ours.count())) {
    await drawer.click();
    return fromSidebar(page, name);
  }
  const onBar = bar(page).getByRole("link", { name });
  if (await onBar.count()) return onBar.click();
  await bar(page).getByRole("button", { name: /^More/ }).click();
  // Until the person's own places have arrived all of them stand in the panel, and then theirs go onto the bar.
  await onBar.or(page.getByRole("dialog", { name: "More", exact: true }).getByRole("link", { name })).first().click();
}

/**
 * The way back to the list a page belongs to: in the line at the top on a computer, the button at the top left on a phone.
 * Not by its role, because an open window hides it from readers, and a test may want to press it even then.
 */
export const backTo = (page: Page, list: string) => narrow(page) ? page.locator(".fl-where[data-back]")
  : page.locator('a[data-slot="breadcrumb-link"]').filter({ hasText: new RegExp(`^${list}$`) });

/** The settings: from the person's own menu on a computer, from the panel behind the bar on a phone. */
export async function goToSettings(page: Page) {
  if (narrow(page)) {
    await bar(page).getByRole("button", { name: /^More/ }).click(LOAD);
    await page.getByRole("dialog", { name: "More", exact: true }).getByRole("link", { name: "Settings" }).click();
  } else {
    await page.getByRole("button", { name: "Open account menu" }).filter({ visible: true }).click(LOAD);
    await page.getByRole("dialog", { name: "Account" }).getByRole("link", { name: "Settings", exact: true }).click();
  }
}

/** Sends off the open window for a new task, whatever its button is called: it says "Start" when an agent begins at once. */
export async function sendNewTask(page: Page) {
  await page.getByRole("dialog", { name: /^New (sub-)?task$/ }).getByRole("button", { name: /^(Create task|Create|Start)$/ }).click();
}

/** Opens a project from the list of projects. In Float's own list a line opens in place first; today's leads there at once. */
export async function openProject(page: Page, name: string) {
  await goTo(page, "Projects");
  const main = page.getByRole("main");
  const row = main.getByTestId("float-project-row").filter({ hasText: name });
  const link = main.getByRole("link", { name: new RegExp(`^${plain(name)}`) }).first();
  await expect(row.or(link).first()).toBeVisible(LOAD);
  if (!(await row.count())) return link.click();
  await row.locator("button[aria-expanded]").click();
  await row.getByRole("link", { name: "Open project" }).click();
}

/** Opens a task from the list of tasks. */
export async function openTask(page: Page, title: string) {
  await goTo(page, "Tasks");
  await page.getByRole("main").getByRole("link", { name: new RegExp(plain(title)) }).first().click(LOAD);
}
// Proof only: this line makes the file an edited one.
