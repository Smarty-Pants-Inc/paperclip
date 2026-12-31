import type { Page } from "@playwright/test";
import { expect, test } from "./float.shared";

// The switch: the server marks the page for Float, so the browser knows it before it paints anything. Float is drawn
// over one layout, so the app's other look (the browser setting Legacy UI, turned off) stays off, whatever a browser
// saved, and nobody is offered it. The last test is for the people of the shared setup, which every journey relies on.

const looks = (page: Page) => page.evaluate(() => ({
  float: document.documentElement.hasAttribute("data-ui-float"),
  otherLook: document.documentElement.hasAttribute("data-ui-refresh"),
}));
const FLOAT_ONLY = { float: true, otherLook: false };

/** Opens an address and returns the <html> tag as the server sent it, before any script ran. */
async function openAndReadTag(page: Page, url: string) {
  const response = await page.goto(url);
  return (await response!.text()).match(/<html[^>]*>/)![0];
}

test("a person who had chosen the other look signs in and gets Float", async ({ float, baseURL }) => {
  const page = await float.visitor();
  // What this browser saved when its owner turned Legacy UI off, before the server had Float.
  // Seed this empty context once, not on navigation: losing the preference must fail the last assertion.
  await page.context().setStorageState({
    cookies: [],
    origins: [{ origin: new URL(baseURL!).origin, localStorage: [{ name: "paperclip.legacy-ui", value: "false" }] }],
  });
  expect(await openAndReadTag(page, "/auth")).toContain(" data-ui-float");
  // On the very first page only Float keeps the other look off: this browser has not heard about the short menus yet.
  expect(await looks(page)).toEqual(FLOAT_ONLY);
  await page.getByLabel("Email").fill(float.member.email);
  await page.getByLabel("Password").fill(float.member.password);
  await page.getByRole("button", { name: "Sign In", exact: true }).click();
  await expect(page).not.toHaveURL(/\/auth/, { timeout: 30_000 });

  expect(await openAndReadTag(page, float.url("/issues"))).toContain(" data-ui-float");
  await expect(page.getByRole("main")).toBeVisible({ timeout: 45_000 });
  expect(await looks(page)).toEqual(FLOAT_ONLY);
  await page.reload();
  await expect(page.getByRole("main")).toBeVisible({ timeout: 45_000 });
  expect(await looks(page)).toEqual(FLOAT_ONLY);
  // The choice is kept for the day the server turns Float off again.
  expect(await page.evaluate(() => window.localStorage.getItem("paperclip.legacy-ui"))).toBe("false");
});

test("a server administrator is not offered Legacy UI", async ({ float }) => {
  const page = await float.admin.open("/company/settings/instance/experimental");
  await expect(page.getByRole("heading", { name: "Experimental", exact: true })).toBeVisible({ timeout: 45_000 });
  // A setting further down is there, so the list has been drawn.
  await expect(page.getByRole("switch").first()).toBeVisible({ timeout: 45_000 });
  await expect(page.getByText("Legacy UI")).toHaveCount(0);
  expect(await looks(page)).toEqual(FLOAT_ONLY);
});

test("the owner, the member and the reader may do what their names say", async ({ float }, testInfo) => {
  const { company, owner, member, reader } = float;
  const tasks = `/api/companies/${company.id}/issues`;
  const task = await member.ok<{ id: string; identifier: string }>("POST", tasks, { title: "Order new cards" });
  expect(await reader.status("GET", `/api/issues/${task.id}`)).toBe(200);
  expect(await reader.status("POST", tasks, { title: "Not mine to make" })).toBe(403);
  // Who asks to join is for the owner to see and decide.
  const joining = `/api/companies/${company.id}/join-requests`;
  expect(await member.status("GET", joining)).toBe(403);
  expect(await owner.status("GET", joining)).toBe(200);
  for (const person of [owner, member, reader]) {
    const page = await person.open(`/issues/${task.identifier}`);
    await expect(page.getByRole("main").getByText("Order new cards").filter({ visible: true }).first()).toBeVisible({ timeout: 45_000 });
    // A finger on the phone, a mouse on the computer.
    expect(await page.evaluate(() => navigator.maxTouchPoints > 0)).toBe(testInfo.project.name === "phone");
  }
});
