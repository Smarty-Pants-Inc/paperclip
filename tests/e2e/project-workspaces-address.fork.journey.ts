import { expect, test, type APIRequestContext, type APIResponse, type Page } from "@playwright/test";

// A person who opens a project's Workspaces stays there, also when the project is the last answer to arrive.
// Turns the instance-wide isolated-workspaces setting on, so fork-journeys.playwright.config.ts runs it alone.

const SETTINGS = "/api/instance/settings/experimental";
const SAVED_COPY = "paperclip:query-cache"; // the app's saved copy of what it last read; older than a day, it is gone

async function json(response: APIResponse) {
  expect(response.ok(), `${response.status()} ${await response.text()}`).toBe(true);
  return response.json();
}

async function seed(request: APIRequestContext) {
  const company = await json(await request.post("/api/companies", { data: { name: "Workspaces address" } }));
  const project = async (name: string, workspace?: object) =>
    await json(await request.post(`/api/companies/${company.id}/projects`, { data: { name, workspace } }));
  const menu = await project("Menu refresh", { name: "menu-site", cwd: "/tmp/menu-site", isPrimary: true });
  const signs = await project("Window signs");
  return { company, menu, signs, at: (ref: string) => `/${company.issuePrefix}/projects/${ref}` };
}

// Holds back the project's own answers while everything else the page asks for arrives. `open` is the person's step.
async function openWithProjectLast(page: Page, companyId: string, ref: string, open: () => Promise<unknown>) {
  let release = () => {};
  const held = new Promise<void>((resolve) => { release = resolve; });
  await page.route(
    (url) => url.pathname === `/api/projects/${ref}` || url.pathname === `/api/companies/${companyId}/projects`,
    async (route) => { await held; await route.continue(); },
  );
  const asked = page.waitForRequest((request) => new URL(request.url()).pathname === `/api/projects/${ref}`);
  const settings = page.waitForResponse((response) => new URL(response.url()).pathname === SETTINGS);
  await open();
  await asked;
  await (await settings).finished();
  // Two drawn frames: the page has acted on the settings.
  await page.evaluate(() => new Promise<void>((done) => requestAnimationFrame(() => requestAnimationFrame(() => setTimeout(done)))));
  release();
}

async function chooseTab(page: Page, name: string, phone: boolean) {
  if (phone) await page.getByRole("combobox", { name: "Page section" }).selectOption({ label: name });
  else await page.getByRole("tab", { name }).click();
}

let isolatedBefore = false;
test.beforeAll(async ({ request }) => {
  isolatedBefore = (await json(await request.get(SETTINGS))).enableIsolatedWorkspaces === true;
  await json(await request.patch(SETTINGS, { data: { enableIsolatedWorkspaces: true } }));
});
test.afterAll(async ({ request }) => {
  await json(await request.patch(SETTINGS, { data: { enableIsolatedWorkspaces: isolatedBefore } }));
});

for (const phone of [false, true]) {
  test.describe(phone ? "on a phone" : "on a computer", () => {
    test.use(phone
      ? { viewport: { width: 390, height: 844 }, isMobile: true, hasTouch: true }
      : { viewport: { width: 1280, height: 900 } });

    test("the Workspaces address opens Workspaces when the project arrives last", async ({ page, request }) => {
      const { company, menu, at } = await seed(request);
      const address = `${at(menu.urlKey)}/workspaces`;
      await openWithProjectLast(page, company.id, menu.urlKey, () => page.goto(address));
      await expect(page.getByRole("link", { name: "menu-site" })).toBeVisible();
      await expect(page).toHaveURL(new RegExp(`${address}$`));
    });

    test("the project's address opens the remembered Workspaces tab", async ({ page, request }) => {
      const { company, menu, at } = await seed(request);
      await page.goto(`${at(menu.urlKey)}/issues`);
      await chooseTab(page, "Workspaces", phone);
      await expect(page.getByRole("link", { name: "menu-site" })).toBeVisible();
      await page.addInitScript((prefix) => {
        for (const key of Object.keys(localStorage)) if (key.startsWith(prefix)) localStorage.removeItem(key);
      }, SAVED_COPY);
      await openWithProjectLast(page, company.id, menu.urlKey, () => page.goto(at(menu.urlKey)));
      await expect(page.getByRole("link", { name: "menu-site" })).toBeVisible();
      await expect(page).toHaveURL(new RegExp(`${at(menu.urlKey)}/workspaces$`));
    });

    test("a project without workspaces still opens its tasks", async ({ page, request }) => {
      const { company, signs, at } = await seed(request);
      await openWithProjectLast(page, company.id, signs.urlKey, () => page.goto(`${at(signs.urlKey)}/workspaces`));
      await expect(page).toHaveURL(new RegExp(`${at(signs.urlKey)}/issues$`));
    });
  });
}
