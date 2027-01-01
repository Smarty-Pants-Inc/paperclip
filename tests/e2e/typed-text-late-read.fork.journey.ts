import { expect, test, type APIResponse, type Page, type Request } from "@playwright/test";

/**
 * The classic task page. A title or a text that was typed and not yet saved comes back after a reload, and the page
 * first asks the server what stands there now. The person goes on typing and saves while that question is out. Its
 * answer is older than their words, so it must not take their place on the page.
 *
 * Serial: the classic task page is a setting of the whole instance, together with the person's own choice of the
 * classic workspace.
 */
test.describe.configure({ timeout: 90_000 });
test.use({ serviceWorkers: "block" });

async function json(response: APIResponse) {
  expect(response.ok(), `${response.url()}: ${response.status()} ${await response.text()}`).toBe(true);
  return response.json();
}

const frames = (page: Page) => page.evaluate(async () => {
  for (let frame = 0; frame < 10; frame += 1) await new Promise((resolve) => requestAnimationFrame(resolve));
});

const header = (page: Page) => page.getByTestId("issue-detail-header");

const fields = [
  {
    name: "title",
    before: "Agenda for Monday",
    halfTyped: "Agenda for the",
    meant: "Agenda for the planning day",
    box: (page: Page) => header(page).locator("textarea"),
    open: (page: Page) => header(page).getByRole("heading", { name: "Agenda for Monday", exact: true }).click(),
    save: async (page: Page) => page.keyboard.press("Enter"),
    shown: (page: Page) => header(page).getByRole("heading"),
  },
  {
    name: "description",
    before: "Notes so far.",
    halfTyped: "Notes so far. Also",
    meant: "Notes so far. Also bring the numbers.",
    box: (page: Page) => page.getByRole("main").locator('[contenteditable="true"]').filter({ hasText: "Notes so far." }),
    open: (page: Page) => page.getByRole("main").getByText("Notes so far.", { exact: true }).click(),
    // A click outside the text ends the edit.
    save: async (page: Page) => header(page).getByRole("heading").click({ position: { x: 1, y: 1 } }),
    shown: (page: Page) => page.getByRole("main").locator(".paperclip-edit-in-place-content").first(),
  },
] as const;

for (const field of fields) {
  test(`a late answer leaves the ${field.name} typed since it was asked`, async ({ page, request }) => {
    const settings = await json(await request.get("/api/instance/settings/experimental"));
    await json(await request.patch("/api/instance/settings/experimental", { data: { enableClassicTaskInterface: true } }));
    const company = await json(await request.post("/api/companies", { data: { name: `Late read ${field.name} ${Date.now()}` } }));
    const preference = await json(await request.get("/api/workspace-preferences/me"));
    const chooseWorkspace = (coordinatorWorkspaceEnabled: boolean) => request.put(
      `/api/companies/${company.id}/workspace-preferences/me`, { data: { coordinatorWorkspaceEnabled } });
    let release = () => {};
    try {
      await json(await chooseWorkspace(false));
      const issue = await json(await request.post(`/api/companies/${company.id}/issues`, {
        data: { title: fields[0].before, description: fields[1].before, status: "backlog" },
      }));
      const stored = async () => (await json(await request.get(`/api/issues/${issue.id}`)))[field.name] as string;

      // First visit: the person types, no save gets through, and the page is reloaded.
      let cut = true;
      let quiet = false;
      let reading = 0;
      let holdNextRead = false;
      let asked!: () => void;
      const question = new Promise<void>((resolve) => { asked = resolve; });
      const answer = new Promise<void>((resolve) => { release = resolve; });
      let restoredRead: Request | undefined;
      const thisTask = (url: URL) => [issue.id, issue.identifier].some((ref) => url.pathname === `/api/issues/${ref}`);
      await page.route(thisTask, async (route) => {
        const sent = route.request();
        if (sent.method() === "PATCH" && cut) return route.abort("connectionreset");
        // The page reads the task by the name in its address. The question about a restored draft asks by id.
        const url = new URL(sent.url());
        if (sent.method() === "GET" && holdNextRead && url.pathname.endsWith(issue.id) && url.search === "?view=core") {
          holdNextRead = false;
          const old = await route.fetch(); // The server answers now, with what it has now. The page gets it later.
          restoredRead = sent;
          asked();
          await answer;
          return route.fulfill({ response: old });
        }
        if (sent.method() !== "GET") return route.continue();
        // From here on a read would only mend what the late answer broke, before anybody looks.
        if (quiet) return;
        reading += 1;
        try {
          await route.fulfill({ response: await route.fetch() });
        } catch {
          // The page gave this read up.
        } finally {
          reading -= 1;
        }
      });
      await page.goto(`/${company.issuePrefix}/issues/${issue.identifier}`);
      await field.open(page);
      await field.box(page).click();
      await page.keyboard.press("ControlOrMeta+a");
      await page.keyboard.type(field.halfTyped);
      await expect.poll(() => page.evaluate((text) => Object.entries(localStorage)
        .some(([key, value]) => key.startsWith("paperclip:inline-draft:") && value.includes(text)), field.halfTyped)).toBe(true);

      page.once("framenavigated", () => { holdNextRead = true; });
      await page.reload();
      await question;
      cut = false;

      // Second visit: the words are back, the question is out, and the person finishes the sentence and saves.
      const box = field.name === "title" ? field.box(page)
        : page.getByRole("main").locator('[contenteditable="true"]').filter({ hasText: field.halfTyped });
      await expect(box).toBeVisible();
      await box.click();
      await page.keyboard.press("ControlOrMeta+a");
      await page.keyboard.type(field.meant);
      await field.save(page);
      await expect.poll(stored).toBe(field.meant);
      await expect(field.shown(page)).toHaveText(field.meant);
      // The reads that follow a save have to be through: one still out would bring the new words back by itself.
      quiet = true;
      await expect.poll(() => reading).toBe(0);

      const lateAnswer = page.waitForResponse((response) => response.request() === restoredRead);
      release();
      await (await lateAnswer).finished();
      await frames(page);
      await expect(field.shown(page)).toHaveText(field.meant, { timeout: 1_000 });
      expect(await stored()).toBe(field.meant);
    } finally {
      release();
      await chooseWorkspace(preference.coordinatorWorkspaceEnabled !== false);
      await request.patch("/api/instance/settings/experimental", { data: { enableClassicTaskInterface: settings.enableClassicTaskInterface === true } });
      await request.patch(`/api/companies/${company.id}`, { data: { status: "archived" } });
    }
  });
}
