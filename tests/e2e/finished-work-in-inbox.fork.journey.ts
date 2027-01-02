import path from "node:path";
import { expect, test, type APIRequestContext, type Page } from "@playwright/test";
import { json, send, setup } from "./agent-chat.shared";

// User: a person who asks an agent for work in the chat, or makes a task, and then goes away.
// What happens: the agents finish it. Nobody raises a card.
// What the person sees: the Inbox lists it under "Ready to look at" and its number counts it, until they open or archive it.
// What they don't see: the pieces agents make for themselves, and what the person finished themselves.
test.setTimeout(180_000);

const SIZES = { computer: { width: 1280, height: 900 }, phone: { width: 390, height: 844 } };

async function company(request: APIRequestContext) {
  const f = await setup(request);
  const agent = (name: string) => request.post(`/api/companies/${f.company.id}/agents`, { data: {
    name, adapterType: "process",
    adapterConfig: { command: process.execPath, args: [path.resolve("tests/e2e/fixtures/finished-work-agent.mjs")], graceSec: 1 },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
  } }).then(json);
  const helper = await agent("Helper"), worker = await agent("Builder");
  const tasks = async () => await json(await request.get(`/api/companies/${f.company.id}/issues`)) as Array<{ id: string; title: string; status: string; identifier: string }>;
  const finished = (title: string) => expect.poll(async () => (await tasks()).find(task => task.title === title)?.status, { message: title, timeout: 60_000 }).toBe("done");
  return { ...f, helper, worker, tasks, finished, inbox: `/${f.company.issuePrefix}/decisions` };
}

const ready = (page: Page) => page.getByRole("region", { name: "Ready to look at" });
const row = (page: Page, title: string) => ready(page).getByRole("listitem").filter({ hasText: title });
/** The number beside "Inbox" in the sidebar or the phone's bar. */
const badge = (page: Page) => page.getByRole("link", { name: /^Inbox/ }).first();

for (const [size, viewport] of Object.entries(SIZES)) {
  test(`${size}: finished work the person asked for waits in the Inbox until they look at it`, async ({ browser, request }, testInfo) => {
    const f = await company(request);
    const context = await browser.newContext({ viewport, ...(size === "phone" ? { isMobile: true, hasTouch: true } : {}) });
    const page = await context.newPage();
    const picture = async (label: string) => testInfo.attach(label, { body: await page.screenshot(), contentType: "image/png" });
    // After five finished tasks Paperclip asks for a star, over whatever page is open.
    await page.addLocatorHandler(page.getByRole("button", { name: "Not now" }), button => button.click());
    try {
      // An empty Inbox has no such part.
      await page.goto(f.inbox);
      await expect(page.getByText("You're caught up.")).toBeVisible({ timeout: 30_000 });
      await expect(ready(page)).toHaveCount(0);

      // Asked for in the chat, and made by hand. Then the person goes back to the Inbox.
      await page.goto(`/${f.company.issuePrefix}/chats/${f.helper.id}`);
      await send(page, `For ${f.worker.id} | Draw the garden plan with a piece | Price the greenhouse`);
      await expect(page.getByText("I have handed that out.")).toBeVisible({ timeout: 60_000 });
      await page.goto(f.inbox);
      await json(await request.post(`/api/companies/${f.company.id}/issues`, { data: { title: "Order the seeds", assigneeAgentId: f.worker.id, status: "todo" } }));
      for (const title of ["Draw the garden plan with a piece", "Piece of Draw the garden plan with a piece", "Sharpen the pencils", "Nobody asked for this", "Price the greenhouse", "Order the seeds"]) await f.finished(title);
      // Finished by the person themselves.
      const own = await json(await request.post(`/api/companies/${f.company.id}/issues`, { data: { title: "Call the nursery", status: "todo" } }));
      await json(await request.patch(`/api/issues/${own.id}`, { data: { status: "done" } }));

      // It arrives by itself, without a reload.
      await expect(ready(page).getByRole("listitem")).toHaveCount(3, { timeout: 30_000 });
      for (const title of ["Draw the garden plan with a piece", "Price the greenhouse", "Order the seeds"]) await expect(row(page, title)).toContainText("Builder finished this");
      await expect(ready(page)).not.toContainText("Piece of");
      await expect(page.getByText("You're caught up.")).toHaveCount(0);
      await expect(badge(page)).toContainText("3");
      expect(await page.evaluate(() => document.documentElement.scrollWidth - innerWidth), "nothing is wider than the screen").toBeLessThanOrEqual(0);
      await picture("ready");

      // Choosing Done once more on a task they finished themselves is no news.
      await json(await request.post(`/api/issues/${own.id}/read`, { data: {} }));
      await json(await request.patch(`/api/issues/${own.id}`, { data: { status: "done" } }));
      expect(await json(await request.get(`/api/companies/${f.company.id}/attention/finished`))).toHaveLength(3);

      // A list that can't be read says so. It never says that the person is caught up.
      await page.route("**/attention/finished", route => route.fulfill({ status: 500, json: { error: "Made-up failure" } }));
      await page.reload();
      await expect(ready(page).getByRole("alert")).toBeVisible({ timeout: 30_000 });
      await expect(page.getByText("You're caught up.")).toHaveCount(0);
      await picture("could not be read");
      await page.unroute("**/attention/finished");
      await ready(page).getByRole("button", { name: "Retry" }).click();
      await expect(ready(page).getByRole("listitem")).toHaveCount(3);
      await expect(ready(page).getByRole("alert")).toHaveCount(0);

      // A card that needs an answer comes below it, and the number counts both.
      const asking = await json(await request.post(`/api/companies/${f.company.id}/issues`, { data: { title: "Choose the fence", status: "todo" } }));
      await json(await request.post(`/api/issues/${asking.id}/interactions`, { data: { kind: "ask_user_questions", title: "Fence", continuationPolicy: "none",
        payload: { version: 1, questions: [{ id: "fence", prompt: "Which fence do you want?", selectionMode: "single", required: true,
          options: [{ id: "wood", label: "Wood" }, { id: "wire", label: "Wire" }] }] } } }));
      await expect(page.getByText("Which fence do you want?")).toBeVisible({ timeout: 30_000 });
      await expect(badge(page)).toContainText("4");
      const below = (await page.getByText("Which fence do you want?").boundingBox())!.y, list = (await ready(page).boundingBox())!;
      expect(below).toBeGreaterThan(list.y + list.height);
      await picture("ready, and a card");

      // Looking at it takes it out. Paperclip counts a task as read once its page has been drawn for a moment.
      const read = page.waitForResponse(response => /\/api\/issues\/[^/]+\/read$/.test(response.url()) && response.ok());
      await row(page, "Price the greenhouse").getByRole("link").click();
      await expect(page).toHaveURL(/\/issues\//);
      await expect(page.getByText("It is finished.").first()).toBeVisible({ timeout: 30_000 });
      await read;
      await page.goBack();
      await expect(row(page, "Order the seeds")).toBeVisible();
      await expect(row(page, "Price the greenhouse")).toHaveCount(0);
      await expect(badge(page)).toContainText("3");

      // Putting it away takes it out, and it stays away.
      await row(page, "Order the seeds").hover();
      await row(page, "Order the seeds").getByRole("button", { name: "Archive" }).click();
      await expect(row(page, "Order the seeds")).toHaveCount(0);
      await expect(badge(page)).toContainText("2");
      await page.reload();
      await expect(ready(page).getByRole("listitem")).toHaveCount(1, { timeout: 30_000 });

      // The person asks for more on the finished task itself. Finished again, it is news again.
      const greenhouse = (await f.tasks()).find(task => task.title === "Price the greenhouse")!;
      await page.goto(`/${f.company.issuePrefix}/issues/${greenhouse.identifier}`);
      await send(page, "With a second door, please.");
      await expect(page.getByText("With a second door, please.").first()).toBeVisible();
      await page.goto(f.inbox);
      await expect(row(page, "Price the greenhouse")).toBeVisible({ timeout: 60_000 });

      // The search cuts the list down, too.
      await page.getByRole("textbox", { name: "Search decisions" }).fill("garden");
      await expect(ready(page).getByRole("listitem")).toHaveCount(1);

      // The list belongs to a person: an agent's key is refused.
      const { token } = await json(await request.post(`/api/agents/${f.worker.id}/keys`, { data: { name: "Journey" } }));
      expect((await request.get(`/api/companies/${f.company.id}/attention/finished`, { headers: { Authorization: `Bearer ${token}` } })).status()).toBe(403);
    } finally {
      await context.close();
      await f.restore();
    }
  });
}
