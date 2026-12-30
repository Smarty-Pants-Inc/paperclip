import path from "node:path";
import { expect, test, type APIRequestContext, type Page } from "@playwright/test";
import { json } from "./agent-chat.shared";

// Fork journey. An agent finishes its task while its own question is open. The person's answer opens the task again, so the question stays in their Inbox as a
// current card, not folded away as stale. It isn't there when the answer would start nothing: the person has closed the task themselves, or given it away, or the agent is retired.
// Real server, real runs of a scripted agent (fixtures/finished-task-question-agent.mjs), real browser. No model, no outside service.
// Run: pnpm exec playwright test --config tests/e2e/fork-journeys.playwright.config.ts finished-task-question
test.setTimeout(180_000);
const TITLE = "Paint the gate";
const DEVICES = { desktop: { width: 1280, height: 900 }, phone: { width: 390, height: 844 } };

async function setup(request: APIRequestContext, page: Page) {
  const company = await json(await request.post("/api/companies", { data: { name: `Finished with a question ${Date.now()}` } }));
  const preferences = await json(await request.get("/api/workspace-preferences/me"));
  await page.route("**/api/workspace-preferences/me", route => route.fulfill({ json: { ...preferences, coordinatorWorkspaceEnabled: true } }));
  const hire = (name: string) => request.post(`/api/companies/${company.id}/agents`, { data: { name, role: "engineer", adapterType: "process",
    adapterConfig: { command: process.execPath, args: [path.resolve("tests/e2e/fixtures/finished-task-question-agent.mjs")], graceSec: 1 },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } } }).then(json);
  const gardener = await hire("Gardener");
  const order = async (description: string) => {
    const task = await json(await request.post(`/api/companies/${company.id}/issues`, { data: { title: TITLE, description, status: "todo", assigneeAgentId: gardener.id } }));
    const status = async () => (await json(await request.get(`/api/issues/${task.id}`))).status as string;
    const questions = async () => (await json(await request.get(`/api/issues/${task.id}/interactions`)) as Array<{ status: string }>).map(question => question.status);
    const runs = async () => (await json(await request.get(`/api/companies/${company.id}/heartbeat-runs?agentId=${gardener.id}&limit=50`)) as unknown[]).length;
    const atRest = () => expect.poll(async () => (await json(await request.get(`/api/companies/${company.id}/heartbeat-runs?agentId=${gardener.id}&limit=50`)) as Array<{ status: string }>)
      .filter(run => ["queued", "running", "scheduled_retry"].includes(run.status)).length, { timeout: 60_000 }).toBe(0);
    await expect.poll(questions, { timeout: 60_000 }).toEqual(["pending"]);
    return { page: `/${company.issuePrefix}/issues/${task.identifier}`, status, questions, runs, atRest,
      write: async (body: string) => json(await request.post(`/api/issues/${task.id}/comments`, { data: { body } })),
      change: async (values: object) => json(await request.patch(`/api/issues/${task.id}`, { data: values })),
      replies: async () => (await json(await request.get(`/api/issues/${task.id}/comments`)) as Array<{ authorAgentId: string | null; body: string }>).filter(comment => comment.authorAgentId).map(comment => comment.body) };
  };
  const manage = async (agentId: string, reportsTo: string | null) => json(await request.patch(`/api/agents/${agentId}`, { data: { reportsTo } }));
  const retire = async (agentId: string) => json(await request.post(`/api/agents/${agentId}/terminate`, { data: {} }));
  return { gardener: gardener.id as string, hire, manage, retire, order, inbox: `/${company.issuePrefix}/decisions` };
}

const card = (page: Page) => page.locator("[data-attention-card]").filter({ hasText: TITLE });
/** The Inbox has loaded and holds nothing for the person, not even folded away. */
async function expectEmptyInbox(page: Page) {
  await expect(page.getByRole("heading", { name: /nothing|all clear|caught up/i }).or(page.getByText(/nothing needs you|all clear|caught up/i)).first()).toBeVisible({ timeout: 30_000 });
  await expect(card(page)).toHaveCount(0);
  await expect(page.getByText(/^Stale/)).toHaveCount(0);
}

for (const [device, viewport] of Object.entries(DEVICES)) {
  const phone = device === "phone";
  test.describe(device, () => {
    test.use({ viewport, hasTouch: phone, isMobile: phone });

    for (const remark of [false, true]) {
      test(`the agent finishes its task with its question open${remark ? ", after the person's remark" : ""}: the person answers it in the Inbox, and the agent goes on (${device})`, async ({ page, request }, info) => {
        const f = await setup(request, page);
        const task = await f.order(remark ? "Ask for the colour." : "Ask for the colour. Finish at once.");
        if (remark) await task.write("I've bought the paint. Please hand it in.");
        await expect.poll(task.status, { timeout: 60_000 }).toBe("done");
        await task.atRest();
        expect(await task.questions()).toEqual(["pending"]);

        await page.goto(f.inbox);
        await expect(card(page)).toBeVisible({ timeout: 30_000 });
        await expect(card(page)).toContainText("Which colour does the gate get?");
        await expect(page.locator("[data-attention-stale]")).toHaveCount(0);
        await expect(page.getByText(/^Stale/)).toHaveCount(0);
        await page.screenshot({ path: info.outputPath("1-open.png") });

        await card(page).getByRole("radio", { name: /Blue/ }).or(card(page).getByRole("button", { name: /^Blue/ })).first().click();
        await page.screenshot({ path: info.outputPath("2-chosen.png") });
        await card(page).getByRole("button", { name: /^(Submit|Send|Answer)/ }).first().click();
        await expect(card(page)).toHaveCount(0, { timeout: 30_000 });
        // The answer has opened the task again: the agent takes it up once and finishes.
        await expect.poll(task.replies, { timeout: 60_000 }).toEqual(["The gate gets blue."]);
        await expect.poll(task.status, { timeout: 60_000 }).toBe("done");
        await task.atRest();
        expect({ replies: await task.replies(), questions: await task.questions() }).toEqual({ replies: ["The gate gets blue."], questions: ["answered"] });
        await page.reload();
        await expectEmptyInbox(page);
        await page.screenshot({ path: info.outputPath("3-answered.png") });
      });
    }

    test(`the person cancels a finished task's question in the Inbox: it's settled, and the agent isn't started for it (${device})`, async ({ page, request }, info) => {
      const f = await setup(request, page);
      const task = await f.order("Ask for the colour. Finish at once.");
      await expect.poll(task.status, { timeout: 60_000 }).toBe("done");
      await task.atRest();
      const before = await task.runs();
      await page.goto(f.inbox);
      await card(page).getByRole("button", { name: "Cancel question" }).click({ timeout: 30_000 });
      await expect(card(page)).toHaveCount(0, { timeout: 30_000 });
      await page.reload();
      await expectEmptyInbox(page);
      await page.screenshot({ path: info.outputPath("cancelled.png") });
      await task.atRest();
      expect({ questions: await task.questions(), status: await task.status(), runs: await task.runs() }).toEqual({ questions: ["cancelled"], status: "done", runs: before });
    });

    test(`the person puts a finished task's question away on the task's page: it leaves the Inbox, and stays in the task to be answered later (${device})`, async ({ page, request }, info) => {
      const f = await setup(request, page);
      const task = await f.order("Ask for the colour. Finish at once.");
      await expect.poll(task.status, { timeout: 60_000 }).toBe("done");
      await task.atRest();
      const before = await task.runs();
      await page.goto(task.page);
      await page.getByRole("region", { name: "Colour of the gate" }).getByRole("button", { name: "Cancel", exact: true }).click({ timeout: 30_000 });
      await expect(page.getByRole("button", { name: /^Answer question: Which colour/ })).toBeVisible({ timeout: 30_000 });
      await page.screenshot({ path: info.outputPath("1-put-away.png") });
      await page.goto(f.inbox);
      await expectEmptyInbox(page);
      await page.screenshot({ path: info.outputPath("2-inbox.png") });
      await task.atRest();
      expect({ questions: await task.questions(), status: await task.status(), runs: await task.runs() }).toEqual({ questions: ["pending"], status: "done", runs: before });
    });

    test(`a finished task is given to another agent: its question leaves the Inbox, for the answer would start nothing (${device})`, async ({ page, request }, info) => {
      const f = await setup(request, page);
      const task = await f.order("Ask for the colour. Finish at once.");
      await expect.poll(task.status, { timeout: 60_000 }).toBe("done");
      await task.atRest();
      await page.goto(f.inbox);
      await expect(card(page)).toBeVisible({ timeout: 30_000 });
      await task.change({ assigneeAgentId: (await f.hire("Colleague")).id });
      await page.reload();
      await expectEmptyInbox(page);
      await page.screenshot({ path: info.outputPath("given-away.png") });
      expect(await task.status()).toBe("done");
    });

    test(`the agent is retired after it has finished its task: its question leaves the Inbox, and the task's page says it's over (${device})`, async ({ page, request }, info) => {
      const f = await setup(request, page);
      const task = await f.order("Ask for the colour. Finish at once.");
      await expect.poll(task.status, { timeout: 60_000 }).toBe("done");
      await task.atRest();
      await page.goto(f.inbox);
      await expect(card(page)).toBeVisible({ timeout: 30_000 });
      await f.retire(f.gardener);
      await page.reload();
      await expectEmptyInbox(page);
      await page.screenshot({ path: info.outputPath("1-inbox.png") });
      await page.goto(task.page);
      await expect(page.getByText("Expired when issue closed").first()).toBeVisible({ timeout: 30_000 });
      await expect(page.getByRole("button", { name: "Submit answers" })).toHaveCount(0);
      await page.screenshot({ path: info.outputPath("2-task.png") });
    });

    test(`nobody can give the agent work because its manager is retired: the person's answer is refused with the reason and the question stays, and later it's heard (${device})`, async ({ page, request }, info) => {
      const f = await setup(request, page), manager = (await f.hire("Head gardener")).id as string;
      await f.manage(f.gardener, manager);
      const task = await f.order("Ask for the colour. Finish at once.");
      await expect.poll(task.status, { timeout: 60_000 }).toBe("done");
      await task.atRest();
      await f.retire(manager);
      await page.goto(f.inbox);
      await card(page).getByRole("radio", { name: /Blue/ }).or(card(page).getByRole("button", { name: /^Blue/ })).first().click({ timeout: 30_000 });
      const submit = card(page).getByRole("button", { name: "Submit answers" });
      await submit.click();
      await expect(page.getByText("Cannot assign work to agents with an invalid org chain").first()).toBeVisible({ timeout: 30_000 });
      // The card is back as it was, with the person's choice.
      await expect(submit).toBeEnabled({ timeout: 30_000 });
      await expect(card(page).getByRole("radio", { name: /Blue/ })).toBeChecked();
      await page.screenshot({ path: info.outputPath("1-refused.png") });
      expect({ questions: await task.questions(), status: await task.status() }).toEqual({ questions: ["pending"], status: "done" });
      await f.manage(f.gardener, null);
      await submit.click();
      await expect(card(page)).toHaveCount(0, { timeout: 30_000 });
      await expect.poll(task.replies, { timeout: 60_000 }).toEqual(["The gate gets blue."]);
    });

    test(`the person writes a remark and closes the waiting task themselves: its question goes with it (${device})`, async ({ page, request }, info) => {
      const f = await setup(request, page);
      const task = await f.order("Ask for the colour.");
      await task.atRest();
      await page.goto(f.inbox);
      await expect(card(page)).toBeVisible({ timeout: 30_000 });
      await task.write("Leave it, I'll paint the gate myself.");
      await task.atRest();
      await task.change({ status: "done" });
      await page.reload();
      await expectEmptyInbox(page);
      await page.screenshot({ path: info.outputPath("closed-by-the-person.png") });
    });
  });
}
