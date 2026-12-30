import fs from "node:fs";
import { expect, test, type APIRequestContext, type TestInfo } from "@playwright/test";
import { json } from "./agent-chat.shared";

// A person gives an agent a task in Plan mode, and it answers without a plan. It's asked once more. After that the person's Inbox
// says what to do, and the agent isn't started again by itself: each start counts toward somebody's plan.
// Run: pnpm exec playwright test --config tests/e2e/playwright-plan-without-plan.config.ts
const settings = "/api/instance/settings/experimental";
let before: { enableNativeRunner: boolean };
test.beforeAll(async ({ request }) => { before = await json(await request.get(settings)); await json(await request.patch(settings, { data: { enableNativeRunner: true } })); });
test.afterAll(async ({ request }) => { await request.patch(settings, { data: { enableNativeRunner: before.enableNativeRunner } }); });

test("an agent that brings no plan in Plan mode works twice, and then the Inbox asks a person", async ({ page, request }) => {
  const company = await json(await request.post("/api/companies", { data: { name: `Plan without a plan ${Date.now()}` } }));
  const task = async (name: string, workMode: "planning" | "standard") => {
    const agent = await json(await request.post(`/api/companies/${company.id}/agents`, { data: { name, role: "engineer", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } } }));
    return await json(await request.post(`/api/companies/${company.id}/issues`, { data: { title: `How would you begin? ${name}`, description: "In a sentence, please.",
      workMode, assigneeAgentId: agent.id, status: "todo" } }));
  };
  const runs = async (issue: { id: string }) => ((await json(await request.get(`/api/issues/${issue.id}/runs`))) as Array<{ status: string; retryOfRunId?: string | null }>);
  const ended = async (issue: { id: string }) => (await runs(issue)).filter(run => run.status === "succeeded").length;

  const plan = await task("Planner", "planning");
  await expect.poll(() => ended(plan), { timeout: 120_000 }).toBe(2);
  // Outside Plan mode the server still finds stalled work and starts it again. By then it has looked at the first task as well.
  const stalled = await task("Worker", "standard");
  await expect.poll(() => ended(stalled), { timeout: 60_000 }).toBe(1);
  await json(await request.patch(`/api/issues/${stalled.id}`, { data: { status: "in_progress" } }));
  await expect.poll(async () => (await runs(stalled)).filter(run => run.retryOfRunId).length, { timeout: 120_000 }).toBe(1);
  expect.soft((await runs(plan)).length, "starts of the agent in Plan mode").toBe(2);

  await page.goto(`/${company.issuePrefix}/issues/${plan.identifier}`);
  await expect(page.getByText("In a sentence, please.").first()).toBeVisible({ timeout: 30_000 });
  await expect(page.getByText(/^Worked for/).first(), "the page shows what became of the turns").toBeVisible({ timeout: 30_000 });
  await expect(page.getByText(/Retry scheduled/), "no retry comes, so none is promised").toHaveCount(0);
  const words = page.getByText("Send it a message: ask for the plan, or remove Plan mode first and tell it to start the work."), task$ = new RegExp(`/issues/${plan.identifier}`);
  await expect(words, "the task says what to do").toBeVisible({ timeout: 30_000 });
  await page.getByRole("link", { name: "Inbox" }).first().click();
  await expect(words.first(), "the Inbox says the same").toBeVisible({ timeout: 30_000 });
  // The agent did finish, and the task has no recovery control: the card doesn't speak of one, and it leads to the task.
  await expect(page.getByText("Ask for a plan", { exact: true })).toBeVisible();
  for (const text of [/Recover a run/, /Run gone quiet/, /recovery control/, /Open recovery/]) await expect(page.getByText(text)).toHaveCount(0);
  await page.getByRole("link", { name: "Open task" }).click();
  await expect(page).toHaveURL(task$);
  await expect(words).toBeVisible();
  // The second way that the sentence names. Removing Plan mode changes only the message box: until the message is sent, nothing starts.
  const mode = async () => (await json(await request.get(`/api/issues/${plan.id}`))).workMode;
  await page.getByRole("button", { name: /Plan mode/ }).click();
  await expect(page.getByRole("button", { name: /Plan mode/ })).toHaveCount(0);
  await expect(words).toBeVisible();
  expect([await mode(), (await runs(plan)).length]).toEqual(["planning", 2]);
  await page.getByTestId("task-chat-composer-input").locator('[contenteditable="true"]').fill("No plan needed, please start.");
  await page.getByTestId("task-chat-composer-send").click();
  await expect.poll(mode, { timeout: 30_000 }).toBe("standard");
  await expect(words).toHaveCount(0, { timeout: 30_000 });
  await expect.poll(() => ended(plan), { timeout: 60_000 }).toBe(3);
  await page.getByRole("link", { name: "Inbox" }).first().click();
  await expect(page.getByText("You're caught up.")).toBeVisible({ timeout: 60_000 });
});

type Task = { id: string; identifier: string };
type Card = { sourceKind: string; subject: { metadata?: { cause?: string; sourceIssueId?: string } | null }; audience?: { kind: string } };
const CAUSE = "plan_mode_plan_not_produced";

// Not a model adapter: the helper's run is at work until the release file exists. An agent's write has to name a live run.
const WORK = "const fs=require('fs'),p=require('path'),[release]=process.argv.slice(1);const w=fs.watch(p.dirname(release),done);function done(){if(fs.existsSync(release))w.close()}done()";

/** A company whose agents bring no plan, and what the cases below ask of it. Each task gets an agent of its own. */
async function company(request: APIRequestContext, testInfo: TestInfo, name: string) {
  const { id: companyId } = await json(await request.post("/api/companies", { data: { name: `${name} ${Date.now()}` } }));
  const agent = async (role: string, adapter: Record<string, unknown> = { adapterType: "paperclip_runner", adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" } }) => {
    const { id } = await json(await request.post(`/api/companies/${companyId}/agents`, { data: { name: role, role: "engineer", ...adapter,
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } } })) as { id: string };
    // A new agent is paused while it's prepared, and another agent can't give it work before it's ready.
    await expect.poll(async () => (await json(await request.get(`/api/agents/${id}`))).status, { message: `${role} is ready` }).not.toBe("paused");
    return id;
  };
  const issue = async (data: Record<string, unknown>, headers?: Record<string, string>) => await json(await request.post(`/api/companies/${companyId}/issues`,
    { data: { title: `How would you begin? ${Math.random()}`, description: "In a sentence, please.", status: "todo", ...data }, headers })) as Task;
  const runs = async (task: Task) => await json(await request.get(`/api/issues/${task.id}/runs`)) as Array<{ runId: string; status: string }>;

  fs.mkdirSync(testInfo.outputDir, { recursive: true });
  const release = testInfo.outputPath("helper.release");
  const helper = await agent("Helper", { adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", WORK, release] } });
  const { token } = await json(await request.post(`/api/agents/${helper}/keys`, { data: { name: "helper" } }));
  const work = await issue({ title: "The helper's own task", assigneeAgentId: helper });
  await expect.poll(async () => (await runs(work)).map(run => run.status).join(), { timeout: 30_000 }).toBe("running");
  const asHelper = { authorization: `Bearer ${token}`, "x-paperclip-run-id": (await runs(work))[0]!.runId };
  return { asHelper, runs, release: () => fs.writeFileSync(release, ""),
    give: async (data: Record<string, unknown>, headers?: Record<string, string>) =>
      await issue({ workMode: "planning", assigneeAgentId: await agent(`Planner ${Math.random()}`), ...data }, headers),
    /** The agent has ended this many turns, and none is waiting or at work. */
    rested: async (task: Task, turns: number) => await expect.poll(async () => (await runs(task)).map(run => run.status).join(), { timeout: 150_000 })
      .toBe(Array(turns).fill("succeeded").join()),
    /** Where the missing plan of this task stands: the person's own Inbox, the company's list, or nowhere. */
    card: async (task: Task) => {
      const found: string[] = [];
      for (const view of ["mine", "company"]) {
        const { items } = await json(await request.get(`/api/companies/${companyId}/attention?view=${view}`)) as { items: Card[] };
        if (items.some(item => item.sourceKind === "recovery_action" && item.subject.metadata?.cause === CAUSE && item.subject.metadata.sourceIssueId === task.id)) found.push(view);
      }
      return found.join();
    } };
}

test("a missing plan is in the Inbox of the person who asked for it, and in nobody's if only an agent did", async ({ request }, testInfo) => {
  const org = await company(request, testInfo, "Who asked for the plan");
  const hers = await org.give({});
  const anAgents = await org.give({}, org.asHelper);
  const switchedByHer = await org.give({ workMode: "standard", status: "backlog" }, org.asHelper);
  await json(await request.patch(`/api/issues/${switchedByHer.id}`, { data: { workMode: "planning", status: "todo" } }));
  // She had it in Plan mode and took it out again. The plan that's missing now is one that an agent asked for later.
  const lastByAnAgent = await org.give({ workMode: "standard", status: "backlog" }, org.asHelper);
  for (const workMode of ["planning", "standard"]) await json(await request.patch(`/api/issues/${lastByAnAgent.id}`, { data: { workMode } }));
  await json(await request.patch(`/api/issues/${lastByAnAgent.id}`, { data: { workMode: "planning", status: "todo" }, headers: org.asHelper }));
  // She made the task, but only an agent ever asked for a plan on it.
  const hersPlanByAnAgent = await org.give({ workMode: "standard", status: "backlog" });
  await json(await request.patch(`/api/issues/${hersPlanByAnAgent.id}`, { data: { workMode: "planning", status: "todo" }, headers: org.asHelper }));
  for (const task of [hers, anAgents, switchedByHer, lastByAnAgent, hersPlanByAnAgent]) await org.rested(task, 2);
  await expect.poll(() => org.card(hers), { timeout: 30_000 }).toBe("mine");
  await expect.poll(() => org.card(switchedByHer), { timeout: 30_000 }).toBe("mine");
  await expect.poll(() => org.card(anAgents), { timeout: 30_000 }).toBe("company");
  await expect.poll(() => org.card(lastByAnAgent), { timeout: 30_000 }).toBe("company");
  await expect.poll(() => org.card(hersPlanByAnAgent), { timeout: 30_000 }).toBe("company");
  org.release();
});

test("while a person has the step, her word, an agent's word and the task's timer still start the agent", async ({ request }, testInfo) => {
  const org = await company(request, testInfo, "Words and a timer");
  const task = await org.give({});
  await org.rested(task, 2);
  await json(await request.post(`/api/issues/${task.id}/comments`, { data: { body: "Please begin with March." } }));
  await org.rested(task, 4);
  await json(await request.post(`/api/issues/${task.id}/comments`, { data: { body: "The numbers for March are here." }, headers: org.asHelper }));
  await org.rested(task, 6);
  await json(await request.patch(`/api/issues/${task.id}`, { data: { executionPolicy: { mode: "normal", commentRequired: true, stages: [],
    monitor: { nextCheckAt: new Date(Date.now() + 5_000).toISOString(), notes: "Look again", scheduledBy: "board" } } } }));
  await org.rested(task, 8);
  // One look for stalled work later there's still no turn more. Another task shows that the look has been.
  const stalled = await org.give({ workMode: "standard" });
  await org.rested(stalled, 1);
  await json(await request.patch(`/api/issues/${stalled.id}`, { data: { status: "in_progress" } }));
  await expect.poll(async () => (await org.runs(stalled)).length, { timeout: 120_000 }).toBeGreaterThan(1);
  expect((await org.runs(task)).length).toBe(8);
  expect(await org.card(task)).toBe("mine");
  org.release();
});

test("the card goes by itself once a plan is saved or the task has left Plan mode", async ({ request }, testInfo) => {
  const org = await company(request, testInfo, "The step is over");
  const saved = await org.give({}), left = await org.give({});
  for (const task of [saved, left]) { await org.rested(task, 2); await expect.poll(() => org.card(task), { timeout: 30_000 }).toBe("mine"); }
  await json(await request.put(`/api/issues/${saved.id}/documents/plan`, { data: { title: "Plan", format: "markdown", body: "1. March\n2. April" } }));
  await json(await request.patch(`/api/issues/${left.id}`, { data: { workMode: "standard" } }));
  for (const task of [saved, left]) await expect.poll(() => org.card(task), { timeout: 90_000 }).toBe("");
  org.release();
});
