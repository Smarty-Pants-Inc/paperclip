import { randomUUID } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { expect, test, type APIResponse, type Browser, type Page } from "@playwright/test";

// A person writes in a chat, and a task is started, while no computer is free.
// Each page says so in one calm sentence, left open or opened anew, on a desktop
// and on a phone. When the provider is back, both go on by themselves and each
// is answered once.

const SENTENCE = "Waiting for a computer. The agent starts automatically as soon as there is one.";
const SIZES = { desktop: { width: 1280, height: 900 }, phone: { width: 390, height: 844 } };
const CHAT_ANSWER = "The chat answer is here.";
const TASK_ANSWER = "The task is done.";

async function json<T = Record<string, any>>(response: APIResponse): Promise<T> {
  expect(response.ok(), `${response.status()}: ${await response.text()}`).toBe(true);
  return response.json();
}

/** The whole page, not only the notice: the sentence once and the card, and nothing that reads as a failure. */
async function expectCalmWait(page: Page) {
  await expect(page.getByText("Waiting for the sandbox provider", { exact: true })).toBeVisible();
  await expect(page.getByRole("status", { name: "Task status" }).first()).toBeVisible();
  const body = page.locator("body");
  await expect(body).not.toContainText(/problem/i);
  await expect(body).not.toContainText("HTTP");
  await expect(body).not.toContainText(/\d{4}-\d{2}-\d{2}T\d{2}:/);
  await expect(page.getByRole("button", { name: "Retry", exact: true })).toHaveCount(0);
  await expect(page.getByText(SENTENCE)).toHaveCount(1);
  await expect(page.getByText(SENTENCE)).toBeVisible();
}

let settings: Record<string, any>;
test.beforeAll(async ({ request: api }) => {
  settings = await json(await api.get("/api/instance/settings/experimental"));
  await json(await api.patch("/api/instance/settings/experimental", {
    data: { enableAgentChat: true, enableClassicTaskInterface: false, enableEnvironments: true },
  }));
  await json(await api.post("/api/plugins/install", {
    data: { packageName: path.resolve(import.meta.dirname, "fixtures/no-computer-provider"), isLocalPath: true },
  }));
});

test.afterAll(async ({ request: api }) => {
  await expect(await api.patch("/api/instance/settings/experimental", { data: {
    enableAgentChat: settings.enableAgentChat, enableClassicTaskInterface: settings.enableClassicTaskInterface,
    enableEnvironments: settings.enableEnvironments,
  } })).toBeOK();
});

async function readyAgent(api: Page["request"], holdFile: string) {
  const company = await json(await api.post("/api/companies", { data: { name: `No computer ${randomUUID()}` } }));
  const environment = await json(await api.post(`/api/companies/${company.id}/environments`, {
    data: { name: `No computer ${randomUUID()}`, driver: "sandbox", config: { provider: "no-computer", holdFile } },
  }));
  const agent = await json(await api.post(`/api/companies/${company.id}/agents`, { data: {
    name: "Ada", role: "engineer", adapterType: "codex_local", runner: "legacy", defaultEnvironmentId: environment.id,
    adapterConfig: { engine: "cli", command: path.resolve(import.meta.dirname, "fixtures/no-computer-bin/codex"),
      env: { OPENAI_API_KEY: "not-a-real-model-key" } },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
  } }));
  // Adding the agent checks it on a computer; only then is there none free.
  await expect.poll(async () => (await json(await api.get(`/api/agents/${agent.id}`))).lifecycleState,
    { timeout: 90_000 }).toBe("ready");
  return { company, agent };
}

const NOT_TRYING = "Paperclip isn’t trying again by itself";
/** A sentence that says the work starts without anybody. */
const PROMISE = /starts automatically|tries again automatically|tries again by itself|as soon as there is one/i;

/** The sidebar's count of failed runs. */
const failedRuns = async (api: Page["request"], companyId: string) =>
  (await json(await api.get(`/api/companies/${companyId}/sidebar-badges`))).failedRuns;

/** The person switches to the older workspace and task page for a while. */
async function inClassic(api: Page["request"], companyId: string, act: () => Promise<void>) {
  const choose = async (classic: boolean) => {
    await json(await api.patch("/api/instance/settings/experimental", { data: { enableClassicTaskInterface: classic } }));
    await json(await api.put(`/api/companies/${companyId}/workspace-preferences/me`, { data: { coordinatorWorkspaceEnabled: !classic } }));
  };
  await choose(true);
  try {
    await act();
  } finally {
    await choose(false);
  }
}

/** A visit without anything that an earlier one saved in the browser, so each page reads its state anew. */
async function asNewVisit(browser: Browser, viewport: { width: number; height: number }, act: (page: Page) => Promise<void>) {
  const context = await browser.newContext({ viewport });
  await context.route("**/api/announcements/current", route => route.fulfill({ json: null }));
  try {
    await act(await context.newPage());
  } finally {
    await context.close();
  }
}

/** Opens a page of Classic, and waits until it has read everything that it would ask a person about. */
function classicViews(page: Page, company: { issuePrefix: string }, tasks: Record<"task" | "parent", { identifier: string; title: string }>) {
  const open = async (route: string, title: string) => {
    await page.goto(`/${company.issuePrefix}/${route}`);
    await expect(page.getByText(title).filter({ visible: true }).first()).toBeVisible();
    await page.waitForLoadState("networkidle");
  };
  const openTask = async (task: { identifier: string; title: string }) => {
    await open(`issues/${task.identifier}`, task.title);
    await expect(page.getByTestId("issue-chat-thread-notices")).toBeAttached();
  };
  return {
    inbox: (tab: "all" | "mine") => open(`inbox/${tab}`, tasks.task.title),
    task: () => openTask(tasks.task),
    parent: () => openTask(tasks.parent),
  };
}

test("a chat and a task that wait for a computer say so calmly, and go on by themselves", async ({ page, context }, info) => {
  test.setTimeout(420_000);
  const api = page.request;
  const folder = await mkdtemp(path.join(tmpdir(), "no-computer-"));
  const holdFile = path.join(folder, "hold");
  try {
    const { company, agent } = await readyAgent(api, holdFile);
    // The provider names a time 90 seconds ahead before which it starts nothing.
    await writeFile(holdFile, "90");
    await page.route("**/api/announcements/current", route => route.fulfill({ json: null }));

    const chat = await json(await api.post(`/api/companies/${company.id}/chats/${agent.id}`, { data: {} }));
    const chatRoute = `/${company.issuePrefix}/chats/${agent.id}`;
    await page.setViewportSize(SIZES.desktop);
    await page.goto(chatRoute);
    await page.getByRole("textbox", { name: "editable markdown" }).last().click();
    await page.keyboard.type("Are you there?");
    await page.keyboard.press("Enter");
    await expect.poll(async () => (await json<unknown[]>(await api.get(`/api/issues/${chat.id}/comments`))).length).toBe(1);
    const task = await json(await api.post(`/api/companies/${company.id}/issues`, { data: {
      title: "Write the launch note", description: "Please write it.", status: "todo", assigneeAgentId: agent.id,
    } }));
    const taskRoute = `/${company.issuePrefix}/issues/${task.identifier}`;

    // The pages that stay open, from before the wait until after the answer.
    const open: Array<{ page: Page; answer: string; name: string }> = [{ page, answer: CHAT_ANSWER, name: "desktop chat" }];
    for (const [size, viewport] of Object.entries(SIZES)) {
      for (const [kind, route, answer] of [["chat", chatRoute, CHAT_ANSWER], ["task", taskRoute, TASK_ANSWER]] as const) {
        if (size === "desktop" && kind === "chat") continue;
        const other = await context.newPage();
        await other.route("**/api/announcements/current", r => r.fulfill({ json: null }));
        await other.setViewportSize(viewport);
        await other.goto(route);
        open.push({ page: other, answer, name: `${size} ${kind}` });
      }
    }

    for (const id of [chat.id, task.id]) {
      await expect.poll(async () => (await json(await api.get(`/api/issues/${id}`))).interruption?.retryWait?.reason,
        { timeout: 90_000 }).toBe("environment_provider_wait");
    }
    for (const view of open) {
      await test.step(`${view.name}, left open`, async () => {
        await view.page.bringToFront();
        await expectCalmWait(view.page);
        await info.attach(`${view.name} left open`, { body: await view.page.screenshot(), contentType: "image/png" });
      });
    }
    for (const view of open) {
      await test.step(`${view.name}, opened anew`, async () => {
        await view.page.bringToFront();
        await view.page.reload();
        await expectCalmWait(view.page);
        await info.attach(`${view.name} opened anew`, { body: await view.page.screenshot(), contentType: "image/png" });
      });
    }

    // The provider is back. Nobody presses anything.
    await rm(holdFile);
    for (const view of open) {
      await view.page.bringToFront();
      await expect(view.page.getByText(view.answer).first()).toBeVisible({ timeout: 180_000 });
      await expect(view.page.getByText(SENTENCE)).toHaveCount(0);
      await info.attach(`${view.name} answered`, { body: await view.page.screenshot(), contentType: "image/png" });
    }
    // Once nothing is left to run, each message has had one answer.
    await expect.poll(async () => (await json<Array<{ status: string }>>(await api.get(`/api/companies/${company.id}/heartbeat-runs`)))
      .filter(run => ["queued", "running", "scheduled_retry"].includes(run.status)).length, { timeout: 120_000 }).toBe(0);
    for (const [id, answer] of [[chat.id, CHAT_ANSWER], [task.id, TASK_ANSWER]]) {
      const answers = (await json<Array<{ authorType: string; body: string }>>(await api.get(`/api/issues/${id}/comments`)))
        .filter(comment => comment.authorType === "agent");
      expect(answers.map(comment => comment.body)).toEqual([answer]);
    }
  } finally {
    await rm(folder, { recursive: true, force: true });
  }
});

test("a held task waits for a computer without an Inbox card, then finishes by itself", async ({ page, context, browser }, info) => {
  test.setTimeout(480_000);
  const api = page.request;
  const folder = await mkdtemp(path.join(tmpdir(), "held-task-"));
  const holdFile = path.join(folder, "hold");
  try {
    const { company, agent } = await readyAgent(api, holdFile);
    // No HTTP status or retry time: a failed setup, not an environment_provider_wait.
    await writeFile(holdFile, "no machine");
    // The person's own task, whose step Ada takes.
    const parent = await json(await api.post(`/api/companies/${company.id}/issues`, { data: { title: "Prepare the launch", status: "backlog" } }));
    const task = await json(await api.post(`/api/companies/${company.id}/issues`, { data: {
      title: "Send the launch note", status: "todo", assigneeAgentId: agent.id, parentId: parent.id,
    } }));
    const issue = async () => json(await api.get(`/api/issues/${task.id}`));
    await expect.poll(async () => (await issue()).status, { timeout: 120_000 }).toBe("blocked");
    const runs = await json<Array<{ errorCode: string }>>(await api.get(`/api/companies/${company.id}/heartbeat-runs`));
    expect(runs.some(run => run.errorCode === "setup_failed")).toBe(true);
    await context.route("**/api/announcements/current", route => route.fulfill({ json: null }));
    await page.goto(`/${company.issuePrefix}/issues/${task.identifier}`);
    await expect(page.getByRole("status", { name: "Task status" }).first()).toBeVisible();
    const inbox = await context.newPage();
    const attention = `/api/companies/${company.id}/attention`;
    const loaded = inbox.waitForResponse(response => new URL(response.url()).pathname === attention && response.ok());
    await inbox.goto(`/${company.issuePrefix}/decisions`);
    await loaded;
    const feed = await json(await api.get(attention, { params: { view: "all", all: true } }));
    const summary = await json(await api.get(`${attention}/summary`));
    for (const kind of ["recovery_action", "agent_error_alert"]) {
      expect.soft(feed.items.filter((item: { sourceKind: string }) => item.sourceKind === kind)).toHaveLength(0);
      expect.soft(summary.countsBySourceKind[kind]).toBe(0);
    }
    await expect.soft(inbox.locator("[data-attention-card]").filter({ hasText: task.title })).toHaveCount(0);
    await info.attach("Inbox during hold", { body: await inbox.screenshot(), contentType: "image/png" });

    const wait = page.getByTestId("task-waiting-for-computer");
    await page.bringToFront();
    for (const [size, viewport] of Object.entries(SIZES)) {
      await page.setViewportSize(viewport);
      await info.attach(`${size} held task`, { body: await page.screenshot(), contentType: "image/png" });
      await expect(wait).toBeVisible();
      await expect(wait).toContainText("Waiting for a computer");
      await expect(wait.getByRole("button", { name: "Try now" })).toBeVisible();
      const words = await page.locator("body").innerText();
      expect(words.match(/Waiting for a computer/g)).toHaveLength(1);
      expect(words.match(/starts automatically as soon as there is one/g)).toHaveLength(1);
      expect(words).not.toMatch(/press retry/i);
    }
    const keep = async (view: Page, name: string) => {
      const file = info.outputPath(`${name.replace(/\W+/g, "-")}.png`);
      await view.screenshot({ path: file });
      await info.attach(name, { path: file, contentType: "image/png" });
    };
    const classicSizes = (act: (size: string, classic: Page, views: ReturnType<typeof classicViews>) => Promise<void>) => inClassic(api, company.id, async () => {
      for (const [size, viewport] of Object.entries(SIZES)) {
        await asNewVisit(browser, viewport, async classic => act(size, classic, classicViews(classic, company, { task, parent })));
      }
    });
    await classicSizes((size, classic, views) => test.step(`Classic on a ${size}, while Ada's task waits`, async () => {
      expect.soft(await failedRuns(api, company.id)).toBe(0);
      for (const tab of ["all", "mine"] as const) {
        await views.inbox(tab);
        await keep(classic, `Classic ${size} Inbox ${tab} waiting`);
        await expect.soft(classic.getByRole("button", { name: "Retry", exact: true }).filter({ visible: true })).toHaveCount(0);
        await expect.soft(classic.getByText(/agents? (has|have) errors|Recovery needed/)).toHaveCount(0);
      }
      await views.task();
      await expect.soft(classic.getByTestId("task-waiting-for-computer")).toBeVisible();
      await keep(classic, `Classic ${size} task waiting`);
      // Counted once, as shown: The next try would take the words away for a moment.
      for (const asks of ["Recovery needed", "until someone moves it back to To do"]) expect.soft(await classic.getByText(asks).count(), asks).toBe(0);
      await views.parent();
      await keep(classic, `Classic ${size} parent waiting`);
      await expect.soft(classic.getByTestId("stalled-dependency-notice")).toHaveCount(0);
    }));

    await test.step("The next try gets no computer either: it's the same quiet wait", async () => {
      await expect.poll(async () => (await json<Array<{ status: string }>>(await api.get(`/api/companies/${company.id}/heartbeat-runs`)))
        .filter(run => run.status === "failed").length, { timeout: 240_000 }).toBeGreaterThan(1);
      await expect.poll(async () => (await issue()).status).toBe("blocked");
      await expect(wait).toBeVisible();
      for (const kind of ["recovery_action", "agent_error_alert"]) {
        expect.soft((await json(await api.get(`${attention}/summary`))).countsBySourceKind[kind]).toBe(0);
      }
      expect.soft(await failedRuns(api, company.id)).toBe(0);
      expect.soft((await issue()).activeRecoveryAction.nextAction).not.toMatch(/press retry/i);
      const notices = (await json<Array<{ authorType: string; body: string }>>(await api.get(`/api/issues/${task.id}/comments`))).filter(c => c.authorType === "system");
      expect.soft(notices.map(notice => notice.body)).toEqual(["This run couldn’t get a computer, so no agent work started."]);
    });

    // Ada is paused: nobody tries the task again, so a person is asked, and nothing promises a start.
    await json(await api.post(`/api/agents/${agent.id}/pause`, { data: {} }));
    await expect.poll(async () => (await json(await api.get(`${attention}/summary`))).countsBySourceKind.recovery_action, { timeout: 60_000 }).toBe(1);
    await classicSizes((size, classic, views) => test.step(`Classic on a ${size}, while Ada is paused`, async () => {
      expect.soft(await failedRuns(api, company.id)).toBe(1);
      for (const tab of ["all", "mine"] as const) {
        await views.inbox(tab);
        // The failed run is back. A paused agent's run has no Retry: the person resumes the agent.
        await expect.soft(classic.getByText("Work is paused").filter({ visible: true })).toHaveCount(1);
        await keep(classic, `Classic ${size} Inbox ${tab} paused`);
      }
      await views.task();
      await expect.soft(classic.getByText("Recovery needed").first()).toBeVisible();
      await expect.soft(classic.getByText(NOT_TRYING).first()).toBeVisible();
      await keep(classic, `Classic ${size} task paused`);
      await expect.soft(classic.locator("body")).not.toContainText(PROMISE);
      await views.parent();
      await expect.soft(classic.getByTestId("stalled-dependency-notice").getByText(NOT_TRYING)).toBeVisible();
      await keep(classic, `Classic ${size} parent paused`);
      await expect.soft(classic.locator("body")).not.toContainText(PROMISE);
    }));
    await page.bringToFront();
    await page.reload();
    await expect(page.getByText("Ada is paused.")).toBeVisible();
    await expect.soft(page.locator("body")).not.toContainText(PROMISE);
    await json(await api.post(`/api/agents/${agent.id}/resume`, { data: {} }));
    await expect.poll(async () => (await json(await api.get(`${attention}/summary`))).countsBySourceKind.recovery_action, { timeout: 60_000 }).toBe(0);
    await rm(holdFile);
    await expect(page.getByText(TASK_ANSWER).first()).toBeVisible({ timeout: 300_000 });
    await expect(wait).toHaveCount(0);
    expect((await issue()).status).toBe("done");
    const comments = await json<Array<{ authorType: string; body: string }>>(await api.get(`/api/issues/${task.id}/comments`));
    expect(comments.filter(c => c.authorType === "agent").map(c => c.body)).toEqual([TASK_ANSWER]);
    await info.attach("Finished without Retry", { body: await page.screenshot(), contentType: "image/png" });
  } finally {
    await rm(folder, { recursive: true, force: true });
  }
});
