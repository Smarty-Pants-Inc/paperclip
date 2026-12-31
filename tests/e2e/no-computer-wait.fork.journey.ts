import { randomUUID } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { expect, test, type APIResponse, type Page } from "@playwright/test";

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

test("a held task waits for a computer without an Inbox card, then finishes by itself", async ({ page, context }, info) => {
  test.setTimeout(480_000);
  const api = page.request;
  const folder = await mkdtemp(path.join(tmpdir(), "held-task-"));
  const holdFile = path.join(folder, "hold");
  try {
    const { company, agent } = await readyAgent(api, holdFile);
    // No HTTP status or retry time: a failed setup, not an environment_provider_wait.
    await writeFile(holdFile, "no machine");
    const task = await json(await api.post(`/api/companies/${company.id}/issues`, { data: {
      title: "Send the launch note", status: "todo", assigneeAgentId: agent.id,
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
