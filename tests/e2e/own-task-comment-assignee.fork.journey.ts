import fs from "node:fs";
import { randomUUID } from "node:crypto";
import { createRequire } from "node:module";
import path from "node:path";
import { test, expect, type Page } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

// A comment on a task assigned to the person who writes it must not clear its assignee.
// The composer suggests the agent that handed the task over, or the latest other commenter. With no one to
// suggest, it used to start on "No assignee", and sending the comment saved that.
const ME = "local-board";
const DESKTOP = { width: 1440, height: 900 };
const PHONE = { width: 390, height: 844 };
type Request = Parameters<typeof setup>[0];
type Fixture = Awaited<ReturnType<typeof setup>>;

function database() {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
  return postgres(config.database.connectionString, { max: 1 });
}

async function createTask(request: Request, f: Fixture, title: string, assignee: { assigneeUserId?: string; assigneeAgentId?: string }) {
  return json(await request.post(`/api/companies/${f.company.id}/issues`, { data: { title, status: "todo", ...assignee } }));
}

async function openTask(page: Page, f: Fixture, task: { identifier: string }) {
  await page.goto(`/${f.company.issuePrefix}/issues/${task.identifier}`);
  await expect(page.getByTestId("task-chat-composer-input").last()).toBeVisible({ timeout: 30_000 });
}

const assigneeLabel = (page: Page) => page.getByTestId("task-chat-composer-assignee-label").last();

async function sendComment(page: Page, request: Request, taskId: string, body: string) {
  await page.getByTestId("task-chat-composer-input").last().locator('[contenteditable="true"],textarea').first().fill(body);
  await page.getByTestId("task-chat-composer-send").last().click();
  await expect.poll(async () => (await json(await request.get(`/api/issues/${taskId}/comments`)))
    .filter((comment: { body: string }) => comment.body === body).length, { message: "the comment is saved", timeout: 15_000 }).toBe(1);
  return json(await request.get(`/api/issues/${taskId}`));
}

for (const [form, viewport] of [["desktop", DESKTOP], ["phone", PHONE]] as const) {
  test(`a comment on your own task keeps you as its assignee (${form})`, async ({ page, request }, testInfo) => {
    const f = await setup(request);
    try {
      await page.setViewportSize(viewport);
      const task = await createTask(request, f, "Check the weekly report", { assigneeUserId: ME });
      await openTask(page, f, task);
      await expect.soft(assigneeLabel(page), "the composer starts on the task's assignee").toHaveText("Me", { timeout: 10_000 });
      const saved = await sendComment(page, request, task.id, "The totals match the ledger.");
      expect.soft(saved.assigneeUserId, "the task is still yours").toBe(ME);
      expect(saved.assigneeAgentId).toBeNull();
      await page.reload();
      await expect(assigneeLabel(page)).toHaveText("Me", { timeout: 30_000 });
      await page.screenshot({ path: testInfo.outputPath(`own-task-${form}.png`) });
    } finally {
      await f.restore();
    }
  });
}

test("a reply on a task an agent handed you still goes back to that agent", async ({ page, request }) => {
  const f = await setup(request);
  try {
    // Paused until the task is handed over, so that no run of the agent is starting while the task moves.
    await json(await request.post(`/api/agents/${f.agent.id}/pause`));
    const task = await createTask(request, f, "Confirm the delivery date", { assigneeAgentId: f.agent.id });
    // The agent asked its question on the task, and the task was then handed to the person.
    const sql = database();
    try {
      await sql`insert into issue_comments (id, company_id, issue_id, author_agent_id, author_type, body)
        values (${randomUUID()}, ${f.company.id}, ${task.id}, ${f.agent.id}, 'agent', ${"Which delivery date should I use?"})`;
    } finally {
      await sql.end();
    }
    await json(await request.patch(`/api/issues/${task.id}`, { data: { assigneeAgentId: null, assigneeUserId: ME } }));
    await json(await request.post(`/api/agents/${f.agent.id}/resume`));
    await openTask(page, f, task);
    await expect(assigneeLabel(page), "the composer suggests the agent that asked").toHaveText(f.agent.name, { timeout: 15_000 });
    const saved = await sendComment(page, request, task.id, "Use Monday.");
    expect(saved.assigneeAgentId, "the answer hands the task back").toBe(f.agent.id);
    expect(saved.assigneeUserId).toBeNull();
  } finally {
    await f.restore();
  }
});

test("choosing No assignee on your own task still clears it, and an agent's task keeps its agent", async ({ page, request }) => {
  const f = await setup(request);
  try {
    const mine = await createTask(request, f, "Archive the old notes", { assigneeUserId: ME });
    await openTask(page, f, mine);
    await page.getByTestId("task-chat-composer-assignee").last().click();
    await page.getByRole("option", { name: "No assignee" }).click();
    await expect(assigneeLabel(page)).toHaveText("No assignee");
    const cleared = await sendComment(page, request, mine.id, "Anyone can take this.");
    expect(cleared.assigneeUserId, "an explicit choice is saved").toBeNull();

    const agents = await createTask(request, f, "Draft the summary", { assigneeAgentId: f.agent.id });
    await openTask(page, f, agents);
    await expect(assigneeLabel(page)).toHaveText(f.agent.name, { timeout: 15_000 });
    const kept = await sendComment(page, request, agents.id, "Please keep it short.");
    expect(kept.assigneeAgentId, "a plain comment keeps the agent").toBe(f.agent.id);
  } finally {
    await f.restore();
  }
});
