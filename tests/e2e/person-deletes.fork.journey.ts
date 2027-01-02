import fs from "node:fs";
import { randomUUID } from "node:crypto";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test, type APIRequestContext, type Page, type TestInfo } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

// What a person deletes on a task is gone: a whole task, a file, a message of their own. Each delete asks one question first.
const ME = "local-board";
const FORMS = [["computer", { width: 1440, height: 900 }], ["phone", { width: 390, height: 844 }]] as const;
const COPY = "An agent may still have a copy in its folder.";
type Fixture = Awaited<ReturnType<typeof setup>>;
type Task = { id: string; identifier: string };

function database() {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
  return postgres(config.database.connectionString, { max: 1 });
}

const newTask = async (api: APIRequestContext, f: Fixture, title: string, more: Record<string, unknown> = {}): Promise<Task> =>
  json(await api.post(`/api/companies/${f.company.id}/issues`, { data: { title, status: "todo", assigneeUserId: ME, ...more } }));
const attach = async (api: APIRequestContext, f: Fixture, task: Task, name: string, mimeType = "text/plain") =>
  json(await api.post(`/api/companies/${f.company.id}/issues/${task.id}/attachments`, {
    multipart: { file: { name, mimeType, buffer: Buffer.from(`The words of ${name}`) } } }));
const comments = async (api: APIRequestContext, task: Task) =>
  (await json(await api.get(`/api/issues/${task.id}/comments`))).filter((comment: any) => !comment.deletedAt).map((comment: any) => comment.body as string);

const runsOf = async (api: APIRequestContext, f: Fixture, task: Task) =>
  (await json(await api.get(`/api/companies/${f.company.id}/heartbeat-runs?limit=100`))).filter((run: any) => run.contextSnapshot?.issueId === task.id) as Array<{ id: string; status: string }>;

/** An agent whose run works until it is stopped. Not a model. */
async function worker(api: APIRequestContext, f: Fixture, testInfo: TestInfo, { slow = false } = {}) {
  const started = testInfo.outputPath("started");
  // A slow one does not go when it is asked to; the server ends it after `graceSec`.
  const args = ["-e", `${slow ? "process.on('SIGTERM', () => {});" : ""}require('node:fs').writeFileSync(process.argv[1], ''); process.stdin.resume(); setInterval(() => {}, 1e6)`, started];
  const agent = await json(await api.post(`/api/companies/${f.company.id}/agents`, { data: { name: "Worker", adapterType: "process",
    adapterConfig: { command: process.execPath, args, graceSec: slow ? 4 : 1 }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } } }));
  await expect.poll(async () => (await json(await api.get(`/api/agents/${agent.id}`))).status, { message: "the agent is ready" }).not.toBe("paused");
  return { id: agent.id as string, started };
}

const input = (page: Page) => page.getByTestId("task-chat-composer-input").last();
async function open(page: Page, f: Fixture, task: Task) {
  // The page hears of a delete over its live connection, so that stands first.
  const connected = page.waitForEvent("websocket", (ws) => new URL(ws.url()).pathname.endsWith("/events/ws")).then((ws) => ws.waitForEvent("framereceived"));
  await page.goto(`/${f.company.issuePrefix}/issues/${task.identifier}`);
  await connected;
  await expect(input(page)).toBeVisible({ timeout: 30_000 });
  await expect(page.getByTestId("task-chat-history-loading")).toHaveCount(0);
}
const question = (page: Page) => page.getByTestId("delete-question");
async function askToDeleteTask(page: Page) {
  await page.getByRole("button", { name: "More task actions", exact: true }).click();
  await page.getByRole("button", { name: "Delete this task", exact: true }).click();
  await expect(question(page)).toContainText("Delete this task?");
}
async function openArtifacts(page: Page, phone: boolean) {
  await page.getByRole("button", { name: phone ? "Properties" : "Show properties", exact: true }).first().click();
  await page.getByRole("option", { name: "Artifacts", exact: true }).click();
  const list = page.getByTestId("artifacts-v1-list");
  await expect(list).toBeVisible();
  return list;
}
const LIST = /\/(issues|inbox)(\/all)?(\?.*)?$/;
const shot = (page: Page, testInfo: TestInfo, name: string) => page.screenshot({ path: testInfo.outputPath(`${name}.png`) });

for (const [form, viewport] of FORMS) {
  test.describe(`on a ${form}`, () => {
    test.use({ viewport, hasTouch: form === "phone", isMobile: form === "phone" });

    test("a whole task is deleted after one question, and the person lands on the list", async ({ page, request }, testInfo) => {
      const f = await setup(request);
      try {
        const task = await newTask(request, f, "Plan the summer party");
        const kept = await newTask(request, f, "Order the chairs");
        await json(await request.post(`/api/issues/${task.id}/comments`, { data: { body: "Invite the whole street." } }));
        await attach(request, f, task, "guests.txt");
        await open(page, f, task);

        await askToDeleteTask(page);
        await expect(question(page)).toContainText("Everything on it goes");
        await expect(question(page)).toContainText("If an agent is at work on it, the agent is stopped first.");
        await expect(question(page)).not.toContainText("for good");
        await shot(page, testInfo, `task-question-${form}`);
        await question(page).getByRole("button", { name: "Cancel" }).click();
        await expect(question(page)).toHaveCount(0);
        expect(await comments(request, task), "Cancel deletes nothing").toEqual(["Invite the whole street."]);

        // The page may not say "not found" on its way to the list, not even for a moment.
        await page.evaluate(() => {
          const seen: string[] = (window as any).seen = [];
          const look = () => { const words = document.body.innerText.match(/[^\n]*(not found|couldn.t load)[^\n]*/i); if (words) seen.push(words[0]); };
          new MutationObserver(look).observe(document.body, { childList: true, subtree: true, characterData: true });
        });
        // On a busy server the live update is faster than the delete's own answer: the page reads the task again and gets a 404 first.
        await page.route(`**/api/issues/${task.id}`, async (route) => {
          if (route.request().method() !== "DELETE") return route.fallback();
          const gone = page.waitForResponse((answer) => answer.status() === 404 && /\/api\/issues\/[^/?]+(\?|$)/.test(answer.url()));
          const answer = await route.fetch();
          await gone;
          await page.waitForTimeout(300);
          await route.fulfill({ response: answer });
        });
        await askToDeleteTask(page);
        await question(page).getByRole("button", { name: "Delete task" }).click();
        await expect(page).toHaveURL(LIST, { timeout: 15_000 });
        await expect(page.getByText("Order the chairs").first()).toBeVisible();
        await expect(page.getByText("Plan the summer party")).toHaveCount(0);
        expect(await page.evaluate(() => (window as any).seen)).toEqual([]);
        await shot(page, testInfo, `task-gone-${form}`);
        await page.reload();
        await expect(page.getByText("Order the chairs").first()).toBeVisible({ timeout: 30_000 });
        await expect(page.getByText("Plan the summer party")).toHaveCount(0);
        expect((await request.get(`/api/issues/${task.id}`)).status()).toBe(404);
        expect((await request.get(`/api/issues/${kept.id}`)).status()).toBe(200);
      } finally {
        await f.restore();
      }
    });

    test("an agent at work on the task is stopped first, and then the task is deleted", async ({ page, request }, testInfo) => {
      test.setTimeout(120_000);
      const f = await setup(request);
      try {
        const agent = await worker(request, f, testInfo);
        const task = await newTask(request, f, "Count the lanterns", { assigneeUserId: undefined, assigneeAgentId: agent.id });
        await expect.poll(async () => (await runsOf(request, f, task)).map((run) => run.status), { message: "the agent is at work" }).toEqual(["running"]);
        const [{ id: runId }] = await runsOf(request, f, task);
        await open(page, f, task);

        await askToDeleteTask(page);
        await question(page).getByRole("button", { name: "Delete task" }).click();
        await expect(question(page).getByRole("status")).toContainText("Stopping the agent");
        await shot(page, testInfo, `stopping-${form}`);
        await expect(page).toHaveURL(LIST, { timeout: 60_000 });
        await expect(page.getByText("Count the lanterns")).toHaveCount(0);
        expect((await request.get(`/api/issues/${task.id}`)).status()).toBe(404);
        const sql = database();
        try {
          expect((await sql`select status from heartbeat_runs where company_id = ${f.company.id} and id = ${runId}`).map((run) => run.status), "the run is over").toEqual(["cancelled"]);
        } finally {
          await sql.end();
        }
      } finally {
        await f.restore();
      }
    });

    test(`${form === "phone" ? "Back" : "Cancel"} while the agent stops keeps the task`, async ({ page, request }, testInfo) => {
      test.setTimeout(120_000);
      const f = await setup(request);
      try {
        const agent = await worker(request, f, testInfo, { slow: true });
        const task = await newTask(request, f, "Tune the piano", { assigneeUserId: undefined, assigneeAgentId: agent.id });
        await expect.poll(async () => (await runsOf(request, f, task)).map((run) => run.status), { message: "the agent is at work" }).toEqual(["running"]);
        await expect.poll(() => fs.existsSync(agent.started)).toBe(true);
        // From the list, so that Back stays inside the page's program.
        await page.goto(`/${f.company.issuePrefix}/issues`);
        await page.getByText("Tune the piano").first().click();
        await expect(input(page)).toBeVisible({ timeout: 30_000 });
        await askToDeleteTask(page);
        await question(page).getByRole("button", { name: "Delete task" }).click();
        await expect(question(page).getByRole("status")).toContainText("Stopping the agent");
        if (form === "phone") await page.goBack();
        else await question(page).getByRole("button", { name: "Cancel" }).click();
        await expect(question(page)).toHaveCount(0);
        await expect.poll(async () => (await runsOf(request, f, task)).map((run) => run.status), { timeout: 30_000 }).toEqual(["cancelled"]);
        // The page looks twice a second whether the run is over, and a delete would follow at once.
        expect(await page.waitForRequest((sent) => sent.method() === "DELETE", { timeout: 4_000 }).catch(() => null), "no delete is sent").toBeNull();
        expect((await request.get(`/api/issues/${task.id}`)).status(), "the task is still there").toBe(200);
      } finally {
        await f.restore();
      }
    });

    test("a refused delete says why in the server's words and leaves the task, with its subtask", async ({ page, request }, testInfo) => {
      const f = await setup(request);
      try {
        const task = await newTask(request, f, "Build the stage");
        await newTask(request, f, "Buy the wood", { parentId: task.id });
        if (form === "phone") {
          // Opened from the inbox, a phone has the task's menu in its top bar.
          await page.goto(`/${f.company.issuePrefix}/issues/${task.identifier}?from=inbox`);
          await expect(input(page)).toBeVisible({ timeout: 30_000 });
          await page.getByRole("button", { name: "More actions", exact: true }).click();
          await page.getByRole("button", { name: "Delete this task", exact: true }).click();
        } else {
          await open(page, f, task);
          await askToDeleteTask(page);
        }
        await expect(question(page)).toContainText("Its subtask stays, as a task of its own.");
        await question(page).getByRole("button", { name: "Delete task" }).click();
        await expect(question(page).getByRole("alert")).toHaveText("Issue cannot be deleted because another record still references it.");
        await shot(page, testInfo, `refused-${form}`);
        await question(page).getByRole("button", { name: "Cancel" }).click();
        await page.reload();
        await expect(page.getByText("Build the stage").first()).toBeVisible({ timeout: 30_000 });
        expect((await request.get(`/api/issues/${task.id}`)).status()).toBe(200);
      } finally {
        await f.restore();
      }
    });

    test("a file is deleted at the file, in the message and under Artifacts", async ({ page, request }, testInfo) => {
      test.setTimeout(120_000);
      const phone = form === "phone";
      const f = await setup(request);
      try {
        const task = await newTask(request, f, "Collect the recipes");
        await open(page, f, task);
        // Sent with the page's own composer: the message's text then names both files.
        await page.locator('input[type="file"]').last().setInputFiles([
          { name: "soup.txt", mimeType: "text/plain", buffer: Buffer.from("Leeks") },
          { name: "bread.txt", mimeType: "text/plain", buffer: Buffer.from("Rye") },
        ]);
        await input(page).locator('[contenteditable="true"],textarea').first().fill("Two recipes.");
        await expect(page.getByTestId("task-chat-composer-send").last()).toBeEnabled();
        await page.getByTestId("task-chat-composer-send").last().click();
        const files = page.getByTestId("task-chat-bubble-artifacts-v1");
        await expect(files.getByText("soup.txt")).toBeVisible();
        await expect(files.getByText("bread.txt")).toBeVisible();
        const message = page.locator('[data-conversation-message="human"]').filter({ hasText: "Two recipes." });
        await message.getByRole("button", { name: "Delete message" }).click();
        await expect(question(page), "the files of a deleted message stay on the task").toContainText("Its 2 files stay under Artifacts.");
        await question(page).getByRole("button", { name: "Cancel" }).click();
        const names = async () => (await json(await request.get(`/api/issues/${task.id}/attachments`))).map((file: any) => file.originalFilename).sort();

        await files.getByTestId("artifact-v1-row").filter({ hasText: "soup.txt" }).hover();
        await shot(page, testInfo, `message-files-${form}`);
        await files.getByRole("button", { name: "Delete soup.txt" }).click();
        await expect(question(page)).toContainText(COPY);
        await shot(page, testInfo, `file-question-${form}`);
        await question(page).getByRole("button", { name: "Cancel" }).click();
        expect(await names(), "Cancel deletes nothing").toEqual(["bread.txt", "soup.txt"]);
        await files.getByTestId("artifact-v1-row").filter({ hasText: "soup.txt" }).hover();
        await files.getByRole("button", { name: "Delete soup.txt" }).click();
        await question(page).getByRole("button", { name: "Delete file" }).click();
        await expect(question(page)).toHaveCount(0);
        await expect(page.getByText("soup.txt")).toHaveCount(0);
        await expect(page.getByText("1 file is no longer available.")).toBeVisible();
        expect(await names()).toEqual(["bread.txt"]);

        // An agent's delivered file stands under Artifacts, with a card of its own.
        const delivered = await attach(request, f, task, "menu.md", "text/markdown");
        await json(await request.post(`/api/issues/${task.id}/work-products`, { data: { type: "artifact", provider: "paperclip", title: "The menu", status: "active",
          metadata: { attachmentId: delivered.id, contentType: "text/markdown", byteSize: delivered.byteSize, contentPath: delivered.contentPath, originalFilename: "menu.md" } } }));
        await page.reload();
        await expect(page.getByText("Two recipes.")).toBeVisible({ timeout: 30_000 });
        await expect(page.getByText("soup.txt")).toHaveCount(0);
        const list = await openArtifacts(page, phone);
        await expect(list.getByText("menu.md")).toBeVisible();
        await shot(page, testInfo, `artifacts-${form}`);
        await list.getByRole("button", { name: "More actions for menu.md" }).click();
        await page.getByRole("menuitem", { name: "Delete file" }).click();
        await question(page).getByRole("button", { name: "Delete file" }).click();
        await expect(question(page)).toHaveCount(0);
        await expect(list.getByText("menu.md")).toHaveCount(0);
        await list.getByRole("button", { name: "Delete bread.txt" }).click();
        await question(page).getByRole("button", { name: "Delete file" }).click();
        await expect(page.getByText("bread.txt")).toHaveCount(0);
        expect(await names()).toEqual([]);
        await page.reload();
        await expect(page.getByText("Two recipes.")).toBeVisible({ timeout: 30_000 });
        await expect(page.getByText("2 files are no longer available.")).toBeVisible();
        await expect(page.getByText(/soup\.txt|bread\.txt|menu\.md|The menu/)).toHaveCount(0);
      } finally {
        await f.restore();
      }
    });

    test("a file's delete that breaks off says what is left, and can be tried again", async ({ page, request }, testInfo) => {
      const f = await setup(request);
      try {
        const task = await newTask(request, f, "Print the programme");
        const file = await attach(request, f, task, "programme.md", "text/markdown");
        const card = await json(await request.post(`/api/issues/${task.id}/work-products`, { data: { type: "artifact", provider: "paperclip", title: "The programme", status: "active",
          metadata: { attachmentId: file.id, contentType: "text/markdown", byteSize: file.byteSize, contentPath: file.contentPath, originalFilename: "programme.md" } } }));
        await open(page, f, task);
        const list = await openArtifacts(page, form === "phone");
        // The connection breaks once at each of the two steps: at the file itself, and then at its card.
        const breaks = async (path: string) => page.route(`**${path}`, (route) =>
          route.request().method() === "DELETE" ? route.abort("connectionreset") : route.fallback());
        const remove = () => question(page).getByRole("button", { name: "Delete file" }).click();
        await breaks(`/api/attachments/${file.id}`);
        await list.getByRole("button", { name: "More actions for programme.md" }).click();
        await page.getByRole("menuitem", { name: "Delete file" }).click();
        await remove();
        await expect(question(page).getByRole("alert")).toContainText("The file is still on this task.");
        await shot(page, testInfo, `file-broke-off-${form}`);
        expect((await request.get(`/api/attachments/${file.id}/content`)).status()).toBe(200);
        expect((await json(await request.get(`/api/issues/${task.id}/work-products`))).map((row: any) => row.id), "its card is untouched").toEqual([card.id]);

        await page.unroute(`**/api/attachments/${file.id}`);
        await breaks(`/api/work-products/${card.id}`);
        await remove();
        await expect(question(page).getByRole("alert")).toContainText("The file is gone, but its card is still here.");
        expect((await request.get(`/api/attachments/${file.id}/content`)).status()).toBe(404);

        await page.unroute(`**/api/work-products/${card.id}`);
        await remove();
        await expect(question(page)).toHaveCount(0);
        await expect(page.getByText("programme.md")).toHaveCount(0);
        expect(await json(await request.get(`/api/issues/${task.id}/work-products`))).toEqual([]);
      } finally {
        await f.restore();
      }
    });

    test("only one's own message can be deleted, and it leaves every open page", async ({ page, context, request }, testInfo) => {
      const f = await setup(request);
      try {
        const task = await newTask(request, f, "Choose the music");
        for (const body of ["Play only waltzes.", "No drums, please."]) await json(await request.post(`/api/issues/${task.id}/comments`, { data: { body } }));
        const others = { agent: randomUUID(), person: randomUUID() };
        const sql = database();
        try {
          await sql`insert into issue_comments (id, company_id, issue_id, author_agent_id, author_type, body)
            values (${others.agent}, ${f.company.id}, ${task.id}, ${f.agent.id}, 'agent', ${"I found three waltzes."})`;
          await sql`insert into issue_comments (id, company_id, issue_id, author_user_id, author_type, body)
            values (${others.person}, ${f.company.id}, ${task.id}, ${"another-person"}, 'user', ${"I would rather have polkas."})`;
        } finally {
          await sql.end();
        }
        await open(page, f, task);
        for (const body of ["I found three waltzes.", "I would rather have polkas."]) await expect(page.getByText(body)).toBeVisible();
        const second = await context.newPage();
        await open(second, f, task);
        await expect(second.getByText("Play only waltzes.")).toBeVisible();

        const own = page.locator('[data-conversation-message="human"]').filter({ hasText: "Play only waltzes." });
        await expect(page.getByRole("button", { name: "Delete message" }), "two messages are the viewer's own").toHaveCount(2);
        await own.getByRole("button", { name: "Copy message" }).hover();
        await shot(page, testInfo, `message-${form}`);
        await own.getByRole("button", { name: "Delete message" }).click();
        await expect(question(page)).toContainText(COPY);
        await shot(page, testInfo, `message-question-${form}`);
        await question(page).getByRole("button", { name: "Cancel" }).click();
        expect((await comments(request, task)).length, "Cancel deletes nothing").toBe(4);

        await own.getByRole("button", { name: "Delete message" }).click();
        await question(page).getByRole("button", { name: "Delete message" }).click();
        for (const open of [page, second]) await expect(open.getByText("Play only waltzes.")).toHaveCount(0);
        await page.reload();
        await expect(page.getByText("No drums, please.")).toBeVisible({ timeout: 30_000 });
        await expect(page.getByText("Play only waltzes.")).toHaveCount(0);
        expect((await comments(request, task)).sort()).toEqual(["I found three waltzes.", "I would rather have polkas.", "No drums, please."]);
        for (const id of Object.values(others)) expect((await request.delete(`/api/issues/${task.id}/comments/${id}`)).status(), "the server refuses, too").toBe(403);
      } finally {
        await f.restore();
      }
    });
  });
}

test("a run that waits for its next try is withdrawn before its task is deleted", async ({ page, request }) => {
  const f = await setup(request);
  try {
    const task = await newTask(request, f, "Water the garden");
    const runId = randomUUID();
    const sql = database();
    try {
      await sql`insert into heartbeat_runs (id, company_id, agent_id, issue_id, scope_kind, invocation_source, status, scheduled_retry_at, scheduled_retry_attempt, scheduled_retry_reason, context_snapshot)
        values (${runId}, ${f.company.id}, ${f.agent.id}, ${task.id}, 'issue', 'automation', 'scheduled_retry', now() + interval '1 hour', 1, 'transient_failure', ${sql.json({ issueId: task.id })})`;
      await open(page, f, task);
      await askToDeleteTask(page);
      await question(page).getByRole("button", { name: "Delete task" }).click();
      await expect(page).toHaveURL(LIST, { timeout: 30_000 });
      expect((await request.get(`/api/issues/${task.id}`)).status()).toBe(404);
      expect((await sql`select status from heartbeat_runs where company_id = ${f.company.id} and id = ${runId}`).map((run) => run.status)).toEqual(["cancelled"]);
    } finally {
      await sql.end();
    }
  } finally {
    await f.restore();
  }
});

test("a message keeps its link to another task's file, without a delete, until that file is gone", async ({ page, request }) => {
  const f = await setup(request);
  try {
    const other = await newTask(request, f, "Cook the soup");
    const file = await attach(request, f, other, "recipe.txt");
    const task = await newTask(request, f, "Set the table");
    await json(await request.post(`/api/issues/${task.id}/comments`, { data: { body: `The recipe is here.\n\n[recipe.txt](/api/attachments/${file.id}/content)` } }));
    await open(page, f, task);
    const link = page.getByRole("link", { name: "Open recipe.txt" });
    await expect(link).toHaveAttribute("href", `/api/attachments/${file.id}/content`);
    await expect(page.getByRole("button", { name: "Delete recipe.txt" })).toHaveCount(0);
    await expect(page.getByText("no longer available")).toHaveCount(0);
    await json(await request.delete(`/api/attachments/${file.id}`));
    await page.reload();
    await expect(page.getByText("1 file is no longer available.")).toBeVisible({ timeout: 30_000 });
    await expect(link).toHaveCount(0);
  } finally {
    await f.restore();
  }
});

test("the question about a task counts a hidden subtask, too", async ({ page, request }) => {
  const f = await setup(request);
  try {
    const task = await newTask(request, f, "Light the lamps");
    const child = await newTask(request, f, "Buy the oil", { parentId: task.id });
    await json(await request.patch(`/api/issues/${child.id}`, { data: { hiddenAt: new Date().toISOString() } }));
    await open(page, f, task);
    await askToDeleteTask(page);
    await expect(question(page).getByRole("button", { name: "Delete task" })).toBeEnabled();
    await expect(question(page)).toContainText("Its subtask stays, as a task of its own.");
  } finally {
    await f.restore();
  }
});
