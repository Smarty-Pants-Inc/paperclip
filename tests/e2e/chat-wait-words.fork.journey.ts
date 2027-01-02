import { createRequire } from "node:module";
import fs from "node:fs";
import path from "node:path";
import { randomUUID } from "node:crypto";
import { expect, test } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

// Ours. While a reply waits for something another run or service holds, the chat keeps naming that wait under the
// message, for as long as it lasts. The page looks twice: at first, and once it has what it reads about the task.
test.setTimeout(360_000); // a small box needs minutes for this

function database() {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  return createRequire(path.resolve("packages/db/package.json"))("postgres")(config.database.connectionString, { max: 1 });
}

for (const [state, label] of [
  ["agent_directory_busy", "Waiting for agent files"],
  ["workspace_busy", "Waiting for workspace"],
  ["provider_limit_wait", "Waiting for provider usage"],
] as const) for (const view of [{ name: "desktop", width: 1280, height: 900 }, { name: "phone", width: 390, height: 844 }])
test(`${label} (${view.name})`, async ({ page, request }) => {
  await page.setViewportSize(view);
  const f = await setup(request);
  const sql = database();
  try {
    const chat = await json(await request.post(`/api/companies/${f.company.id}/chats/${f.agent.id}`, { data: {} }));
    await json(await request.post(`/api/issues/${chat.id}/comments`, { data: { body: "What is the first step?", clientRequestId: randomUUID() } }));
    await expect.poll(async () => (await sql`select id from heartbeat_runs where company_id = ${f.company.id} and status = 'succeeded'`).length, { timeout: 60_000 }).toBe(1);
    const runId = randomUUID(), question = randomUUID();
    await sql`insert into issue_comments (id, company_id, issue_id, author_type, author_user_id, body)
      select ${question}, company_id, issue_id, author_type, author_user_id, 'And the second step?' from issue_comments
      where issue_id = ${chat.id} and author_type = 'user' order by created_at limit 1`;
    await sql`update agents set adapter_type = 'paperclip_runner' where id = ${f.agent.id}`;
    await sql`insert into heartbeat_runs (id, company_id, agent_id, issue_id, native_issue_id, runtime_mode, status, created_at, updated_at,
        scheduled_retry_reason, scheduled_retry_at, context_snapshot)
      values (${runId}, ${f.company.id}, ${f.agent.id}, ${chat.id}, ${chat.id}, 'native', 'scheduled_retry', now(), now(),
        ${state}, now() + interval '10 minutes',
        ${sql.json({ issueId: chat.id, conversationSessionGeneration: chat.conversationSessionGeneration, wakeCommentId: question })})`;
    await page.goto(`/${f.company.issuePrefix}/chats/${f.agent.id}`);
    const line = page.getByTestId("task-chat-thread").getByText(label, { exact: true }).first();
    await expect(line).toBeVisible({ timeout: 45_000 });
    // Look again once the page has what it reads about the task: the strip above the message box needs it, and so does
    // any notice at the top. The wait keeps its own words, in the chat itself and not only in the strip.
    await expect(page.getByTestId("issue-monitor-composer-strip")).toBeVisible({ timeout: 30_000 });
    await page.waitForLoadState("networkidle");
    await expect(page.getByTestId("task-chat-answer-end-state").getByText(label, { exact: true }), "the chat still names the wait").toBeVisible();
    await expect(page.getByText("Preparing your reply…"), "nothing is being prepared").toHaveCount(0);
    await expect(page.getByText(/Retry scheduled|Reconnecting/)).toHaveCount(0);
    await page.screenshot({ path: test.info().outputPath(`${state}.png`) });
  } finally {
    await sql`update heartbeat_runs set status = 'cancelled', finished_at = now() where company_id = ${f.company.id} and status = 'scheduled_retry'`;
    await sql.end();
    await f.restore();
  }
});
