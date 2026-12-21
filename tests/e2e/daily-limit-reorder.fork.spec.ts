import { randomUUID } from "node:crypto";
import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

test("keyboard reorder moves two queued messages and leaves the daily-limit message waiting", async ({ page, request }) => {
  const { company, agent, chatPath, route, restore } = await setup(request);
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
  const sql = postgres(config.database.connectionString, { max: 1 });
  const activeId = randomUUID();
  try {
    const chat = await json(await request.post(chatPath, { data: {} }));
    const queuePath = `/api/issues/${chat.id}/queued-comments`;
    const ids = [randomUUID(), randomUUID(), randomUUID()];
    const [first, second, held] = ids;
    const user = chat.conversationUserId;
    await sql`update agents set adapter_type = 'paperclip_runner', runtime_config = ${sql.json({ heartbeat: { maxDailyRuns: 1 } })}
      where company_id = ${company.id} and id = ${agent.id}`;
    await sql`insert into heartbeat_runs
        (id, company_id, agent_id, invocation_source, status, runtime_mode, started_at, context_snapshot)
      values (${activeId}, ${company.id}, ${agent.id}, 'assignment', 'running', 'native', now(), ${sql.json({ issueId: chat.id })})`;
    await sql`update issues set status = 'in_progress', execution_run_id = ${activeId}
      where company_id = ${company.id} and id = ${chat.id}`;
    await sql`insert into agent_wakeup_requests (company_id, agent_id, source, reason, status, requested_by_actor_type, requested_by_actor_id, payload)
      values (${company.id}, ${agent.id}, 'issue_comment', 'Follow-up comments arrived during the active run', 'deferred_issue_execution',
        'user', ${user}, ${sql.json({ issueId: chat.id, commentId: second,
          _paperclipWakeContext: { commentId: second, wakeCommentId: second, wakeCommentIds: [first, second] } })})`;
    for (const [index, id] of ids.entries()) {
      await sql`insert into issue_comments (id, company_id, issue_id, author_type, author_user_id, body, client_request_id)
        values (${id}, ${company.id}, ${chat.id}, 'user', ${user}, ${["First queued message", "Second queued message", "Held at the daily limit"][index]}, ${randomUUID()})`;
    }
    const order = async () => (await json(await request.get(queuePath))).entries.map((entry: { comment: { id: string } }) => entry.comment.id);
    expect(await order()).toEqual(ids);
    await page.goto(route);
    const row = (id: string) => page.getByTestId(`task-chat-queued-message-${id}`);
    const handle = (id: string) => row(id).getByRole("button", { name: /^Reorder queued message/ });
    await expect(handle(first)).toBeEnabled();
    await expect(row(held)).toBeVisible();
    const grip = handle(first);
    await grip.click({ trial: true });
    await grip.press("Space");
    await expect(page.getByText(`was moved over droppable area ${first}`)).toBeAttached();
    // The list must finish laying out the picked-up row before the next key.
    await grip.click({ trial: true });
    await grip.press("ArrowDown");
    await expect(page.getByText(`was moved over droppable area ${second}`)).toBeAttached();
    const response = page.waitForResponse(r => r.request().method() === "PUT" && new URL(r.url()).pathname === `${queuePath}/order`);
    await grip.press("Space");
    const saved = await response;
    expect(saved.request().postDataJSON().orderedCommentIds).toEqual([second, first]);
    expect(saved.status()).toBe(200);
    expect(await order()).toEqual([second, first, held]);
    await expect(row(held)).toContainText("Waiting");
    await expect(handle(held)).toBeDisabled();
  } finally {
    // This fixture has no live provider to cancel.
    await sql`update heartbeat_runs set status = 'succeeded', finished_at = now()
      where company_id = ${company.id} and agent_id = ${agent.id} and id = ${activeId}`;
    await sql.end();
    await restore();
  }
});
