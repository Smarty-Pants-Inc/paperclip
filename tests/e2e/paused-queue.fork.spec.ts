import { randomUUID } from "node:crypto";
import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

test("a paused task can reorder only the messages belonging to its first wake", async ({ page, request }) => {
  const { company, agent, restore } = await setup(request);
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
  const sql = postgres(config.database.connectionString, { max: 1 });
  try {
    const task = await json(await request.post(`/api/companies/${company.id}/issues`, { data: {
      title: "Review the held messages", status: "todo",
    } }));
    await sql`update issues set assignee_agent_id = ${agent.id} where company_id = ${company.id} and id = ${task.id}`;
    await sql`insert into heartbeat_runs (company_id, agent_id, status, invocation_source, started_at, finished_at, context_snapshot)
      values (${company.id}, ${agent.id}, 'succeeded', 'assignment', now(), now(), ${sql.json({ issueId: task.id })})`;
    await json(await request.post(`/api/agents/${agent.id}/pause`, { data: {} }));
    const ids = [randomUUID(), randomUUID(), randomUUID()];
    const [first, second, later] = ids;
    for (const id of ids) {
      await sql`insert into issue_comments (id, company_id, issue_id, author_type, author_user_id, body)
        values (${id}, ${company.id}, ${task.id}, 'user', 'local-board', ${`Held message ${ids.indexOf(id) + 1}`})`;
    }
    for (const wakeCommentIds of [[first, second], [later]]) {
      const commentId = wakeCommentIds.at(-1);
      await sql`insert into agent_wakeup_requests (company_id, agent_id, source, reason, status, requested_by_actor_type, requested_by_actor_id, payload)
        values (${company.id}, ${agent.id}, 'issue_comment', 'issue_commented', 'deferred_issue_execution', 'user', 'local-board',
          ${sql.json({ issueId: task.id, commentId, executionWait: { reason: "agent.not_invokable", message: "The agent is paused." },
            _paperclipWakeContext: { commentId, wakeCommentId: commentId, wakeCommentIds } })})`;
    }
    const queuePath = `/api/issues/${task.id}/queued-comments`;
    const read = async () => (await json(await request.get(queuePath))).entries;
    expect(await read()).toMatchObject([{ comment: { id: first } }, { comment: { id: second } },
      { comment: { id: later }, canEdit: false, canDiscard: false, heldForLaterWake: true }]);
    await page.goto(`/${company.issuePrefix}/issues/${task.identifier}`);
    const row = (id: string) => page.getByTestId(`task-chat-queued-message-${id}`);
    const handle = (id: string) => row(id).getByRole("button", { name: /^Reorder queued message/ });
    await expect(handle(first)).toBeEnabled();
    await expect(handle(second)).toBeEnabled();
    await expect(row(later)).toBeVisible();
    expect.soft(await handle(later).isDisabled()).toBe(true);
    expect.soft(await row(later).innerText()).toContain("Waiting");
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
    expect.soft(saved.request().postDataJSON().orderedCommentIds).toEqual([second, first]);
    expect(saved.status()).toBe(200);
    expect(await read()).toMatchObject([{ comment: { id: second } }, { comment: { id: first } }, { comment: { id: later } }]);
    await expect(row(later)).toContainText("Waiting");
  } finally {
    await sql.end();
    await restore();
  }
});
