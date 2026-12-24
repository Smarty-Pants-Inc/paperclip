import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { randomUUID } from "node:crypto";
import { expect, test } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

// Ours. An open task holds its newest entries and a person's last message, which can be much older: the window is not one unbroken
// stretch, as a chat's is. When more entries come at once than the window holds, the page must read what lies between them.
test.setTimeout(120_000);

test("an open task shows every entry of a burst that is larger than its window", async ({ page, request }) => {
  const f = await setup(request);
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const sql = createRequire(path.resolve("packages/db/package.json"))("postgres")(config.database.connectionString, { max: 1 });
  try {
    const task = await json(await request.post(`/api/companies/${f.company.id}/issues`, { data: { title: "Read the made-up report", status: "backlog" } }));
    const post = async (body: string) => json(await request.post(`/api/issues/${task.id}/comments`, { data: { body, clientRequestId: randomUUID() } }));
    const byAgent = (body: string, at: Date) => sql`insert into issue_comments (company_id, issue_id, author_type, author_agent_id, body, created_at, updated_at)
      values (${f.company.id}, ${task.id}, 'agent', ${f.agent.id}, ${body}, ${at}, ${at})`;
    await post("A person's first message");
    await byAgent("The entry the page opens with", new Date());
    await page.goto(`/${f.company.issuePrefix}/issues/${task.identifier}`);
    await expect(page.getByText("The entry the page opens with", { exact: true })).toBeVisible({ timeout: 45_000 });

    // Seven entries that no live event tells the page of, then a person's message that makes it read again.
    const start = Date.now(), burst = Array.from({ length: 7 }, (_, index) => `Entry ${index + 1} of the burst`);
    for (const [index, body] of burst.entries()) await byAgent(body, new Date(start + index));
    const windowOfTask = await json(await request.get(`/api/issues/${task.id}/recent-comments`));
    expect(windowOfTask.comments.length, "the server's window is smaller than the burst").toBeLessThan(burst.length);
    await post("A person's message after the burst");
    await expect(page.getByText("A person's message after the burst", { exact: true }).first()).toBeVisible({ timeout: 20_000 });
    for (const body of burst) await expect(page.getByText(body, { exact: true })).toHaveCount(1, { timeout: 10_000 });
  } finally {
    await sql.end();
    await f.restore();
  }
});
