import fs from "node:fs";
import { randomUUID } from "node:crypto";
import { createRequire } from "node:module";
import path from "node:path";
import { test, expect } from "@playwright/test";
import { setup, json } from "./agent-chat.shared";

// Only fixture tasks and their waiting runs. Seed the external resource state
// in the disposable server's own database; read through the real task page.
function database() {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
  return postgres(config.database.connectionString, { max: 1 });
}

for (const [form, width] of [["desktop", 1440], ["phone", 390]] as const) {
  test(`a person waiting for a folder sees its current task (${form})`, async ({ page, request }, info) => {
    const f = await setup(request), sql = database();
    try {
      await page.setViewportSize({ width, height: 844 });
      async function task(title: string) {
        return json(await request.post(`/api/companies/${f.company.id}/issues`, { data: { title, status: "todo" } }));
      }
      const first = await task("First report"), second = await task("Second report");
      const holder = randomUUID(), retry = randomUUID();
      await sql`update issues set status = 'in_progress', assignee_agent_id = ${f.agent.id} where company_id = ${f.company.id}
        and id in (${first.id}, ${second.id})`;
      await sql`insert into heartbeat_runs (id, company_id, agent_id, issue_id, status, started_at, context_snapshot)
        values (${holder}, ${f.company.id}, ${f.agent.id}, ${first.id}, 'running', now(), ${sql.json({ issueId: first.id })})`;
      const wait = { key: "project:" + randomUUID(), holderRunId: holder, waitingSince: new Date().toISOString() };
      await sql`insert into heartbeat_runs (id, company_id, agent_id, issue_id, status, scheduled_retry_at,
        scheduled_retry_reason, scheduled_retry_attempt, context_snapshot)
        values (${retry}, ${f.company.id}, ${f.agent.id}, ${second.id}, 'scheduled_retry', now() + interval '1 minute',
          'workspace_busy', 1, ${sql.json({ issueId: second.id, workspaceBusyWait: wait })})`;
      await page.goto(`/${f.company.issuePrefix}/issues/${second.identifier}`);
      await expect(page.getByTestId("issue-monitor-composer-strip").last()).toContainText(`${first.identifier} is using this folder.`);
      await page.screenshot({ path: info.outputPath("folder.png") });
    } finally { await sql.end(); await f.restore(); }
  });
}
