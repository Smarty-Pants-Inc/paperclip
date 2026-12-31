import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

const guidance = "If work stalls, check the Grok Bot desktop app for pending approvals, especially during file uploads.";

for (const provider of ["grok_bot", "codex"]) {
  test(`shows desktop approval guidance in the active task footer for ${provider} only`, async ({ page, request }) => {
    const f = await setup(request);
    const config = JSON.parse(readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
    const sql = createRequire(path.resolve("packages/db/package.json"))("postgres")(config.database.connectionString, { max: 1 });
    const run = randomUUID();
    try {
      // A running task with no transcript yet, in the disposable server. No provider is started.
      const task = await json(await request.post(`/api/companies/${f.company.id}/issues`, { data: { title: "Check the upload" } }));
      await sql`update agents set adapter_type = 'paperclip_runner', adapter_config = ${sql.json({ provider })}
        where id = ${f.agent.id}`;
      await sql`insert into heartbeat_runs (id, company_id, agent_id, issue_id, native_issue_id, runtime_mode, status, started_at, context_snapshot)
        values (${run}, ${f.company.id}, ${f.agent.id}, ${task.id}, ${task.id}, 'native', 'running', now(), ${sql.json({ issueId: task.id })})`;
      await sql`update issues set status = 'in_progress', assignee_agent_id = ${f.agent.id}, execution_run_id = ${run} where id = ${task.id}`;

      await page.goto(`/${f.company.issuePrefix}/issues/${task.identifier}`);
      const dock = page.getByTestId("task-chat-composer-dock");
      await expect(dock.getByTestId("task-chat-status-line")).toBeVisible();
      if (provider === "grok_bot") {
        await expect(dock).toContainText(guidance);
        await expect(dock).toContainText("Usage not reported");
        await expect(dock).toContainText("remote execution may continue");
      } else {
        await expect(page.getByText(guidance, { exact: false })).toHaveCount(0);
      }
    } finally {
      // The fixture has no running process for the server to cancel.
      try {
        await sql`update heartbeat_runs set status = 'succeeded', finished_at = now() where id = ${run}`;
      } finally {
        await sql.end();
        await f.restore();
      }
    }
  });
}
