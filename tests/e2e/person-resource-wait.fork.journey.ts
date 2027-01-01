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

const waits = {
  ai_connection_busy: "Another task is using this AI account.",
  ai_connection_pool_wait: "No AI account is free.",
  storage_unavailable_wait: "File storage is unavailable.",
  runner_revision_wait: "The Runner is updating.",
  runtime_update_wait: "The agent’s computer is updating.",
  agent_directory_busy: "Another turn is using the agent’s files.",
};
for (const [form, width] of [["desktop", 1440], ["phone", 390]] as const) {
  test(`a person sees why the agent is waiting (${form})`, async ({ page, request }, info) => {
    const f = await setup(request), sql = database();
    try {
      await page.setViewportSize({ width, height: 844 });
      for (const [reason, text] of Object.entries(waits)) {
        await test.step(reason, async () => {
          const task = await json(await request.post(`/api/companies/${f.company.id}/issues`, { data: { title: "Report: " + reason, status: "todo" } }));
          await sql`update issues set status = 'in_progress', assignee_agent_id = ${f.agent.id} where id = ${task.id}`;
          await sql`insert into heartbeat_runs (id, company_id, agent_id, issue_id, status, scheduled_retry_at,
            scheduled_retry_reason, scheduled_retry_attempt, context_snapshot)
            values (${randomUUID()}, ${f.company.id}, ${f.agent.id}, ${task.id}, 'scheduled_retry', now() + interval '1 minute',
              ${reason}, 1, ${sql.json({ issueId: task.id })})`;
          await page.goto(`/${f.company.issuePrefix}/issues/${task.identifier}`);
          expect((await json(await request.get(`/api/issues/${task.id}`))).scheduledRetry.scheduledRetryReason).toBe(reason);
          const strip = page.getByTestId("issue-monitor-composer-strip").last();
          await expect.soft(strip, reason).toContainText(text, { timeout: 5_000 });
          await page.screenshot({ path: info.outputPath(reason + ".png") });
        });
      }
    } finally { await sql.end(); await f.restore(); }
  });
}
