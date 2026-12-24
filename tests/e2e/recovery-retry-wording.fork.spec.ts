import { randomUUID } from "node:crypto";
import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test } from "@playwright/test";
import { seedRecoveredTask } from "../../server/src/__tests__/helpers/recovered-task-retry.fork";
import { json } from "./agent-chat.shared";

for (const checkpoint of [false, true]) {
  test(`Retry explains what happens to the conversation after file recovery (matching Pi checkpoint: ${checkpoint})`, async ({ page, request }) => {
    const company = await json(await request.post("/api/companies", { data: { name: `Recovery ${randomUUID()}` } }));
    const task = await json(await request.post(`/api/companies/${company.id}/issues`, {
      data: { title: "Review recovered work", status: "todo" },
    }));
    const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
    const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
    const sql = postgres(config.database.connectionString, { max: 1 });
    const agentId = randomUUID();
    try {
      await sql`insert into agents (id, company_id, name, adapter_type) values
        (${agentId}, ${company.id}, 'Writer', 'paperclip_runner')`;
      await seedRecoveredTask(sql, { companyId: company.id, issueId: task.id, agentId, status: "failed", checkpoint });
    } finally { await sql.end(); }

    const issue = await json(await request.get(`/api/issues/${task.id}`));
    const message = checkpoint
      ? "Saved work recovered. Retry continues the conversation from your saved files."
      : "Saved work recovered. Retry starts a new conversation from your saved files; earlier messages stay visible.";
    expect(issue.interruption).toMatchObject({ state: "failed", canRetry: true });
    expect.soft(issue.executionBlocker).toMatchObject({ canRetry: true, nextAction: message,
      workspaceRecovery: { status: "recovered", message } });

    await page.goto(`/${company.issuePrefix}/issues/${task.identifier}`);
    const retry = page.getByRole("button", { name: "Retry", exact: true }).first();
    await expect(retry).toBeVisible();
    await expect(retry).toBeEnabled();
    await expect(retry.locator("..")).toContainText(message);
  });
}
