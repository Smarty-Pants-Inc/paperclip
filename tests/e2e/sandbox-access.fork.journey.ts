import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test } from "@playwright/test";
import { json } from "./agent-chat.shared";

// Open an existing failure, including one saved before the wording changed. Only the
// starting history is seeded. The Runner integration exercises the actual 403 and 404.
async function savedFailure(companyId: string, agentId: string, issueId: string, diagnostic: string) {
  const config = JSON.parse(await readFile(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
  const sql = postgres(config.database.connectionString, { max: 1 });
  const id = randomUUID();
  try {
    await sql`
      with failed as (
        insert into heartbeat_runs (id, company_id, agent_id, issue_id, scope_kind, responsible_user_id,
          invocation_source, trigger_detail, status, context_snapshot, started_at, finished_at, error_code, error)
        values (${id}, ${companyId}, ${agentId}, ${issueId}, 'issue', 'local-board', 'automation', 'system',
          'failed', ${sql.json({ issueId })}, now(), now(), 'reusable_sandbox_resume_failed',
          ${`Reusable sandbox lease "private-box" could not be resumed (cause=${diagnostic}); the lease was preserved and no replacement was created.`})
      )
      update issues set assignee_agent_id = ${agentId}, status = 'blocked'
      where company_id = ${companyId} and id = ${issueId}
    `;
    return id;
  } finally { await sql.end(); }
}

test.use({ video: "on" });

for (const phone of [false, true]) {
  test.describe(phone ? "phone" : "desktop", () => {
    test.use({ viewport: phone ? { width: 390, height: 844 } : { width: 1280, height: 800 },
      isMobile: phone, hasTouch: phone });
    test("the reader knows who can restore sandbox access before trying again", async ({ page, request }) => {
      const company = await json(await request.post("/api/companies", { data: { name: `Ledger ${randomUUID()}` } }));
      const root = `/api/companies/${company.id}`;
      const agent = await json(await request.post(`${root}/agents`, { data: {
        name: "Ledger assistant", role: "engineer", adapterType: "process",
        adapterConfig: { command: "/usr/bin/true" }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
      } }));
      const task = await json(await request.post(`${root}/issues`, { data: {
        title: "Check the ledger", description: "Check April too.", status: "backlog",
      } }));
      const failed = await savedFailure(company.id, agent.id, task.id,
        phone ? "provider_error status=403" : "provider_access_denied");
      await page.goto(`/${company.issuePrefix}/issues/${task.identifier}`);
      const notice = page.getByRole("status", { name: "Task status" });
      await expect(notice).toContainText("administrator", { timeout: 25_000 });
      await expect(notice).toContainText(/sandbox.*denied access.*restore access.*then retry/i);
      await expect(page.getByText(/press retry|private-box|provider_access_denied/i)).toHaveCount(0);
      const retry = page.getByRole("button", { name: "Retry", exact: true });
      await expect(retry).toBeEnabled();
      const response = page.waitForResponse(r => r.url().endsWith(`/api/issues/${task.id}/retry`) && r.request().method() === "POST");
      await retry.click();
      const sent = await response;
      expect(sent.ok()).toBe(true);
      expect(sent.request().postDataJSON().observedRunId).toBe(failed);
      await expect.poll(async () => (await json(await request.get(`${root}/heartbeat-runs?limit=10`)))
        .filter((run: { status: string }) => run.status === "succeeded").length).toBe(1);
      await expect(page.getByText(/administrator.*sandbox|sandbox.*administrator/i)).toHaveCount(0);
    });
  });
}
