import { randomUUID } from "node:crypto";
import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

test.setTimeout(150_000);

// Paperclip has stopped trying to get a computer for a task. Only somebody who has the button is told to press Retry; a reader is told
// who can. The server sends both sentences (held-task-goes-on.fork.integration.test.ts), the page chooses.
test("a task that got no computer tells only a person who may retry it to press Retry", async ({ page, request }) => {
  const f = await setup(request);
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const sql = createRequire(path.resolve("packages/db/package.json"))("postgres")(config.database.connectionString, { max: 1 });
  try {
    const task = await json(await request.post(`/api/companies/${f.company.id}/issues`, { data: { title: "Write the catalogue texts", status: "backlog" } }));
    // As the server leaves it after 30 hours without a computer.
    const runId = randomUUID();
    await sql`insert into heartbeat_runs (id, company_id, agent_id, scope_kind, issue_id, invocation_source, trigger_detail, status, started_at, finished_at,
        error, error_code, result_json, runtime_mode, context_snapshot)
      values (${runId}, ${f.company.id}, ${f.agent.id}, 'issue', ${task.id}, 'automation', 'system', 'failed', now(), now(), 'No machine is available', 'setup_failed',
        ${sql.json({ failureCause: "lease_acquire_failed", executionRecovery: { kind: "bootstrap", providerWorkStarted: false } })}, 'legacy',
        ${sql.json({ issueId: task.id, taskId: task.id })})`;
    await sql`update issues set status = 'blocked', assignee_agent_id = ${f.agent.id}, blocked_transition_at = now() where id = ${task.id}`;
    await sql`insert into issue_recovery_actions (company_id, source_issue_id, kind, status, owner_type, cause, fingerprint, next_action, evidence)
      values (${f.company.id}, ${task.id}, 'stranded_assigned_issue', 'active', 'board', 'setup_failed', ${runId}, 'Press Retry.',
        ${sql.json({ latestRunId: runId, setupWait: { missing: "computer", personMessage: false, since: new Date(Date.now() - 30 * 3_600_000).toISOString(), stoppedAt: new Date().toISOString() } })})`;

    const notice = page.getByTestId("task-no-computer"), retry = page.getByTestId("task-execution-retry");
    await page.goto(`/${f.company.issuePrefix}/issues/${task.identifier}`);
    await expect(notice).toContainText("Still no computer after 30 hours", { timeout: 30_000 });
    await expect(notice).toContainText("Nothing starts until you press Retry.");
    await expect(notice.getByTestId("task-execution-retry")).toBeVisible();

    // The same task for somebody who only reads here.
    await page.route("**/api/cli-auth/me", async route => {
      const response = await route.fetch(), access = await response.json();
      await route.fulfill({ response, json: { ...access, isInstanceAdmin: false, source: "session",
        memberships: [{ companyId: f.company.id, membershipRole: "viewer", status: "active" }] } });
    });
    await page.reload();
    await expect(notice).toContainText("Nothing starts until someone who may retry this task does.", { timeout: 30_000 });
    await expect(notice).not.toContainText("press Retry");
    await expect(retry).toHaveCount(0);
  } finally {
    await sql.end();
    await f.restore();
  }
});
