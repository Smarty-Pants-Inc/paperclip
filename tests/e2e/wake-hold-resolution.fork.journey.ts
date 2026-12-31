import { randomUUID } from "node:crypto";
import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test, type APIResponse } from "@playwright/test";

async function json(response: APIResponse) {
  expect(response.ok(), `HTTP ${response.status()}`).toBe(true);
  return response.json();
}

// The board opens a task after a no-replay decision. Seed the historical failure and
// the automatic receipt, not a person's comment. The real API and page read them.
test("the Retry card names the automatic wake saved behind a settled hold", async ({ page }) => {
  const api = page.request;
  const company = await json(await api.post("/api/companies", { data: { name: `Saved wake ${randomUUID()}` } }));
  const agent = await json(await api.post(`/api/companies/${company.id}/agents`, { data: {
    name: "Recovery worker", role: "engineer", adapterType: "process", adapterConfig: { command: "/usr/bin/false" },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
  } }));
  const task = await json(await api.post(`/api/companies/${company.id}/issues`, { data: {
    title: "Continue after recovery", status: "backlog", assigneeAgentId: agent.id,
  } }));
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const sql = createRequire(path.resolve("packages/db/package.json"))("postgres")(config.database.connectionString, { max: 1 });
  const runId = randomUUID(), recoveryActionId = randomUUID();
  try {
    await sql`insert into heartbeat_runs (id, company_id, agent_id, issue_id, native_issue_id, status, runtime_mode,
      runtime_mode_resolved_at, started_at, finished_at, error_code, error, context_snapshot, runner_profile_json)
      values (${runId}, ${company.id}, ${agent.id}, ${task.id}, ${task.id}, 'failed', 'native', now(), now(), now(),
        'provider_auth_failed', 'The run ended.', ${sql.json({ issueId: task.id })}, ${sql.json({ mode: "native" })})`;
    await sql`insert into issue_recovery_actions (id, company_id, source_issue_id, kind, status, outcome, owner_type,
      cause, fingerprint, next_action, resolved_at, attempt_count, max_attempts, evidence)
      values (${recoveryActionId}, ${company.id}, ${task.id}, 'active_run_watchdog', 'resolved', 'blocked', 'system',
        'native_continuation_requires_reconciliation', ${`native-continuation:${runId}`}, 'The run stopped.', now(), 1, 3,
        ${sql.json({ runId, automaticRecovery: { policy: "preserve_without_replay_v1", runId,
          replay: "blocked", actionOutcome: "unknown", recordedAt: new Date().toISOString() } })})`;
    await sql`insert into agent_wakeup_requests (company_id, agent_id, source, trigger_detail, reason, status,
      requested_by_actor_type, requested_by_actor_id, payload)
      values (${company.id}, ${agent.id}, 'automation', 'system', 'issue_children_completed', 'deferred_issue_execution',
        'system', 'native-status-committer', ${sql.json({ issueId: task.id, executionWait: { reason: "execution_recovery", recoveryActionId } })})`;
    await sql`update issues set status = 'in_progress', updated_at = now() where id = ${task.id}`;
    const detail = await json(await api.get(`/api/issues/${task.id}`));
    expect(detail.executionBlocker).toMatchObject({ recoveryActionId, savedMessageCount: 0 });
    await page.goto(`/${company.issuePrefix}/issues/${task.identifier}`);
    const card = page.getByRole("status", { name: "Task status" });
    for (const width of [1280, 390]) {
      await page.setViewportSize({ width, height: 844 });
      await expect(card.getByRole("button", { name: "Retry", exact: true })).toBeEnabled();
      await expect(card).toContainText("1 saved wake is waiting for this task.");
      await expect(card).toBeVisible();
    }
  } finally {
    await sql.end();
  }
});
