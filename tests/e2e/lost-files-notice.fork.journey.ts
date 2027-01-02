import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import fs from "node:fs";
import { createRequire } from "node:module";
import os from "node:os";
import path from "node:path";
import { expect, test, type APIRequestContext } from "@playwright/test";
import { json } from "./agent-chat.shared";

// A person presses Retry on work whose unsaved files are gone for good. The server goes on in a new workspace and says
// so in a notice. The task page must still show that notice after the work has gone on.

function createSql() {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
  return postgres(config.database.connectionString, { max: 1 });
}

/** A task held as a lost sandbox leaves it: a failed run, and saved files that cannot be recovered. */
async function lostFiles(request: APIRequestContext, sql: ReturnType<typeof createSql>) {
  const company = await json(await request.post("/api/companies", { data: { name: `Lost files ${Date.now()}` } }));
  const agentId = randomUUID(), runId = randomUUID();
  await sql`insert into agents (id, company_id, name, role, adapter_type, status)
    values (${agentId}::uuid, ${company.id}::uuid, 'Test worker', 'engineer', 'paperclip_runner', 'idle')`;
  const issue = await json(await request.post(`/api/companies/${company.id}/issues`, { data: { title: "Sort the sample list", status: "backlog" } }));
  await sql`update issues set status = 'blocked', assignee_agent_id = ${agentId}::uuid, blocked_transition_at = now() where id = ${issue.id}::uuid`;

  // The run's process is a real one that has ended, recorded as the server records it: a Retry needs that proof.
  const startedAt = new Date(Date.now() - 60_000);
  const child = execFile(process.execPath, ["-e", "process.exit(0)"]);
  await new Promise((resolve) => child.on("exit", resolve));
  const messageId = randomUUID();
  await sql`insert into issue_comments (id, company_id, issue_id, author_type, author_user_id, body, created_at)
    values (${messageId}::uuid, ${company.id}::uuid, ${issue.id}::uuid, 'user', 'local-board', 'Please sort the sample list.',
      ${new Date(startedAt.getTime() - 1_000).toISOString()}::timestamptz)`;
  await sql`insert into heartbeat_runs (id, company_id, agent_id, scope_kind, issue_id, native_issue_id, status, runtime_mode,
      error, error_code, process_pid, process_started_at, started_at, finished_at, created_at, context_snapshot, runner_profile_json)
    values (${runId}::uuid, ${company.id}::uuid, ${agentId}::uuid, 'issue', ${issue.id}::uuid, ${issue.id}::uuid, 'failed', 'native',
      'Native session failed', 'adapter_failed', ${child.pid!}, ${startedAt.toISOString()}::timestamptz,
      ${startedAt.toISOString()}::timestamptz, now(), ${startedAt.toISOString()}::timestamptz,
      ${sql.json({ issueId: issue.id, wakeCommentId: messageId, wakeCommentIds: [messageId] })},
      ${sql.json({ remoteWorkspace: { state: "prepared" } })})`;
  await sql`insert into heartbeat_run_events (company_id, run_id, agent_id, seq, event_type, stream, level, message, payload)
    values (${company.id}::uuid, ${runId}::uuid, ${agentId}::uuid, 1, 'native.process_identity_recorded', 'system', 'info', 'Process ended',
      ${sql.json({ targetKind: "local", hostname: os.hostname(), processPid: child.pid, processGroupId: null, processStartedAt: startedAt.toISOString() })})`;

  const evidence = { runId,
    systemRecovery: { schema: "paperclip.system-recovery.v1", policyVersion: 1, sourceRunId: runId, revision: 1, generationId: randomUUID(),
      intentId: null, phase: "verify_execution", state: "exhausted", attemptId: null, attempts: 6, retriesUsed: 5,
      firstFailureAt: Date.now(), nextAttemptAt: null, deadlineAt: null, providerCooldownAt: null,
      failure: { code: "source_unavailable", retryClass: "service_required", evidenceFingerprint: "a".repeat(64) },
      preservationOperationIds: [], freshAttemptRunId: null, capturePolicyVersion: 3 },
    workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId, stage: "verifying_stop", status: "blocked", attempt: 6,
      attemptLimit: 6, requestIds: [], retryable: true } };
  await sql`insert into issue_recovery_actions (company_id, source_issue_id, kind, cause, fingerprint, status, owner_type, next_action, evidence)
    values (${company.id}::uuid, ${issue.id}::uuid, 'active_run_watchdog', 'native_workspace_sync_out_retry_exhausted', ${randomUUID()},
      'active', 'board', 'Saved files cannot be recovered.', ${sql.json(evidence)})`;

  const route = `/${company.issuePrefix}/issues/${issue.identifier}`;
  return { company, issue, runId, route };
}

for (const width of [1280, 390]) {
  test(`after a Retry without the lost files, the task says files are missing (${width}px)`, async ({ page, request }, info) => {
    await page.setViewportSize({ width, height: 844 });
    const original = await json(await request.get("/api/instance/settings/experimental"));
    await json(await request.patch("/api/instance/settings/experimental", { data: { enableNativeRunner: true } }));
    const sql = createSql();
    let companyId: string | undefined;
    try {
      const f = await lostFiles(request, sql);
      companyId = f.company.id;
      const notice = page.getByText("Some files were not recovered", { exact: true });

      await page.goto(f.route);
      await page.getByRole("button", { name: "Retry", exact: true }).click({ timeout: 30_000 });

      await expect.poll(async () => (await json(await request.get(`/api/issues/${f.issue.id}/comments`)) as any[])
        .filter((comment) => comment.metadata?.kind === "unrecovered_files_notice").length, { timeout: 30_000 }).toBe(1);
      // This test server has no runner, so the new run cannot get far, and what happens after it varies. Settle it: stop
      // the agent, and record every newer run as ended, with nothing left holding the work.
      const runs = async () => await json(await request.get(`/api/issues/${f.issue.id}/runs`)) as any[];
      await sql`update agents set status = 'paused' where company_id = ${f.company.id}::uuid`;
      await expect.poll(async () => (await runs()).some((run) => run.runId !== f.runId) &&
        !(await runs()).some((run) => run.status === "running"), { timeout: 60_000 }).toBe(true);
      await sql`update heartbeat_runs set status = 'failed', error = 'Native session failed', error_code = 'adapter_failed',
        result_json = null, native_phase = 'committed', started_at = coalesce(started_at, created_at), finished_at = now()
        where company_id = ${f.company.id}::uuid and id <> ${f.runId}::uuid`;
      await sql`delete from issue_recovery_actions where company_id = ${f.company.id}::uuid`;
      await sql`delete from native_run_finalizations where company_id = ${f.company.id}::uuid`;
      await page.reload();
      await page.waitForLoadState("networkidle");
      // A run's "Couldn't finish" line is drawn from the run history. Until the page has that history (the older part too,
      // on a task), it cannot know that a newer run replaced the stopped one, and shows any notice.
      const more = page.getByRole("button", { name: "More messages" });
      const ended = page.getByText(/Couldn't finish after/).first();
      await expect(more.or(ended).first()).toBeVisible({ timeout: 30_000 });
      if (await more.count()) await more.click();
      await expect(more).toHaveCount(0);
      await page.waitForLoadState("networkidle");
      await expect(ended).toBeVisible({ timeout: 30_000 });
      await expect(notice).toBeVisible();
      await page.screenshot({ path: info.outputPath(`task-${width}.png`) });
    } finally {
      await sql.end();
      if (companyId) await request.delete(`/api/companies/${companyId}`);
      await request.patch("/api/instance/settings/experimental", {
        data: { enableNativeRunner: original.enableNativeRunner },
      });
    }
  });
}
