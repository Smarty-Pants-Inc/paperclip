import { randomUUID } from "node:crypto";
import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";
import { REMOTE_WORKSPACE_CAPTURE_POLICY_VERSION as capturePolicyVersion } from "../../server/src/services/remote-workspace-snapshot-archive";

test.setTimeout(150_000);
test.use({ video: "on" });

type SqlClient = ReturnType<typeof createSql>;

function createSql() {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
  return postgres(config.database.connectionString, { max: 1 });
}

/** Seed a failed remote-workspace save whose only recovery blocker is a file the sandbox user cannot read. */
async function seedUnreadableFileHold(sql: SqlClient, input: {
  companyId: string;
  issueId: string;
  agentId: string;
}) {
  const runId = randomUUID();
  const actionId = randomUUID();
  const environmentId = randomUUID();
  const workspaceId = randomUUID();
  const leaseId = randomUUID();
  const providerLeaseId = randomUUID();
  const remoteCwd = `/tmp/paperclip-unreadable-file/${workspaceId}`;
  const now = new Date();
  const startedAt = new Date(now.getTime() - 10 * 60_000);
  const finishedAt = new Date(now.getTime() - 60_000);
  await sql`
    insert into environments (id, name, driver)
    values (${environmentId}::uuid, ${`unreadable-file-${environmentId}`}, 'sandbox')
  `;
  await sql`
    insert into heartbeat_runs (
      id, company_id, agent_id, scope_kind, issue_id, invocation_source, trigger_detail, status,
      responsible_user_id, started_at, finished_at, error_code, error, runtime_mode, native_issue_id,
      context_snapshot, runner_profile_json, created_at, updated_at
    ) values (
      ${runId}::uuid, ${input.companyId}::uuid, ${input.agentId}::uuid, 'issue', ${input.issueId}::uuid,
      'on_demand', 'manual', 'failed', 'local-board', ${startedAt.toISOString()}::timestamptz,
      ${finishedAt.toISOString()}::timestamptz, 'native_workspace_sync_out_retry_exhausted',
      'The workspace save was refused.', 'native', ${input.issueId}::uuid,
      ${sql.json({ issueId: input.issueId })},
      ${sql.json({ adapterDispatch: { adapterType: "paperclip_runner" }, remoteWorkspace: {
        schema: "paperclip.remote-workspace-run.v1", workspaceId, leaseId, providerLeaseId, remoteCwd,
        epoch: 1, state: "prepared", snapshotId: null,
      } })},
      ${startedAt.toISOString()}::timestamptz, ${finishedAt.toISOString()}::timestamptz
    )
  `;
  await sql`
    insert into execution_workspaces (
      id, company_id, source_issue_id, mode, strategy_type, name, status, cwd, provider_type, metadata
    ) values (
      ${workspaceId}::uuid, ${input.companyId}::uuid, ${input.issueId}::uuid, 'isolated_workspace',
      'project_primary', 'Unreadable file workspace', 'active', ${remoteCwd}, 'cloud_sandbox',
      ${sql.json({ remoteWorkspace: {
        schema: "paperclip.remote-workspace.v1", epoch: 1, snapshotId: null, source: { kind: "empty" },
        location: { environmentId, leaseId, providerLeaseId, remoteCwd },
        writerRunId: runId, dirty: true,
      } })}
    )
  `;
  await sql`
    insert into environment_leases (
      id, company_id, environment_id, execution_workspace_id, issue_id, heartbeat_run_id, status,
      lease_policy, provider, provider_lease_id, released_at, cleanup_status, metadata
    ) values (
      ${leaseId}::uuid, ${input.companyId}::uuid, ${environmentId}::uuid, ${workspaceId}::uuid,
      ${input.issueId}::uuid, ${runId}::uuid, 'released', 'reuse_by_environment', 'daytona',
      ${providerLeaseId}, ${finishedAt.toISOString()}::timestamptz, 'success',
      ${sql.json({ remoteCwd, agentId: input.agentId })}
    )
  `;
  const generationId = randomUUID();
  const systemRecovery = {
    schema: "paperclip.system-recovery.v1", policyVersion: 1, capturePolicyVersion,
    sourceRunId: runId, revision: 6, generationId, intentId: null, phase: "preserve_files",
    state: "exhausted", attemptId: null, attempts: 1, retriesUsed: 0,
    firstFailureAt: now.getTime() - 60 * 60_000, nextAttemptAt: null,
    deadlineAt: now.getTime() + 20 * 60_000, providerCooldownAt: null,
    failure: {
      code: "export_interrupted", retryClass: "user_action_required",
      evidenceFingerprint: "a".repeat(64),
      cause: { label: "unreadable_file", code: null, status: null },
    },
    preservationOperationIds: [], freshAttemptRunId: null,
  };
  const workspaceRecovery = {
    schema: "paperclip.workspace-recovery.v1", runId, status: "blocked", stage: "restoring_files",
    attempt: 1, requestIds: [], retryable: true,
  };
  const nextAction = "Saving the agent’s files stopped.";
  await sql`
    insert into issue_recovery_actions (
      id, company_id, source_issue_id, kind, status, owner_type, cause, fingerprint, evidence,
      next_action, attempt_count, created_at, updated_at
    ) values (
      ${actionId}::uuid, ${input.companyId}::uuid, ${input.issueId}::uuid, 'active_run_watchdog', 'active',
      'board', 'native_workspace_sync_out_retry_exhausted', ${runId},
      ${sql.json({ runId, workspaceRecovery, systemRecovery })}, ${nextAction}, 1,
      ${finishedAt.toISOString()}::timestamptz, ${finishedAt.toISOString()}::timestamptz
    )
  `;
  await sql`
    update issues
    set assignee_agent_id = ${input.agentId}::uuid, status = 'blocked',
        execution_workspace_id = ${workspaceId}::uuid, updated_at = now()
    where id = ${input.issueId}::uuid and company_id = ${input.companyId}::uuid
  `;
  return runId;
}

for (const [device, width, height] of [["desktop", 1280, 800], ["phone", 390, 844]] as const) {
  test.describe(device, () => {
    test.use({ viewport: { width, height }, isMobile: device === "phone", hasTouch: device === "phone" });
    test("explains the unreadable file and records one Retry for the held turn", async ({ page, request }) => {
      const f = await setup(request);
      const sql = createSql();
      try {
        // Assign only in the held state below. Assigning a todo would start an unrelated, newer run.
        const task = await json(await request.post(`/api/companies/${f.company.id}/issues`, {
          data: { title: "Recover the workspace save", status: "backlog" },
        }));
        const runId = await seedUnreadableFileHold(sql, { companyId: f.company.id, issueId: task.id, agentId: f.agent.id });
        console.log(device, task.identifier, runId);
        await page.goto(`/${f.company.issuePrefix}/issues/${task.identifier}`);
        const panel = page.getByTestId("retained-file-recovery");
        await expect(panel).toBeVisible({ timeout: 45_000 });
        await panel.scrollIntoViewIfNeeded();
        await expect(panel).toContainText("not allowed to read");
        await expect(panel).toContainText("last saved files");
        await expect(panel).toContainText("kept aside");
        const retry = page.getByTestId("task-execution-retry");
        await expect(retry).toBeEnabled();
        const response = page.waitForResponse(r => r.url().endsWith(`/issues/${task.id}/retry`) && r.request().method() === "POST");
        await retry.click();
        const receipt = await response;
        expect(receipt.ok()).toBe(true);
        expect(receipt.request().postDataJSON()).toMatchObject({ observedRunId: runId });
        const rows = await sql`select id, payload#>>'{taskRetry,sourceRunId}' as source from agent_wakeup_requests
          where company_id = ${f.company.id}::uuid
          and reason = 'task_retry' and payload->>'issueId' = ${task.id}`;
        expect(rows).toMatchObject([{ source: runId }]);
      } finally {
        await sql.end();
        await f.restore();
      }
    });
  });
}
