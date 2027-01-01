import { randomUUID } from "node:crypto";
import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

test.setTimeout(150_000);

type SqlClient = ReturnType<typeof createSql>;

function createSql() {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
  return postgres(config.database.connectionString, { max: 1 });
}

/** The server saves once more by itself when a hold comes from an older way of saving, and offers no Retry until then. This hold is a current one. */
const capturePolicyVersion = Number(/REMOTE_WORKSPACE_CAPTURE_POLICY_VERSION = (\d+)/
  .exec(fs.readFileSync("server/src/services/remote-workspace-snapshot-archive.ts", "utf8"))![1]);

/** Seed a failed remote-workspace save whose only recovery blocker is a Git repository in the task's folder. */
async function seedGitRepositoryHold(sql: SqlClient, input: {
  companyId: string;
  issueId: string;
  agentId: string;
  /** What the save said. The default is a hold from before the save named the repository. */
  save?: { label: string; refusal: string; nextAction: string };
}) {
  const runId = randomUUID();
  const actionId = randomUUID();
  const environmentId = randomUUID();
  const workspaceId = randomUUID();
  const leaseId = randomUUID();
  const providerLeaseId = randomUUID();
  const remoteCwd = `/tmp/paperclip-git-object-missing/${workspaceId}`;
  const now = new Date();
  const startedAt = new Date(now.getTime() - 10 * 60_000);
  const finishedAt = new Date(now.getTime() - 60_000);
  await sql`
    insert into environments (id, name, driver)
    values (${environmentId}::uuid, ${`git-object-missing-${environmentId}`}, 'sandbox')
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
      'The workspace save was refused because a Git object is missing.', 'native', ${input.issueId}::uuid,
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
      'project_primary', 'Git object missing workspace', 'active', ${remoteCwd}, 'cloud_sandbox',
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
    state: "exhausted", attemptId: null, attempts: 6, retriesUsed: 5,
    firstFailureAt: now.getTime() - 60 * 60_000, nextAttemptAt: null,
    deadlineAt: now.getTime() + 20 * 60_000, providerCooldownAt: null,
    failure: {
      code: "export_interrupted", retryClass: "user_action_required",
      evidenceFingerprint: "a".repeat(64),
      cause: { label: input.save?.label ?? "git_object_missing", code: null, status: null },
      ...(input.save ? { refusal: input.save.refusal } : {}),
    },
    preservationOperationIds: [], freshAttemptRunId: null,
  };
  const workspaceRecovery = {
    schema: "paperclip.workspace-recovery.v1", runId, status: "blocked", stage: "restoring_files",
    attempt: 6, requestIds: [], retryable: true,
  };
  const nextAction = input.save?.nextAction
    ?? "Saving the agent's files stopped because a Git object is missing from a repository in the workspace.";
  await sql`
    insert into issue_recovery_actions (
      id, company_id, source_issue_id, kind, status, owner_type, cause, fingerprint, evidence,
      next_action, attempt_count, created_at, updated_at
    ) values (
      ${actionId}::uuid, ${input.companyId}::uuid, ${input.issueId}::uuid, 'active_run_watchdog', 'active',
      'board', 'native_workspace_sync_out_retry_exhausted', ${runId},
      ${sql.json({ runId, workspaceRecovery, systemRecovery })}, ${nextAction}, 6,
      ${finishedAt.toISOString()}::timestamptz, ${finishedAt.toISOString()}::timestamptz
    )
  `;
  await sql`
    update issues
    set assignee_agent_id = ${input.agentId}::uuid, status = 'blocked',
        execution_workspace_id = ${workspaceId}::uuid, updated_at = now()
    where id = ${input.issueId}::uuid and company_id = ${input.companyId}::uuid
  `;
  return { runId, actionId };
}

test("a missing-Git-object hold keeps Retry visible and pressing it records a task_retry receipt", async ({ page, request }) => {
  const f = await setup(request, { agentCount: 1 });
  const sql = createSql();
  try {
    const agent = f.agents[0]!;
    const task = await json(await request.post(`/api/companies/${f.company.id}/issues`, {
      data: { title: "Recover the refused workspace save", description: "Continue the saved work.", status: "todo", assigneeAgentId: agent.id },
    }));
    const seeded = await seedGitRepositoryHold(sql, {
      companyId: f.company.id, issueId: task.id, agentId: agent.id,
    });

    await page.goto(`/${f.company.issuePrefix}/issues/${task.identifier}`);
    await expect(page.getByTestId("task-chat-composer-input")).toBeVisible({ timeout: 45_000 });

    const retry = page.getByTestId("task-execution-retry");
    await expect(retry).toBeVisible({ timeout: 30_000 });
    await expect(retry).toBeEnabled();
    await expect(page.getByRole("status", { name: "Task status" })).toContainText("Git object is missing");
    await retry.click();

    const receipts = () => sql`
      select id, status from agent_wakeup_requests
      where company_id = ${f.company.id}::uuid
        and agent_id = ${agent.id}::uuid
        and reason = 'task_retry'
        and payload->>'issueId' = ${task.id}
    `;
    await expect.poll(async () => (await receipts()).length, {
      timeout: 20_000, message: "pressing Retry should record a task_retry receipt",
    }).toBeGreaterThan(0);
    const rows = await receipts();
    expect(rows, `Retry receipt for run ${seeded.runId}`).toHaveLength(1);
  } finally {
    await sql.end();
    await f.restore();
  }
});

// The person has to know which repository it is: the task's folder can hold several.
for (const { name, save, says } of [
  { name: "a repository that lost an object", says: "a Git object is missing from the Git repository at work/repository",
    save: { label: "git_object_missing", refusal: "remote_workspace_archive_git_object_missing: repo=work/repository",
      nextAction: "Saving the agent's files stopped because a Git object is missing from the Git repository at work/repository." } },
  { name: "a repository that Git cannot read", says: "Git cannot read the Git repository at work/repository",
    save: { label: "git_repository_unreadable", refusal: "remote_workspace_archive_git_repository_unreadable: repo=work/repository",
      nextAction: "Saving the agent's files stopped because Git cannot read the Git repository at work/repository." } },
  { name: "a repository whose path is not shown", says: "Git cannot read the workspace's Git repository #2 of 3, whose path is not shown",
    save: { label: "git_repository_unreadable", refusal: "remote_workspace_archive_invalid_git_repository: repo=#2 of 3",
      nextAction: "Saving the agent's files stopped because Git cannot read the workspace's Git repository #2 of 3, whose path is not shown." } },
]) test(`the task's page names ${name} and offers Retry`, async ({ page, request }) => {
  const f = await setup(request, { agentCount: 1 });
  const sql = createSql();
  try {
    const agent = f.agents[0]!;
    const task = await json(await request.post(`/api/companies/${f.company.id}/issues`, {
      data: { title: "Recover the refused workspace save", description: "Continue the saved work.", status: "todo", assigneeAgentId: agent.id },
    }));
    await seedGitRepositoryHold(sql, { companyId: f.company.id, issueId: task.id, agentId: agent.id, save });

    await page.goto(`/${f.company.issuePrefix}/issues/${task.identifier}`);
    const status = page.getByRole("status", { name: "Task status" });
    await expect(status).toContainText(says, { timeout: 45_000 });
    await expect(status).not.toContainText("remote_workspace_archive");
    await expect(page.getByTestId("task-execution-retry")).toBeEnabled();
    await test.info().attach("page", { body: await page.screenshot(), contentType: "image/png" });
  } finally {
    await sql.end();
    await f.restore();
  }
});
