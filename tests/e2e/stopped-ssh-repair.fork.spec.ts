import { randomUUID } from "node:crypto";
import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { test, expect } from "@playwright/test";
import { setup, json } from "./agent-chat.shared";

test.setTimeout(150_000);

const REPAIR_COPY = "Changes on the SSH host could not be saved.";
const SSH_REPAIR_NEXT_ACTION =
  "Stopped. Changes on the SSH host could not be saved. Your next message will wait. " +
  "Ask the host operator to verify the writer stopped and copy the task directory to a separate recovery location before reconciling this run.";

type SqlClient = ReturnType<typeof createSql>;

function createSql() {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
  return postgres(config.database.connectionString, { max: 1 });
}

async function createTask(request: Parameters<typeof setup>[0], companyId: string, title: string, extra: Record<string, unknown> = {}) {
  const response = await request.post(`/api/companies/${companyId}/issues`, {
    data: { title, description: `Task for ${title}`, ...extra },
  });
  expect(response.ok(), `create task ${title}: ${response.status()} ${await response.text()}`).toBe(true);
  return (await json(response)) as { id: string; identifier: string };
}

/** Seed the stopped SSH run and the board repair record `recordRepair` writes, without an SSH host or Runner. */
async function seedStoppedSshRepair(sql: SqlClient, input: {
  companyId: string;
  issueId: string;
  agentId: string;
  userId: string;
}) {
  const runId = randomUUID();
  const nativeSessionId = randomUUID();
  const leaseId = randomUUID();
  const environmentId = randomUUID();
  const workspaceId = randomUUID();
  const now = new Date();
  const stoppedAt = new Date(now.getTime() - 1_000);
  const startedAt = new Date(now.getTime() - 61_000);
  const resultJson = {
    personStop: { actorType: "user", actorId: input.userId, stoppedAt: stoppedAt.toISOString() },
    personStopped: true,
    cancellation: {
      source: "operator",
      expected: true,
      initiator: { type: "user", id: input.userId },
      reason: "operator_stop",
      recordedAt: stoppedAt.toISOString(),
    },
    executionCancellation: { state: "acknowledged", proof: "cancelled_before_start", acknowledgedAt: stoppedAt.toISOString() },
    cancelledByActorType: "user",
    cancelledByUserId: input.userId,
    workspaceRestoreFailure: "restore_failed",
  };
  const contextSnapshot = { issueId: input.issueId, taskId: input.issueId, wakeReason: "issue_commented" };
  await sql`
    insert into heartbeat_runs (
      id, company_id, agent_id, scope_kind, issue_id, invocation_source, trigger_detail, status,
      responsible_user_id, started_at, finished_at, result_json, runtime_mode, driver_kind,
      native_issue_id, native_session_id, runner_instance_id, context_snapshot, created_at, updated_at
    ) values (
      ${runId}::uuid, ${input.companyId}::uuid, ${input.agentId}::uuid, 'issue', ${input.issueId}::uuid,
      'on_demand', 'comment', 'cancelled', ${input.userId}, ${startedAt.toISOString()}::timestamptz,
      ${stoppedAt.toISOString()}::timestamptz, ${sql.json(resultJson)}, 'native', 'pi_rpc',
      ${input.issueId}::uuid, ${nativeSessionId}::uuid, ${randomUUID()}::uuid,
      ${sql.json(contextSnapshot)}, ${startedAt.toISOString()}::timestamptz,
      ${stoppedAt.toISOString()}::timestamptz
    )
  `;
  await sql`
    insert into issue_recovery_actions (
      id, company_id, source_issue_id, kind, status, owner_type, cause, fingerprint, evidence,
      next_action, attempt_count, outcome, resolved_at, created_at, updated_at
    ) values (
      ${randomUUID()}::uuid, ${input.companyId}::uuid, ${input.issueId}::uuid, 'active_run_watchdog',
      'resolved', 'board', 'native_continuation_requires_reconciliation',
      ${`stopped-ssh-workspace:${runId}`},
      ${sql.json({
        runId,
        workspaceRestoreFailure: "restore_failed",
        sshWorkspaceRepair: {
          reason: "history_unverified",
          workspaceId,
          epoch: 1,
          leaseId,
          environmentId,
          host: "ssh-host.example.test",
          remoteCwd: "/srv/paperclip/workspaces/task",
          sessionId: nativeSessionId,
        },
        automaticRecovery: {
          policy: "preserve_without_replay_v1",
          runId,
          replay: "blocked",
          actionOutcome: "unknown",
          recordedAt: stoppedAt.toISOString(),
        },
      })},
      ${SSH_REPAIR_NEXT_ACTION}, 1, 'blocked', ${stoppedAt.toISOString()}::timestamptz,
      ${stoppedAt.toISOString()}::timestamptz, ${stoppedAt.toISOString()}::timestamptz
    )
  `;
  await sql`
    insert into environment_leases (
      id, company_id, issue_id, heartbeat_run_id, status, lease_policy, provider, provider_lease_id, metadata
    ) values (
      ${leaseId}::uuid, ${input.companyId}::uuid, ${input.issueId}::uuid, ${runId}::uuid,
      'active', 'ephemeral', 'ssh', 'ssh://writer@ssh-host.example.test:22/srv/paperclip/workspaces/task',
      ${sql.json({ driver: "ssh", host: "ssh-host.example.test", port: 22, username: "writer",
        remoteWorkspacePath: "/srv/paperclip/workspaces", remoteCwd: "/srv/paperclip/workspaces/task" })}
    )
  `;
  await sql`
    update agents
    set adapter_type = 'paperclip_runner'
    where id = ${input.agentId}::uuid and company_id = ${input.companyId}::uuid
  `;
  await sql`
    update issues
    set assignee_agent_id = ${input.agentId}::uuid, status = 'in_progress',
        created_at = now() - interval '10 minutes', updated_at = now()
    where id = ${input.issueId}::uuid and company_id = ${input.companyId}::uuid
  `;
  return { runId };
}

async function deferredWakeCount(sql: SqlClient, companyId: string, agentId: string, issueId: string) {
  const rows = await sql`
    select count(*)::int as count
    from agent_wakeup_requests
    where company_id = ${companyId}::uuid
      and agent_id = ${agentId}::uuid
      and payload->>'issueId' = ${issueId}
      and status = 'deferred_issue_execution'
      and run_id is null
      and payload->>'commentId' is not null
  `;
  return rows[0].count as number;
}

test("a stopped SSH repair is named before and after a follow-up message, with no Retry", async ({ page, request }, testInfo) => {
  const f = await setup(request, { agentCount: 1 });
  const sql = createSql();
  try {
    const agent = f.agents[0]!;
    const task = await createTask(request, f.company.id, "Ship the remote workspace change");
    await seedStoppedSshRepair(sql, {
      companyId: f.company.id,
      issueId: task.id,
      agentId: agent.id,
      userId: "local-board",
    });

    await page.goto(`/${f.company.issuePrefix}/issues/${task.identifier}`);
    await expect(page.getByTestId("task-chat-composer-input")).toBeVisible({ timeout: 45_000 });

    const notice = page.getByRole("status", { name: "Task status" });
    await expect.soft(notice).toContainText(REPAIR_COPY, { timeout: 30_000 });
    await expect.soft(page.getByTestId("task-execution-retry")).toHaveCount(0);
    await page.screenshot({ path: testInfo.outputPath("before-follow-up.png"), fullPage: true });

    const input = page.getByTestId("task-chat-composer-input").locator('[contenteditable="true"]');
    await input.fill("Please continue after the SSH host repair.");
    await page.getByTestId("task-chat-composer-send").click();

    await expect.poll(
      () => deferredWakeCount(sql, f.company.id, agent.id, task.id),
      { timeout: 20_000, message: "follow-up comment should be saved as a deferred wake" },
    ).toBeGreaterThan(0);
    await expect(page.getByText("Please continue after the SSH host repair.").first()).toBeVisible({ timeout: 20_000 });

    await expect.soft(notice).toContainText(REPAIR_COPY, { timeout: 20_000 });
    await expect.soft(page.getByTestId("task-execution-retry")).toHaveCount(0);
    let queued: { executionWait?: { reason?: string; message?: string } } = {};
    await expect.poll(async () => {
      queued = await json(await request.get(`/api/issues/${task.id}/queued-comments`));
      return queued.executionWait?.reason;
    }, { timeout: 20_000, message: "follow-up comment should settle its saved wait" }).toBe("workspace_repair_required");
    expect(queued.executionWait?.message).toContain(REPAIR_COPY);
    expect(queued.executionWait?.message).not.toMatch(/start automatically/i);
    const queuedStrip = page.getByTestId("task-chat-queued-messages");
    await expect.soft(queuedStrip).toContainText("Held", { timeout: 20_000 });
    await expect.soft(queuedStrip).not.toContainText("start automatically");
    await expect.soft(page.locator("body")).not.toContainText("start automatically");
    await page.screenshot({ path: testInfo.outputPath("after-follow-up.png"), fullPage: true });
  } finally {
    await sql.end();
    await f.restore();
  }
});

test("a task with an ordinary blocker keeps its familiar blocked presentation", async ({ page, request }) => {
  const f = await setup(request, { agentCount: 1 });
  try {
    const blocker = await createTask(request, f.company.id, "Prepare the upstream change", { status: "todo" });
    const blocked = await createTask(request, f.company.id, "Wait for the upstream change", {
      status: "blocked",
      blockedByIssueIds: [blocker.id],
    });

    await page.goto(`/${f.company.issuePrefix}/issues/${blocked.identifier}`);
    const links = page.getByTestId("task-chat-blocker-links");
    await expect(links).toBeVisible({ timeout: 45_000 });
    await expect(links).toContainText("Blocked by");
    await expect(links).toContainText(blocker.identifier);
    await expect(links).toContainText("Prepare the upstream change");
  } finally {
    await f.restore();
  }
});
