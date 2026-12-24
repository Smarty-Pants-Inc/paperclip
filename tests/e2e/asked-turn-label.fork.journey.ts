// Ours (fork-only): a native run that ended by asking the person (request_human_input) must read
// "Waiting for your answer" on the real task chat, not "Run cancelled"/"Couldn't finish". A run a person stopped
// keeps its usual "Stopped" words, and a system-cancelled queued run stays hidden / unchanged.
import { randomUUID } from "node:crypto";
import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { test, expect } from "@playwright/test";
import { setup, json } from "./agent-chat.shared";

test.setTimeout(150_000);

type SqlClient = ReturnType<typeof createSql>;

function createSql() {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
  return postgres(config.database.connectionString, { max: 1 });
}

async function createTask(request: Parameters<typeof setup>[0], companyId: string, title: string) {
  const response = await request.post(`/api/companies/${companyId}/issues`, {
    data: { title, description: `Task for ${title}`, status: "todo" },
  });
  expect(response.ok(), `create task ${title}: ${response.status()} ${await response.text()}`).toBe(true);
  return (await json(response)) as { id: string; identifier: string };
}

async function assignTask(sql: SqlClient, companyId: string, issueId: string, agentId: string) {
  await sql`
    update issues
    set assignee_agent_id = ${agentId}::uuid, status = 'in_progress',
        created_at = now() - interval '10 minutes', updated_at = now()
    where id = ${issueId}::uuid and company_id = ${companyId}::uuid
  `;
  await sql`
    update agents set adapter_type = 'paperclip_runner', updated_at = now()
    where id = ${agentId}::uuid and company_id = ${companyId}::uuid
  `;
}

async function seedRun(sql: SqlClient, input: {
  companyId: string;
  issueId: string;
  agentId: string;
  status: "cancelled";
  started: boolean;
  errorCode?: string | null;
  resultJson: Record<string, unknown>;
}) {
  const runId = randomUUID();
  const now = new Date();
  const startedAt = input.started ? new Date(now.getTime() - 60_000) : null;
  const finishedAt = new Date(now.getTime() - 1_000);
  await sql`
    insert into heartbeat_runs (
      id, company_id, agent_id, scope_kind, issue_id, invocation_source, trigger_detail, status,
      error_code, responsible_user_id, started_at, finished_at, result_json, runtime_mode, driver_kind,
      native_issue_id, native_session_id, runner_instance_id, context_snapshot, created_at, updated_at
    ) values (
      ${runId}::uuid, ${input.companyId}::uuid, ${input.agentId}::uuid, 'issue', ${input.issueId}::uuid,
      'on_demand', 'comment', ${input.status}, ${input.errorCode ?? null}, 'local-board',
      ${startedAt ? startedAt.toISOString() : null}::timestamptz, ${finishedAt.toISOString()}::timestamptz,
      ${sql.json(input.resultJson)}, 'native', 'pi_rpc',
      ${input.issueId}::uuid, ${randomUUID()}::uuid, ${randomUUID()}::uuid,
      ${sql.json({ issueId: input.issueId, taskId: input.issueId, wakeReason: "issue_commented" })},
      ${(startedAt ?? finishedAt).toISOString()}::timestamptz, ${finishedAt.toISOString()}::timestamptz
    )
  `;
  return runId;
}

test("an asked turn that recorded turn.cancelled reads waiting for your answer, not cancelled", async ({ page, request }) => {
  const f = await setup(request, { agentCount: 1 });
  const sql = createSql();
  try {
    const agent = f.agents[0]!;
    const task = await createTask(request, f.company.id, "Pick the release window");
    const runId = await seedRun(sql, {
      companyId: f.company.id, issueId: task.id, agentId: agent.id, status: "cancelled", started: true,
      resultJson: {
        stopReason: "completed",
        prpRunTerminalState: "succeeded",
        prpTurnTerminalState: "completed",
        terminal: {
          schema: "paperclip.prp.terminal.v1", turnTerminalState: "completed", runTerminalState: "succeeded",
          reportedWorkDisposition: "yielded",
          stopReason: { schema: "paperclip.prp.stop_reason.v1", code: "completed" },
        },
      },
    });
    await sql`
      insert into issue_thread_interactions (
        id, company_id, issue_id, kind, status, continuation_policy, source_run_id,
        created_by_agent_id, addressee_user_id, title, payload, created_at, updated_at
      ) values (
        ${randomUUID()}::uuid, ${f.company.id}::uuid, ${task.id}::uuid, 'ask_user_questions', 'pending',
        'wake_assignee', ${runId}::uuid, ${agent.id}::uuid, 'local-board', 'Choose a release window',
        ${sql.json({ version: 1, questions: [{
          id: "window", prompt: "Which window should I use?", selectionMode: "single", required: true,
          options: [{ id: "morning", label: "Morning" }, { id: "evening", label: "Evening" }],
        }] })}, now(), now()
      )
    `;

    await assignTask(sql, f.company.id, task.id, agent.id);

    await page.goto(`/${f.company.issuePrefix}/issues/${task.identifier}`);
    const thread = page.getByTestId("task-chat-thread");
    await expect(page.getByTestId("task-chat-composer-input")).toBeVisible({ timeout: 45_000 });
    await expect(thread.getByText("Waiting for your answer").first()).toBeVisible({ timeout: 30_000 });
    await expect(thread.getByText("Run cancelled")).toHaveCount(0);
    await expect(thread.getByText("Couldn't finish")).toHaveCount(0);
    await expect(thread.getByText("Run failed")).toHaveCount(0);
  } finally {
    await sql.end();
    await f.restore();
  }
});

test("a person-stopped run keeps its usual Stopped words", async ({ page, request }) => {
  const f = await setup(request, { agentCount: 1 });
  const sql = createSql();
  try {
    const agent = f.agents[0]!;
    const task = await createTask(request, f.company.id, "Stop a running turn");
    await seedRun(sql, {
      companyId: f.company.id, issueId: task.id, agentId: agent.id, status: "cancelled", started: true,
      resultJson: {
        personStop: { actorType: "user", actorId: "local-board", stoppedAt: new Date().toISOString() },
        personStopped: true,
        cancelledByActorType: "user",
        cancelledByUserId: "local-board",
        stopReason: "cancelled",
      },
    });

    await assignTask(sql, f.company.id, task.id, agent.id);

    await page.goto(`/${f.company.issuePrefix}/issues/${task.identifier}`);
    const thread = page.getByTestId("task-chat-thread");
    await expect(page.getByTestId("task-chat-composer-input")).toBeVisible({ timeout: 45_000 });
    await expect(thread.getByText("Stopped").first()).toBeVisible({ timeout: 30_000 });
    await expect(thread.getByText("Waiting for your answer")).toHaveCount(0);
  } finally {
    await sql.end();
    await f.restore();
  }
});

test("a system-cancelled queued run is unchanged", async ({ page, request }) => {
  const f = await setup(request, { agentCount: 1 });
  const sql = createSql();
  try {
    const agent = f.agents[0]!;
    const task = await createTask(request, f.company.id, "Superseded queued chat turn");
    await seedRun(sql, {
      companyId: f.company.id, issueId: task.id, agentId: agent.id, status: "cancelled", started: false,
      errorCode: "chat_completion_superseded",
      resultJson: { stopReason: "cancelled" },
    });

    await assignTask(sql, f.company.id, task.id, agent.id);

    await page.goto(`/${f.company.issuePrefix}/issues/${task.identifier}`);
    const thread = page.getByTestId("task-chat-thread");
    await expect(page.getByTestId("task-chat-composer-input")).toBeVisible({ timeout: 45_000 });
    await expect(thread.getByText("Waiting for your answer")).toHaveCount(0);
    await expect(thread.getByText("Run cancelled")).toHaveCount(0);
  } finally {
    await sql.end();
    await f.restore();
  }
});
