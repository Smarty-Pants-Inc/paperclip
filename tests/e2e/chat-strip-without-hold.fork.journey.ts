import { randomUUID } from "node:crypto";
import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test, type APIRequestContext, type Page } from "@playwright/test";
import { json, send, setup } from "./agent-chat.shared";

test.setTimeout(150_000);

function createSql() {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
  return postgres(config.database.connectionString, { max: 1 });
}

/** One ended run of this chat, written as the server writes it, `secondsAgo` before now. */
async function endedRun(sql: ReturnType<typeof createSql>, input: { companyId: string; agentId: string; issueId: string; secondsAgo: number;
  status: "failed" | "cancelled"; errorCode: string; error: string; started: boolean; ranFor?: number; result?: Record<string, unknown> }) {
  const id = randomUUID();
  const ended = new Date(Date.now() - input.secondsAgo * 1_000);
  const began = new Date(ended.getTime() - (input.ranFor ?? (input.started ? 280_000 : 100)));
  await sql`
    insert into heartbeat_runs (id, company_id, agent_id, scope_kind, issue_id, invocation_source, trigger_detail, status,
      started_at, finished_at, error, error_code, result_json, runtime_mode, context_snapshot, created_at, updated_at)
    values (${id}::uuid, ${input.companyId}::uuid, ${input.agentId}::uuid, 'issue', ${input.issueId}::uuid, 'automation', 'system',
      ${input.status}, ${input.started ? began.toISOString() : null}::timestamptz, ${ended.toISOString()}::timestamptz,
      ${input.error}, ${input.errorCode}, ${input.result ? sql.json(input.result) : null}, 'legacy',
      ${sql.json({ issueId: input.issueId, taskId: input.issueId, wakeReason: "issue_commented" })},
      ${began.toISOString()}::timestamptz, ${ended.toISOString()}::timestamptz)`;
  return id;
}

async function chatWithOneReply(page: Page, request: APIRequestContext) {
  const f = await setup(request);
  await page.goto(f.route);
  await send(page, "First question.");
  let chat: any;
  await expect.poll(async () => {
    chat = await json(await request.get(f.chatPath));
    if (!chat) return 0;
    const comments = await json(await request.get(`/api/issues/${chat.id}/comments`)) as any[];
    return comments.filter(comment => comment.authorAgentId === f.agent.id).length;
  }, { timeout: 60_000 }).toBeGreaterThan(0);
  await expect.poll(async () => (await json(await request.get(`/api/companies/${f.company.id}/live-runs`))).length, { timeout: 30_000 }).toBe(0);
  return { f, chat };
}
const strip = (page: Page) => page.getByRole("status", { name: "Task status" });

// A reply failed, and the turn that should have followed it was cancelled before it started, because the chat had just been
// marked blocked. Nothing holds the chat any more: a message starts an ordinary turn. The strip said "Press Retry to continue."
test("a stopped chat that nothing holds asks for a message, not for Retry, and a message continues it", async ({ page, request }) => {
  const { f, chat } = await chatWithOneReply(page, request);
  const sql = createSql();
  try {
    const run = { companyId: f.company.id, agentId: f.agent.id, issueId: chat.id };
    await endedRun(sql, { ...run, secondsAgo: 1, status: "failed", errorCode: "adapter_failed", error: "Native session failed", started: true });
    // The newest run is the one the server names, also where the first reply took less than a second.
    const named = await endedRun(sql, { ...run, secondsAgo: 0, status: "cancelled", errorCode: "issue_not_in_progress", started: false,
      error: "Cancelled because resolved-interaction continuation issue is no longer in_progress (current status: blocked) before the queued run could start" });
    await sql`update issues set status = 'blocked', updated_at = now() where id = ${chat.id}::uuid`;

    const detail = await json(await request.get(`/api/issues/${chat.id}`));
    expect(detail.interruption, "the server names the cancelled turn").toMatchObject({ state: "failed", observedRunId: named, observedRunStatus: "cancelled" });
    expect(detail.executionBlocker ?? null, "nothing holds the chat").toBeNull();

    await page.reload();
    await expect(strip(page)).toHaveText("Send a message to continue.", { timeout: 30_000 });
    await expect(page.getByText(/press retry/i)).toHaveCount(0);

    await send(page, "Second question.");
    await expect.poll(async () => (await json(await request.get(`/api/issues/${chat.id}/comments`)) as any[])
      .filter(comment => comment.authorAgentId === f.agent.id).length, { timeout: 60_000 }).toBeGreaterThan(1);
    await expect(strip(page)).toHaveCount(0, { timeout: 30_000 });
  } finally {
    await sql.end();
    await f.restore();
  }
});

// The reply to the person's own message failed: Retry can try that reply again, so it stays on offer.
test("a chat whose last reply failed still offers Retry", async ({ page, request }) => {
  const { f } = await chatWithOneReply(page, request);
  try {
    await json(await request.patch(`/api/agents/${f.agent.id}`, { data: {
      adapterConfig: { command: process.execPath, args: ["-e", "process.exit(1)"], graceSec: 1 } } }));
    await send(page, "Second question.");
    await expect.poll(async () => {
      const chat = await json(await request.get(f.chatPath));
      return (await json(await request.get(`/api/issues/${chat.id}`))).interruption?.observedRunStatus;
    }, { timeout: 60_000 }).toBe("failed");
    await expect(page.getByTestId("task-execution-retry").first()).toBeEnabled({ timeout: 30_000 });
  } finally {
    await f.restore();
  }
});

// Seed only the previous failure. The browser opens the task or chat, presses a real button, and the server saves the choice.
for (const chat of [false, true]) for (const withoutSavedFiles of [false, true]) {
  const name = withoutSavedFiles ? "Go on without the saved files" : "Try again";
  test(`asks the server for no more than the button says: ${name} (gives the files up: ${withoutSavedFiles}, in a chat: ${chat})`, async ({ page, request }) => {
    const first = chat ? await chatWithOneReply(page, request) : null;
    const f = first?.f ?? await setup(request), sql = createSql();
    try {
      const task = first?.chat ?? await json(await request.post(`/api/companies/${f.company.id}/issues`, {
        data: { title: "Sum the ledger", status: "backlog" },
      }));
      const sourceRunId = await endedRun(sql, { companyId: f.company.id, agentId: f.agent.id, issueId: task.id, secondsAgo: 0,
        status: "failed", started: true, errorCode: "remote_workspace_restore_failed", result: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } },
        error: `remote_workspace_restore_failed: step=snapshot_download; remote_workspace_snapshot_object_missing; retry_goes_on_without=${randomUUID()}; older_save_available; looked_again` });
      await sql`update issues set status = 'blocked', assignee_agent_id = ${f.agent.id}, updated_at = now() where id = ${task.id}`;
      if (chat) await page.reload();
      else await page.goto(`/${f.company.issuePrefix}/issues/${task.identifier}`);
      await expect(strip(page)).toContainText("Still not found");
      await expect(strip(page)).toContainText("An older save is available");
      await page.getByRole("button", { name, exact: true }).click();
      await expect.poll(async () => {
        const rows = await sql`select payload->'taskRetry' as intent from agent_wakeup_requests
          where company_id = ${f.company.id} and reason = 'task_retry' and payload->>'issueId' = ${task.id}`;
        return rows.map(({ intent }: { intent: Record<string, unknown> }) => ({ sourceRunId: intent.sourceRunId,
          actorSource: intent.actorSource, withoutSavedFiles: intent.withoutSavedFiles ?? false }));
      }).toEqual([{ sourceRunId, actorSource: "local_implicit", withoutSavedFiles }]);
    } finally {
      await sql.end();
      await f.restore();
    }
  });
}

// The provider refused the reply for the moment. Another message would meet the same limit, so the line names the limit and Retry.
test("a chat stopped by the provider's limit names the limit and does not ask for another message", async ({ page, request }) => {
  const { f, chat } = await chatWithOneReply(page, request);
  const sql = createSql();
  try {
    const message = "Too many requests at once. Wait a moment, then try again.";
    await endedRun(sql, { companyId: f.company.id, agentId: f.agent.id, issueId: chat.id, secondsAgo: 0, status: "failed", errorCode: "adapter_failed",
      error: message, started: true, ranFor: 100, result: { providerFailure: { schema: "paperclip.provider-failure.v1", provider: "openai", phase: "turn",
        category: "rate_limit", message, httpStatus: 429, retryability: "transient" } } });
    await sql`update issues set status = 'blocked', updated_at = now() where id = ${chat.id}::uuid`;
    const detail = await json(await request.get(`/api/issues/${chat.id}`));
    expect(detail.interruption, "the server names the provider's limit, and Retry is allowed").toMatchObject({ state: "failed", canRetry: true, providerFailure: { category: "rate_limit" } });
    expect(detail.executionBlocker ?? null, "nothing holds the chat").toBeNull();

    await page.reload();
    await expect(page.getByText(message).first()).toBeVisible({ timeout: 30_000 });
    await expect(page.getByTestId("task-execution-retry").first()).toBeEnabled();
    await expect(page.getByText(/send a message to continue/i)).toHaveCount(0);
  } finally {
    await sql.end();
    await f.restore();
  }
});
