import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

const earlier = "The previous execution needs to be checked.";

const answer = "The work is complete.";
for (const [code, started, previous] of [
  ["chat_completion_superseded", true, "succeeded"],
  ["chat_completion_superseded", false, "succeeded"],
  ["chat_completion_superseded", true, "failed"],
  ["execution_reconciliation_required", false, "failed"],
  ["provider_failed", true, "failed"],
] as const) {
  test(`chat status after ${code}, started=${started}, previous=${previous}`, async ({ page, request }) => {
    const { agent, company, chatPath, route, restore } = await setup(request);
    const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
    const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
    const sql = postgres(config.database.connectionString, { max: 1 });
    try {
      const chat = await json(await request.post(chatPath, { data: {} }));
      const failed = code === "provider_failed";
      const context = { issueId: chat.id, taskId: chat.id, conversationSessionGeneration: 0 };
      // Keep the chat out of the automatic in-progress sweep while the page reads both saved turns.
      await sql`update issues set status = 'blocked' where company_id = ${company.id} and id = ${chat.id}`;
      const [prior] = await sql`insert into heartbeat_runs
        (company_id, agent_id, issue_id, scope_kind, status, context_snapshot, created_at, started_at, finished_at)
        values (${company.id}, ${agent.id}, ${chat.id}, 'issue', ${previous}, ${sql.json(context)},
          now() - interval '6 min', now() - interval '6 min', now() - interval '5 min') returning id`;
      const answered = previous === "succeeded";
      await sql`insert into issue_comments (company_id, issue_id, author_type, author_agent_id, created_by_run_id, body, presentation, created_at)
        values (${company.id}, ${chat.id}, ${answered ? "agent" : "system"}, ${answered ? agent.id : null}, ${prior.id},
          ${answered ? answer : earlier}, ${answered ? null : sql.json({
            kind: "system_notice", tone: "warning", title: "Recovery pending", detailsDefaultOpen: true,
          })}, now() - interval '5 min')`;
      const [run] = await sql`insert into heartbeat_runs
        (company_id, agent_id, issue_id, scope_kind, invocation_source, trigger_detail, status, error_code, result_json,
         context_snapshot, created_at, started_at, finished_at)
        values (${company.id}, ${agent.id}, ${chat.id}, 'issue', 'automation', 'system', ${failed ? "failed" : "cancelled"},
          ${code}, ${failed ? null : sql.json({ cancellation: { source: "control_plane", expected: true } })},
          ${sql.json({ ...context, wakeReason: "chat_task_completed" })}, now() - interval '3 min',
          case when ${started} then now() - interval '3 min' end, now() - interval '3 min' + interval '250 ms') returning id`;
      const issue = await json(await request.get(`/api/issues/${chat.id}`));
      // Older servers report the discarded delivery as the interruption. Newer ones name the prior turn.
      const namesPrior = code === "chat_completion_superseded" && issue.interruption?.observedRunId === prior.id;
      expect(issue.interruption).toMatchObject(namesPrior && answered
        ? { observedRunId: prior.id, state: "resolved", canRetry: false }
        : { observedRunId: namesPrior ? prior.id : run.id, state: "failed", canRetry: true });
      const history = await json(await request.get(`/api/issues/${chat.id}/runs`));
      expect(history).toContainEqual(expect.objectContaining({ runId: run.id, errorCode: code,
        startedAt: started ? expect.any(String) : null }));
      await page.goto(route);
      await expect(page.getByTestId("task-chat-history-content")).toBeVisible();
      const retry = page.getByTestId("task-execution-retry");
      const notice = page.getByRole("status", { name: "Task status" });
      // Check history before clicking: a genuine retry starts a new turn.
      if (failed) await expect(page.getByText(earlier)).toHaveCount(0);
      else await expect(page.getByText(answered ? answer : earlier)).toBeVisible();

      if (failed || (namesPrior && !answered)) {
        await expect(notice.filter({ has: retry })).toBeVisible();
        const [response] = await Promise.all([
          page.waitForResponse(r => r.request().method() === "POST" && new URL(r.url()).pathname === `/api/issues/${chat.id}/retry`),
          retry.click(),
        ]);
        expect(response.request().postDataJSON()).toMatchObject({ observedRunId: failed ? run.id : prior.id });
        expect(response.ok()).toBe(true);
        expect(await response.json()).toMatchObject({ accepted: true, stale: false });
      } else {
        await expect(retry).toHaveCount(0);
        if (code === "chat_completion_superseded") await expect(notice).toHaveCount(0);
        else await expect(notice).toBeVisible();
      }
    } finally {
      await sql.end();
      await restore();
    }
  });
}
