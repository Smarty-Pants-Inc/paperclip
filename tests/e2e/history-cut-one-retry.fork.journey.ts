import { randomUUID } from "node:crypto";
import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test, type Page } from "@playwright/test";
import { json, send, setup } from "./agent-chat.shared";

test.setTimeout(150_000);

function createSql() {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  return createRequire(path.resolve("packages/db/package.json"))("postgres")(config.database.connectionString, { max: 1 });
}
type Place = "task" | "agent_chat" | "outside_chat";
const said = (place: Place) => "This conversation couldn\u2019t be saved in time, four times in the last hour. Everything up to the last save is safe. "
  + `${place === "outside_chat" ? "Send a message to continue." : "Press Retry to continue."} If it stops again, the conversation has probably grown too long: `
  + (place === "agent_chat" ? "type /new to start a fresh session, and say what\u2019s left to do." : "create a new task that links to this one and says what\u2019s left to do.");

/** The conversation as the server leaves it after the fourth cut (history-cut-continuation.fork.integration.test.ts reads the same facts). */
async function stopAfterFourCuts(input: { companyId: string; agentId: string; issueId: string; place: Place; ending: "cancelled" | "failed" }) {
  const sql = createSql();
  try {
    // The newest run of the conversation is the one the server names, so it begins after the reply before it.
    const id = randomUUID(), began = new Date(), ended = new Date(began.getTime() + 1);
    await sql`
      insert into heartbeat_runs (id, company_id, agent_id, scope_kind, issue_id, native_issue_id, invocation_source, trigger_detail, status,
        started_at, finished_at, result_json, runtime_mode, runtime_mode_resolved_at, context_snapshot, created_at, updated_at)
      values (${id}::uuid, ${input.companyId}::uuid, ${input.agentId}::uuid, 'issue', ${input.issueId}::uuid, ${input.issueId}::uuid, 'automation', 'system',
        ${input.ending}, ${began.toISOString()}::timestamptz, ${ended.toISOString()}::timestamptz,
        ${sql.json({ historyCutStop: { cuts: 4, lastSavedAt: ended.toISOString(), place: input.place }, finalizationPhase: "committed",
          finalizationReasonCode: "pi_history_cut_continuation_exhausted" })}, 'native', ${began.toISOString()}::timestamptz,
        ${sql.json({ issueId: input.issueId, taskId: input.issueId, wakeReason: "issue_commented" })},
        ${began.toISOString()}::timestamptz, ${ended.toISOString()}::timestamptz)`;
    await sql`update issues set status = 'blocked', unblock_descriptor = ${sql.json({ owner: "board", action: said(input.place) })}, updated_at = now()
      where id = ${input.issueId}::uuid`;
    return id;
  } finally { await sql.end(); }
}

/** Everything on the page that would start the agent again. */
const retries = (page: Page) => page.getByRole("button", { name: /^(retry|try again|retrying…)$/i });

// The last cut ended 'cancelled' when the conversation was saved after all, 'failed' when that save was lost too.
for (const [place, ending] of [["task", "cancelled"], ["task", "failed"], ["agent_chat", "cancelled"], ["agent_chat", "failed"], ["outside_chat", "cancelled"]] as const) {
  test(`a conversation that could not be saved in time names one way to continue: ${place}, last turn ${ending}`, async ({ page, request }) => {
    const f = await setup(request);
    try {
      let issueId: string, route: string;
      if (place === "agent_chat") {
        await page.goto(f.route);
        await send(page, "First question.");
        await expect.poll(async () => {
          const chat = await json(await request.get(f.chatPath));
          return chat && (await json(await request.get(`/api/issues/${chat.id}/comments`)) as any[]).some(comment => comment.authorAgentId);
        }, { timeout: 60_000 }).toBe(true);
        issueId = (await json(await request.get(f.chatPath))).id; route = f.route;
        // The reply's own end still writes the chat's status after its comment is there.
        await expect.poll(async () => (await json(await request.get(`/api/issues/${issueId}`))).status, { timeout: 30_000 }).toBe("in_review");
        await expect.poll(async () => (await json(await request.get(`/api/companies/${f.company.id}/live-runs`))).length, { timeout: 30_000 }).toBe(0);
      } else {
        const task = await json(await request.post(`/api/companies/${f.company.id}/issues`, { data: { title: "Compare the two offers", status: "backlog", assigneeAgentId: f.agent.id } }));
        issueId = task.id; route = `/${f.company.issuePrefix}/issues/${task.identifier}`;
      }
      const run = await stopAfterFourCuts({ companyId: f.company.id, agentId: f.agent.id, issueId, place, ending });
      expect((await json(await request.get(`/api/issues/${issueId}`))).interruption)
        .toMatchObject({ state: "failed", canRetry: true, observedRunId: run, historyCutStop: { cuts: 4, place } });

      await page.goto(route);
      await page.reload();
      const status = page.getByRole("status", { name: "Task status" }).filter({ hasText: "Your agent stopped" });
      await expect(status).toHaveCount(1, { timeout: 30_000 });
      await expect(status).toContainText(said(place).split("Everything")[0]!);
      await expect(status).toContainText(said(place).split("is safe. ")[1]!);
      if (place !== "outside_chat") await expect(status.getByRole("button", { name: "Retry", exact: true })).toBeEnabled({ timeout: 30_000 });
      await expect(retries(page)).toHaveCount(place === "outside_chat" ? 0 : 1);
      await expect(page.getByText(/paused after a problem on our side/i)).toHaveCount(0);
      await page.screenshot({ path: test.info().outputPath(`${place}-${ending}.png`) });
      if (place === "outside_chat") return;
      // The one button works: it starts the agent again on this conversation, and the notice goes.
      const runs = async () => (await json(await request.get(`/api/companies/${f.company.id}/heartbeat-runs`)) as any[]).filter(row => row.contextSnapshot?.issueId === issueId);
      const before = (await runs()).length;
      await retries(page).click();
      await expect.poll(async () => (await runs()).length, { timeout: 30_000 }).toBe(before + 1);
      await expect(status).toHaveCount(0, { timeout: 30_000 });
    } finally { await f.restore(); }
  });
}
