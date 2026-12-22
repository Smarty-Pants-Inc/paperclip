import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { randomUUID } from "node:crypto";
import { expect, test } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

// Ours. A person has a chat open and a reply begins. The page gets the reply's own events at once; the run's saved log can
// take much longer (it grows while it is read). The words must not wait for the log, and must not double with it.
test.setTimeout(120_000);

function database() {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  return createRequire(path.resolve("packages/db/package.json"))("postgres")(config.database.connectionString, { max: 1 });
}

/** A native run that is still running and has written `text`, in the throwaway instance's own database. */
async function seedRunningReply(runId: string, companyId: string, agentId: string, issueId: string, generation: number, questionId: string, text: string) {
  const sql = database();
  const at = new Date();
  try {
    await sql`insert into heartbeat_runs (id, company_id, agent_id, issue_id, native_issue_id, runtime_mode, status, created_at, started_at, updated_at, context_snapshot)
      values (${runId}, ${companyId}, ${agentId}, ${issueId}, ${issueId}, 'native', 'running', ${at}, ${at}, ${new Date()},
        ${sql.json({ issueId, conversationSessionGeneration: generation, wakeCommentId: questionId })})`;
    await sql`insert into heartbeat_run_events (company_id, agent_id, run_id, seq, event_type, created_at, payload)
      values (${companyId}, ${agentId}, ${runId}, 1, 'item.completed', ${at}, ${sql.json({ prpEvent: {
        schema: "paperclip.prp.event.v1", schemaVersion: 1, eventType: "item.completed", runId, emittedAt: at.toISOString(),
        itemId: `answer-${runId}`, payload: { kind: "agentMessage", text } } })})`;
  } finally { await sql.end(); }
}

test("a reply being written shows its words while the run's saved log is still being read", async ({ page, request }) => {
  const f = await setup(request);
  try {
    const chat = await json(await request.post(`/api/companies/${f.company.id}/chats/${f.agent.id}`, { data: {} }));
    const text = `Looking at the plan ${randomUUID()}`, runId = randomUUID();

    // The saved log's answer is on its way for as long as the test wants; it never fails.
    let asked = 0, release!: () => void;
    const released = new Promise<void>(resolve => { release = resolve; });
    await page.route(url => url.pathname === `/api/heartbeat-runs/${runId}/log`, async route => {
      asked += 1;
      await released;
      await route.continue().catch(() => {});
    });
    const events = page.waitForResponse(response => new URL(response.url()).pathname === `/api/heartbeat-runs/${runId}/events`, { timeout: 90_000 });
    await page.goto(`/${f.company.issuePrefix}/chats/${f.agent.id}`);
    await expect(page.getByTestId("task-chat-composer-input").first()).toBeVisible({ timeout: 45_000 });
    await page.waitForLoadState("networkidle");
    const question = await json(await request.post(`/api/issues/${chat.id}/comments`, { data: { body: "What is the plan?", clientRequestId: randomUUID() } }));
    await seedRunningReply(runId, f.company.id, f.agent.id, chat.id, chat.conversationSessionGeneration, question.id, text);
    await expect(page.getByText("What is the plan?", { exact: true }).first()).toBeVisible({ timeout: 45_000 });
    await (await events).finished();
    await expect.poll(() => asked, { message: "the page asks for the saved log", timeout: 20_000 }).toBeGreaterThan(0);
    const started = performance.now();
    const words = page.getByText(text, { exact: true });
    const shown = await words.first().waitFor({ state: "visible", timeout: 15_000 }).then(() => Math.round(performance.now() - started), () => null);
    console.log("live-reply-while-log-loads", JSON.stringify({ utc: new Date().toISOString(), logAsked: asked, logAnswered: false, wordsAfterMs: shown }));
    expect.soft(shown, "the words are shown while the log is still on its way").not.toBeNull();
    const answered = page.waitForResponse(response => new URL(response.url()).pathname === `/api/heartbeat-runs/${runId}/log`);
    release();
    await answered;
    await expect(words).toHaveCount(1);
    await expect(words).toBeVisible();
  } finally {
    // The run has no process behind it: end it in the database, where it was made.
    const sql = database();
    await sql`update heartbeat_runs set status = 'cancelled', finished_at = now() where company_id = ${f.company.id} and status = 'running'`
      .finally(() => sql.end());
    await f.restore();
  }
});
