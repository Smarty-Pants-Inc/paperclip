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

/**
 * A native run that is still running and has written `text`, in the throwaway instance's own database and log folder. Its
 * saved log is one sentence ahead of its events, as it can be while a reply runs.
 */
async function seedRunningReply(runId: string, companyId: string, agentId: string, issueId: string, generation: number, questionId: string, text: string, next: string) {
  const sql = database(), at = new Date();
  const said = (seq: number, words: string) => ({
    schema: "paperclip.prp.event.v1", schemaVersion: 1, eventType: "item.completed", runId, emittedAt: new Date(+at + seq).toISOString(),
    sourceEventId: `event-${seq}`, itemId: `answer-${seq}`, payload: { kind: "agentMessage", text: words },
  });
  const logRef = path.join(companyId, agentId, `${runId}.ndjson`);
  const logFile = path.join(path.dirname(process.env.PAPERCLIP_E2E_SERVER_CONFIG!), "data", "run-logs", logRef);
  const log = [said(1, text), said(2, next)].map((event, index) => `${JSON.stringify({
    ts: event.emittedAt, stream: "stdout", chunk: `${JSON.stringify({ type: "paperclip.prp.event", event })}\n`, seq: index + 1,
  })}\n`).join("");
  fs.mkdirSync(path.dirname(logFile), { recursive: true });
  fs.writeFileSync(logFile, log);
  try {
    await sql`update agents set adapter_type = 'paperclip_runner' where id = ${agentId}`;
    await sql`insert into heartbeat_runs (id, company_id, agent_id, issue_id, native_issue_id, runtime_mode, status, created_at, started_at, updated_at, log_store, log_ref, log_bytes, context_snapshot)
      values (${runId}, ${companyId}, ${agentId}, ${issueId}, ${issueId}, 'native', 'running', ${at}, ${at}, ${at}, 'local_file', ${logRef}, ${Buffer.byteLength(log)},
        ${sql.json({ issueId, conversationSessionGeneration: generation, wakeCommentId: questionId })})`;
    await sql`insert into heartbeat_run_events (company_id, agent_id, run_id, seq, event_type, created_at, payload)
      values (${companyId}, ${agentId}, ${runId}, 1, 'item.completed', ${at}, ${sql.json({ prpEvent: said(1, text) })})`;
  } finally { await sql.end(); }
}

test("a reply being written shows its words while the run's saved log is still being read", async ({ page, request }) => {
  const f = await setup(request);
  try {
    const chat = await json(await request.post(`/api/companies/${f.company.id}/chats/${f.agent.id}`, { data: {} }));
    const text = `Looking at the plan ${randomUUID()}`, next = `Now the second step ${randomUUID()}`, runId = randomUUID();

    // The saved log's answer is on its way for as long as the test wants; it never fails.
    let asked = 0, release!: () => void;
    const answers: Array<{ status: number; body: string }> = [];
    const released = new Promise<void>(resolve => { release = resolve; });
    await page.route(url => url.pathname === `/api/heartbeat-runs/${runId}/log`, async route => {
      asked += 1;
      await released;
      // Read the answer here: the browser gives out no answer's body any more once the page has moved on. The page may ask twice,
      // and the second answer may still be on its way when the test is over.
      const answer = await route.fetch().then(async response => ({ response, body: await response.text() })).catch(() => null);
      if (!answer) return;
      answers.push({ status: answer.response.status(), body: answer.body });
      await route.fulfill(answer).catch(() => {});
    });
    const events = page.waitForResponse(response => new URL(response.url()).pathname === `/api/heartbeat-runs/${runId}/events`, { timeout: 90_000 });
    await page.goto(`/${f.company.issuePrefix}/chats/${f.agent.id}`);
    await expect(page.getByTestId("task-chat-composer-input").first()).toBeVisible({ timeout: 45_000 });
    await page.waitForLoadState("networkidle");
    const question = await json(await request.post(`/api/issues/${chat.id}/comments`, { data: { body: "What is the plan?", clientRequestId: randomUUID() } }));
    await seedRunningReply(runId, f.company.id, f.agent.id, chat.id, chat.conversationSessionGeneration, question.id, text, next);
    await expect(page.getByText("What is the plan?", { exact: true }).first()).toBeVisible({ timeout: 45_000 });
    await (await events).finished();
    await expect.poll(() => asked, { message: "the page asks for the saved log", timeout: 20_000 }).toBeGreaterThan(0);
    const started = performance.now();
    const words = page.getByText(text, { exact: true });
    const shown = await words.first().waitFor({ state: "visible", timeout: 15_000 }).then(() => Math.round(performance.now() - started), () => null);
    console.log("live-reply-while-log-loads", JSON.stringify({ utc: new Date().toISOString(), logAsked: asked, logAnswered: false, wordsAfterMs: shown }));
    expect.soft(shown, "the words are shown while the log is still on its way").not.toBeNull();
    release();
    await expect.poll(() => answers.length, { message: "the saved log's answer arrives", timeout: 20_000 }).toBeGreaterThan(0);
    expect(answers[0]!.status, "the saved log's answer").toBe(200);
    expect(answers[0]!.body).toContain(next);
    // The log takes over: what only it has appears, and the words that were there already stay, once.
    await expect(page.getByText(next, { exact: true })).toHaveCount(1);
    await expect(page.getByText(next, { exact: true })).toBeVisible();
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
