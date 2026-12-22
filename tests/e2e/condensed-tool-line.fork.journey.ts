import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { randomUUID } from "node:crypto";
import { expect, test } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

// Ours. While a reply runs, "Show tools: Condensed" says in one line what the agent does. That line is in words: no raw
// arguments, no mask of a removed value, no folder of the runner's own. The list behind it keeps what was sent.
test.setTimeout(150_000);

const REFERENCE = "v1.27Obf7nNGUsxNRKJyfCpqre9sFOr6Y6hTzQw3LkVbXc";
const CALLS: { name: string; input: Record<string, unknown>; line: string; raw: string }[] = [
  { name: "read_tool_result", input: { ref: REFERENCE }, line: "Reading a saved result", raw: `ref: ${REFERENCE}` },
  { name: "call_api", input: { operationId: "GET /api/assets/{assetId}/content", data: "***REDACTED***", apiPayloadRedacted: true },
    line: "Calling the Paperclip API", raw: "***REDACTED***" },
  { name: "bash", input: { command: "cd \"$PWD\"/.paperclip-runtime/paperclip-runner/sessions/made-up && ls" }, line: "Running a command", raw: ".paperclip-runtime/" },
  { name: "paperclip_call_assigned_tool", input: { name: "app_google_sheets_get_values_v0123456789ab", arguments: { range: "A1:B2" } },
    line: "Running Google sheets get values", raw: "app_google_sheets_get_values_v0123456789ab" },
  // What a person can read stays: the command as it was written.
  { name: "bash", input: { command: "pnpm test" }, line: "$ pnpm test", raw: "$ pnpm test" },
];

test("the condensed tool line of a running reply is in words, and the opened list keeps what was sent", async ({ page, request }) => {
  const f = await setup(request);
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const sql = createRequire(path.resolve("packages/db/package.json"))("postgres")(config.database.connectionString, { max: 1 });
  try {
    const chat = await json(await request.post(`/api/companies/${f.company.id}/chats/${f.agent.id}`, { data: {} }));
    // A page reads a reply whole, tool calls included, when the reply began after the page was opened. The made-up run has no
    // process that could tell an open page of its start, so it begins a little later than now and the page is opened for each call.
    const runId = randomUUID(), questionId = randomUUID(), at = new Date(Date.now() + 120_000);
    await sql`insert into issue_comments (id, company_id, issue_id, author_type, author_user_id, body, created_at, updated_at)
      values (${questionId}, ${f.company.id}, ${chat.id}, 'user', ${chat.conversationUserId}, 'How many invested?', ${at}, ${at})`;
    await sql`insert into heartbeat_runs (id, company_id, agent_id, issue_id, native_issue_id, runtime_mode, status, created_at, started_at, updated_at, context_snapshot)
      values (${runId}, ${f.company.id}, ${f.agent.id}, ${chat.id}, ${chat.id}, 'native', 'running', ${at}, ${at}, ${new Date()},
        ${sql.json({ issueId: chat.id, conversationSessionGeneration: chat.conversationSessionGeneration, wakeCommentId: questionId })})`;
    const lines: string[] = [];
    for (const [index, call] of CALLS.entries()) {
      const itemId = `call-${index}`;
      await sql`insert into heartbeat_run_events (company_id, agent_id, run_id, seq, event_type, created_at, payload)
        values (${f.company.id}, ${f.agent.id}, ${runId}, ${index + 1}, 'item.started', ${new Date()}, ${sql.json({ prpEvent: {
          schema: "paperclip.prp.event.v1", schemaVersion: 1, eventType: "item.started", runId, emittedAt: new Date().toISOString(),
          itemId, payload: { item: { type: "tool_use", id: itemId, name: call.name, input: call.input, startedAt: new Date().toISOString() } } } })})`;
      await page.goto(`/${f.company.issuePrefix}/chats/${f.agent.id}`);
      const line = page.getByTestId("task-chat-activity-viewport").last();
      await expect(page.locator(`[data-testid="task-chat-activity-viewport"] [data-activity-row$="tool:${itemId}"]`)).toBeVisible({ timeout: 45_000 });
      lines.push((await line.innerText()).trim());
      if (index === 0 && process.env.CONDENSED_LINE_SHOT) await page.screenshot({ path: process.env.CONDENSED_LINE_SHOT });
    }
    console.log("condensed-tool-line", JSON.stringify({ utc: new Date().toISOString(), lines }));
    expect(lines).toEqual(CALLS.map(call => call.line));
    await page.getByTestId("task-chat-activity-phase-toggle").last().click();
    for (const [index, call] of CALLS.entries()) {
      await expect(page.locator(`[data-testid="task-chat-runner-activity-list"] [data-activity-item-id$="tool:call-${index}"]`)).toContainText(
        call.name === "paperclip_call_assigned_tool" ? "connected tool" : call.raw);
    }
  } finally {
    // The run that "is running" has no process behind it: end it in the database, where it was made.
    await sql`update heartbeat_runs set status = 'cancelled', finished_at = now() where company_id = ${f.company.id} and status = 'running'`.finally(() => sql.end());
    await f.restore();
  }
});
