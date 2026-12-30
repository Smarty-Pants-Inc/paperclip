import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { randomUUID } from "node:crypto";
import { expect, test, type APIRequestContext } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

// Ours. While a reply runs, "Show tools: Condensed" says in one line what the agent does. That line is in words: no raw
// arguments, no mask of a removed value, no folder of the runner's own. The list behind it keeps what was sent.
test.setTimeout(240_000);

const REFERENCE = "v1.27Obf7nNGUsxNRKJyfCpqre9sFOr6Y6hTzQw3LkVbXc";
/** `provider`: the provider reports the call under an id of its own, and the runner's bridge reports it with the arguments. */
const CALLS: { name: string; input: Record<string, unknown>; line: string; raw: string; provider?: true }[] = [
  { name: "read_tool_result", input: { ref: REFERENCE }, line: "Reading a saved result", raw: `ref: ${REFERENCE}` },
  { name: "call_api", input: { operationId: "GET /api/assets/{assetId}/content", data: "***REDACTED***", apiPayloadRedacted: true },
    // The list says in words what a masked call did: its mask is nothing that was sent.
    line: "Calling the Paperclip API", raw: "Calling the Paperclip API" },
  { name: "bash", input: { command: "cd \"$PWD\"/.paperclip-runtime/paperclip-runner/sessions/made-up && ls" }, line: "Running a command", raw: ".paperclip-runtime/" },
  { name: "bash", input: { command: "ls -la .paperclip-runtime" }, line: "Running a command", raw: ".paperclip-runtime" },
  { name: "paperclip_call_assigned_tool", input: { name: "app_google_sheets_get_values_v0123456789ab", arguments: { range: "A1:B2" } },
    line: "Running Google sheets get values", raw: "app_google_sheets_get_values_v0123456789ab" },
  { name: "paperclip_call_assigned_tool", input: { name: "app_calendar_list_events_ba9876543210_v0123456789ab", arguments: {} }, provider: true,
    line: "Running Calendar list events", raw: "app_calendar_list_events_ba9876543210_v0123456789ab" },
  { name: "search_api", input: { query: "assets" }, line: "Searching the Paperclip API assets", raw: "assets" },
  // An app's tool keeps the app's words, also when a tool of our own has the same name.
  { name: "app_send_message_0123456789ab", input: { channel: "#general" }, line: "Running Send message", raw: "channel: #general" },
  // What a person can read stays: a search text, also one that looks like an argument, and the command as it was written.
  { name: "web_search", input: { query: "error: connection refused" }, line: "error: connection refused", raw: "error: connection refused" },
  { name: "bash", input: { command: "pnpm test" }, line: "$ pnpm test", raw: "$ pnpm test" },
];

type RunEvent = (eventType: string, itemId: string, payload: object) => Promise<unknown>;

async function withReply(request: APIRequestContext, question: string, check: (route: string, event: RunEvent) => Promise<void>) {
  const f = await setup(request);
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const sql = createRequire(path.resolve("packages/db/package.json"))("postgres")(config.database.connectionString, { max: 1 });
  try {
    const chat = await json(await request.post(`/api/companies/${f.company.id}/chats/${f.agent.id}`, { data: {} }));
    // A page reads a reply whole, tool calls included, when the reply began after the page was opened. The made-up run has no
    // process that could tell an open page of its start, so it begins a little later than now and the page is opened for each call.
    const runId = randomUUID(), questionId = randomUUID(), at = new Date(Date.now() + 120_000);
    await sql`insert into issue_comments (id, company_id, issue_id, author_type, author_user_id, body, created_at, updated_at)
      values (${questionId}, ${f.company.id}, ${chat.id}, 'user', ${chat.conversationUserId}, ${question}, ${at}, ${at})`;
    await sql`insert into heartbeat_runs (id, company_id, agent_id, issue_id, native_issue_id, runtime_mode, status, created_at, started_at, updated_at, context_snapshot)
      values (${runId}, ${f.company.id}, ${f.agent.id}, ${chat.id}, ${chat.id}, 'native', 'running', ${at}, ${at}, ${new Date()},
        ${sql.json({ issueId: chat.id, conversationSessionGeneration: chat.conversationSessionGeneration, wakeCommentId: questionId })})`;
    let seq = 0;
    const event = (eventType: string, itemId: string, payload: object) => sql`insert into heartbeat_run_events (company_id, agent_id, run_id, seq, event_type, created_at, payload)
      values (${f.company.id}, ${f.agent.id}, ${runId}, ${++seq}, ${eventType}, ${new Date()}, ${sql.json({ prpEvent: {
        schema: "paperclip.prp.event.v1", schemaVersion: 1, eventType, runId, emittedAt: new Date().toISOString(), itemId, payload } })})`;
    await check(f.route, event);
  } finally {
    // The run that "is running" has no process behind it: end it in the database, where it was made.
    await sql`update heartbeat_runs set status = 'cancelled', finished_at = now() where company_id = ${f.company.id} and status = 'running'`.finally(() => sql.end());
    await f.restore();
  }
}

test("the condensed tool line of a running reply is in words, and the opened list keeps what was sent", async ({ page, request }) => {
  await withReply(request, "How many invested?", async (route, event) => {
    const execution = (id: string, name: string, status: string) => ({ schema: "paperclip.tool.execution.v1", executionId: id, name, namespace: "paperclip", transport: "mcp", status });
    const lines: string[] = [];
    for (const [index, call] of CALLS.entries()) {
      const itemId = `call-${index}`, bridgeId = call.provider ? `bridge-${index}` : itemId;
      if (call.provider) await event("tool.execution.started", itemId, execution(itemId, call.name, "running"));
      await event("item.started", bridgeId, { item: { type: "tool_use", id: bridgeId, name: call.name, input: call.input, startedAt: new Date().toISOString() } });
      await page.goto(route);
      const line = page.getByTestId("task-chat-activity-viewport").last();
      await expect(page.locator(`[data-testid="task-chat-activity-viewport"] [data-activity-row$="tool:${itemId}"]`)).toBeVisible({ timeout: 45_000 });
      lines.push((await line.innerText()).replace(/\s+/g, " ").trim());
      if (index === 0 && process.env.CONDENSED_LINE_SHOT) await page.screenshot({ path: process.env.CONDENSED_LINE_SHOT });
    }
    // The agent says something: the calls before it are over, and one line sums them up. None of them read or changed a file.
    for (const [index, call] of CALLS.entries()) {
      const itemId = `call-${index}`, bridgeId = call.provider ? `bridge-${index}` : itemId;
      await event("item.completed", bridgeId, { item: { type: "tool_result", id: bridgeId, tool_use_id: bridgeId, name: call.name, result: { ok: true } } });
      if (call.provider) await event("tool.execution.completed", itemId, execution(itemId, call.name, "completed"));
    }
    await event("item.completed", "answer", { kind: "agentMessage", text: "Eight of them invested." });
    await page.goto(route);
    const summary = page.locator("[data-completed-summary]").last();
    await expect(summary).toBeVisible({ timeout: 45_000 });
    const finished = (await summary.innerText()).trim();
    console.log("condensed-tool-line", JSON.stringify({ utc: new Date().toISOString(), lines, finished }));
    expect(lines).toEqual(CALLS.map(call => call.line));
    expect(finished).toBe("Used tools, ran commands, and more");
    await expect(summary.locator("[title]"), "the finished group names no file work").toHaveAttribute(
      "title", "Used tools, ran commands, used connected tools, searched the web");
    await page.getByTestId("task-chat-activity-phase-toggle").last().click();
    for (const [index, call] of CALLS.entries()) {
      await expect(page.locator(`[data-testid="task-chat-runner-activity-list"] [data-activity-item-id$="tool:call-${index}"]`)).toContainText(
        call.name === "paperclip_call_assigned_tool" ? "connected tool" : call.raw);
    }
  });
});

test("a finished app call says Used connected tools, while a patch still says Edited files", async ({ page, request }, info) => {
  for (const scenario of ["item-first", "execution-first", "patch"]) {
    const app = scenario !== "patch";
    const name = app ? "create_issue" : "apply_patch";
    const question = app ? "Create an issue in Linear." : "Apply the patch.";
    await withReply(request, question, async (route, event) => {
      const id = "only-call";
      const execution = {
        schema: "paperclip.tool.execution.v1", executionId: id, name,
        ...(app ? { transport: "mcp", namespace: "linear" } : { transport: "builtin" }),
      };
      // The item and execution describe one call. Neither order should lose the app or add a row.
      const startItem = () => event("item.started", id, { item: { type: "tool_use", id, name, input: {} } });
      if (scenario === "item-first") await startItem();
      await event("tool.execution.started", id, { ...execution, status: "running" });
      if (scenario === "execution-first") {
        // A helper agent's app reports progress in a record without the call's name and app. The running row keeps its words.
        await event("tool.execution.progressed", id, { ...execution, name: null, namespace: null, operation: "unknown", status: "running", progress: "Fetching the project" });
        await page.goto(route);
        const running = page.locator(`[data-testid="task-chat-activity-viewport"] [data-activity-row$="tool:${id}"]`);
        await expect(running).toBeVisible({ timeout: 45_000 });
        expect.soft((await running.innerText()).trim(), "the running call after a progress record without a name").toBe("Creating issue");
        await startItem();
      }
      await event("tool.execution.completed", id, { ...execution, status: "completed" });
      await event("item.completed", "answer", { kind: "agentMessage", text: app ? "The issue is ready." : "The patch is in." });

      for (const viewport of [{ width: 1440, height: 900 }, { width: 390, height: 844 }]) {
        await page.setViewportSize(viewport);
        await page.goto(route);
        const summary = page.locator("[data-completed-summary]");
        await expect(summary).toBeVisible({ timeout: 45_000 });
        const label = (await summary.innerText()).trim();
        await page.getByTestId("task-chat-activity-phase-toggle").click();
        const row = page.getByTestId("task-chat-runner-activity-list").getByRole("listitem");
        await expect(row).toBeVisible();
        if (app) await expect(row.getByText("Created issue", { exact: true })).toBeVisible();
        await page.screenshot({ path: info.outputPath(`${scenario}-${viewport.width}.png`) });
        expect.soft(label, `${scenario} at ${viewport.width}`).toBe(app ? "Used connected tools" : "Edited files");
        await page.getByTestId("task-chat-activity-phase-toggle").click();
      }
    });
  }
});
