import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { randomUUID } from "node:crypto";
import { expect, test } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

// Ours. A turn that made no progress is stopped by Paperclip, not by a person. Its task's page says so once, in Paperclip's
// name, and draws nothing that the agent did not say. A person's own Stop looks as it always did.
test.setTimeout(240_000);

const FIRST = "This turn made no progress for 30 minutes, so Paperclip stopped it.", GOES_ON = `${FIRST} The work goes on in the same conversation.`;
const HELD = ["Its conversation is saved.", "A message from Avery continues it.",
  "A message from anyone else starts a new conversation in its place, and this one can't be continued after that."];

/** A task whose person wrote, in the throwaway instance's own database, and the rows that the server leaves there for its runs. */
async function taskPage(request: Parameters<typeof setup>[0]) {
  const f = await setup(request), minutesAgo = (minutes: number) => new Date(Date.now() - minutes * 60_000);
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const sql = createRequire(path.resolve("packages/db/package.json"))("postgres")(config.database.connectionString, { max: 1 });
  const issue = await json(await request.post(`/api/companies/${f.company.id}/issues`, { data: { title: "Check March", status: "backlog", assigneeAgentId: f.agent.id } }));
  const company = f.company.id as string, agent = f.agent.id as string;
  await sql`update agents set adapter_type = 'paperclip_runner' where id = ${agent}`;
  const comment = async (author: "user" | "agent" | "system", body: string, ago: number, more: { runId?: string; key?: string } = {}) => {
    const [{ id }] = await sql`insert into issue_comments (company_id, issue_id, author_type, author_user_id, author_agent_id, created_by_run_id, client_request_id, presentation, body, created_at, updated_at)
      values (${company}, ${issue.id}, ${author}, ${author === "user" ? issue.createdByUserId : null}, ${author === "agent" ? agent : null}, ${more.runId ?? null}, ${more.key ?? null},
        ${author === "system" ? sql.json({ kind: "system_notice", tone: "neutral", title: "No progress", detailsDefaultOpen: true }) : null}, ${body}, ${minutesAgo(ago)}, ${minutesAgo(ago)}) returning id`;
    return id as string;
  };
  /** A run whose turn ended with this last word of the provider: an item of its own, or below the agent's words. */
  const run = async (runId: string, ago: number, minutes: number, last: string | null, result: object, status = "succeeded", errorCode: string | null = null) => {
    const turnId = `turn-${runId}`;
    await sql`insert into heartbeat_runs (id, company_id, agent_id, issue_id, native_issue_id, runtime_mode, driver_kind, status, error_code, error, result_json, created_at, started_at, finished_at, updated_at, context_snapshot)
      values (${runId}, ${company}, ${agent}, ${issue.id}, ${issue.id}, 'native', 'pi_rpc', ${status}, ${errorCode}, ${errorCode ? "Paperclip stopped this run: its turn made no progress for 30 min." : null},
        ${sql.json(result)}, ${minutesAgo(ago)}, ${minutesAgo(ago)}, ${minutesAgo(ago - minutes)}, ${minutesAgo(ago - minutes)}, ${sql.json({ issueId: issue.id, taskId: issue.id })})`;
    const events: Array<[string, string | null, object]> = [["turn.started", null, {}],
      ...(last === null ? [] : [["item.completed", last === "Stopped." ? `${turnId}:stopped` : "words", { kind: "agentMessage", channel: "final", text: last }] as [string, string, object]]),
      ["turn.completed", null, {}],
      // The run's result repeats the last word as its summary, and says that it is done.
      ...(last === null ? [] : [["run.result.accepted", null, { result: { schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: last, evidence: [], verification: [],
        artifacts: [], attentionRequests: [], completionClaim: { contractRevision: "1", objectiveSatisfied: true, criteria: [], remainingWork: [] } } }],
      ["run.terminal", null, { schema: "paperclip.prp.terminal.v1", runTerminalState: "succeeded", turnTerminalState: "completed", reportedWorkDisposition: "done" }]] as Array<[string, null, object]>)];
    for (const [index, [eventType, itemId, payload]] of events.entries()) {
      const at = minutesAgo(ago - (index ? minutes : 0)), sourceEventId = `${runId}:${index + 1}`;
      await sql`insert into heartbeat_run_events (company_id, agent_id, run_id, seq, event_type, source_event_id, protocol_schema_version, created_at, payload)
        values (${company}, ${agent}, ${runId}, ${index + 1}, ${eventType}, ${sourceEventId}, 1, ${at}, ${sql.json({ prpEvent: { schema: "paperclip.prp.event.v1", schemaVersion: 1, eventType, runId,
          turnId, sourceKind: eventType.startsWith("run.") ? "control_plane" : "runner", sourceEventId, sourceSeq: index + 1, emittedAt: at.toISOString(), ...(itemId ? { itemId } : {}), payload } })})`;
    }
  };
  return { ...f, sql, issue, comment, run, minutesAgo, url: `/${f.company.issuePrefix}/issues/${issue.identifier}`,
    presented: (runId: string, commentId: string | null) => ({ presentationDecision: { schema: "paperclip.run_presentation_decision.v1", resolverVersion: "2", activityDisposition: "collapse",
      chosenSource: commentId ? "final_agent_message" : "none", commentAction: commentId ? "create" : "none", commentId, sourceEventId: commentId ? `${runId}:2` : null, reasonCodes: [] } }),
    close: async () => { await sql.end(); await f.restore(); } };
}
const stalled = (ago: (minutes: number) => Date) => ({ stallTurnStop: { turnId: "turn", requestedAt: ago(9).toISOString(), lastProgressAt: ago(39).toISOString(), limitMs: 1_800_000,
  toolCallOpen: false, secondInARow: false, interrupt: { state: "acknowledged", at: ago(9).toISOString() }, nextCheckAt: ago(8).toISOString() } });
const shot = async (page: import("@playwright/test").Page, name: string) => {
  if (process.env.STALLED_TURN_SHOTS) await page.screenshot({ path: path.join(process.env.STALLED_TURN_SHOTS, `${name}.png`), fullPage: true });
};
const once = (page: import("@playwright/test").Page, text: string) => expect(page.getByText(text, { exact: false }).filter({ visible: true }), text).toHaveCount(1);

for (const words of [null, "March adds up."]) test(`a stalled turn that goes on is told once, in Paperclip's name${words ? ", below what the agent had written" : ""}`, async ({ page, request }) => {
  const f = await taskPage(request);
  try {
    await f.comment("user", "Check April too.", 40);
    const first = randomUUID(), next = randomUUID(), read = new Set<string>();
    page.on("requestfinished", sent => { const run = /\/api\/heartbeat-runs\/([^/]+)\/events/.exec(sent.url()); if (run) read.add(run[1]!); });
    const saved = words ? await (async () => { await f.run(first, 40, 31, `${words}\n\nStopped.`, {}); return f.comment("agent", words, 9, { runId: first }); })() : null;
    if (!words) await f.run(first, 40, 31, "Stopped.", {});
    await f.sql`update heartbeat_runs set result_json = ${f.sql.json({ ...stalled(f.minutesAgo), ...f.presented(first, saved) })} where id = ${first}`;
    await f.comment("system", GOES_ON, 9, { key: `stalled-turn-notice:${first}` });
    // While it is the newest run the page draws its last word itself, also where no reply was saved.
    await page.goto(f.url);
    await expect(page.getByText(GOES_ON, { exact: true })).toBeVisible({ timeout: 60_000 });
    if (words) await once(page, words); // With a saved reply it need not read the run's events.
    else await expect.poll(() => read.has(first), { message: "the page has read the run's events", timeout: 30_000 }).toBe(true);
    await page.waitForLoadState("networkidle");
    await shot(page, words ? "stalled-after-words" : "stalled");
    await expect(page.getByText(/Stopped\b/).filter({ visible: true })).toHaveCount(0);
    await f.run(next, 8, 2, "April is checked.", {});
    const reply = await f.comment("agent", "April is checked.", 6, { runId: next });
    await f.sql`update heartbeat_runs set result_json = ${f.sql.json(f.presented(next, reply))} where id = ${next}`;
    await page.goto(f.url);
    await expect(page.getByText("April is checked.", { exact: true }).first()).toBeVisible({ timeout: 60_000 });
    await shot(page, words ? "goes-on-after-words" : "goes-on");
    await once(page, FIRST);
    await once(page, "The work goes on in the same conversation.");
    await expect(page.getByText(/Stopped\b/).filter({ visible: true })).toHaveCount(0);
    if (words) await once(page, words);
  } finally { await f.close(); }
});

test("a held task says once what happened and who goes on, and the thread keeps it when the hold is over", async ({ page, request }) => {
  const f = await taskPage(request);
  try {
    await f.comment("user", "Check April too.", 40);
    const run = randomUUID(), text = [FIRST, ...HELD].join(" ");
    await f.run(run, 40, 31, null, { ...stalled(f.minutesAgo), cancellation: { source: "control_plane", expected: true, initiator: { type: "system" } } }, "cancelled", "run_stalled");
    const [{ id: hold }] = await f.sql`insert into issue_recovery_actions (company_id, source_issue_id, kind, status, owner_type, return_owner_agent_id, cause, fingerprint, evidence, next_action)
      values (${f.company.id}, ${f.issue.id}, 'active_run_watchdog', 'active', 'board', ${f.agent.id}, 'stalled_conversation_kept', ${`stalled-turn:${run}`}, ${f.sql.json({ runId: run })}, ${text}) returning id`;
    await f.sql`update issues set status = 'blocked' where id = ${f.issue.id}`;
    await f.comment("system", text, 8, { key: `stalled-turn-notice:${run}` });
    await page.goto(f.url);
    await expect(page.getByText(HELD[1]!, { exact: false }).first()).toBeVisible({ timeout: 60_000 });
    // The task's own card shows the hold's text once the page knows that nothing else offers a Retry.
    const card = page.getByRole("status", { name: "Task status" });
    await expect(card).toContainText(HELD[0]!, { timeout: 30_000 });
    await expect(card.getByRole("button", { name: "Retry" })).toBeEnabled();
    // Where it happened the thread keeps one line, with no empty box below it.
    const notice = page.getByTestId("task-chat-system-notice");
    await expect(notice).toContainText("No progress");
    await expect(notice.getByTestId("task-chat-system-notice-details")).toHaveCount(0);
    await shot(page, "held");
    for (const sentence of [FIRST, ...HELD]) await once(page, sentence);
    await f.sql`update issue_recovery_actions set status = 'resolved', outcome = 'restored', resolved_at = now() where id = ${hold}`;
    await f.sql`update issues set status = 'in_progress' where id = ${f.issue.id}`;
    await page.reload();
    await expect(page.getByText(FIRST, { exact: false }).first()).toBeVisible({ timeout: 60_000 });
    await expect(notice).toContainText(HELD[1]!);
    await shot(page, "held-over");
    for (const sentence of [FIRST, ...HELD]) await once(page, sentence);
  } finally { await f.close(); }
});

test("a person's own Stop looks as before", async ({ page, request }) => {
  const f = await taskPage(request);
  try {
    await f.comment("user", "Check April too.", 40);
    const run = randomUUID();
    await f.run(run, 40, 2, "Stopped.", {});
    const saved = await f.comment("agent", "Stopped.", 38, { runId: run, key: `native-final:${run}:turn-${run}:stopped` });
    await f.sql`update heartbeat_runs set result_json = ${f.sql.json({ personStop: { requestedAt: f.minutesAgo(38).toISOString(), userId: f.issue.createdByUserId }, ...f.presented(run, saved) })} where id = ${run}`;
    await page.goto(f.url);
    await expect(page.getByText(/^Stopped\b/).first()).toBeVisible({ timeout: 60_000 });
    await shot(page, "person-stop");
    await expect(page.getByText("no progress", { exact: false })).toHaveCount(0);
  } finally { await f.close(); }
});
