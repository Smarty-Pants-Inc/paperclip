import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { randomUUID } from "node:crypto";
import { expect, test } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

// Ours. A chat opened while a reply runs reads the history of the runs on screen. The page's live line for the running reply
// becomes ready a moment later; that says nothing new about a finished run, so its history is not read a second time.
test.setTimeout(120_000);

const FINISHED = 4;

function database() {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  return createRequire(path.resolve("packages/db/package.json"))("postgres")(config.database.connectionString, { max: 1 });
}

/** Native runs the person stopped, with a message each (the page always reads what a stopped reply did), and one that is still running, written into the throwaway instance's own database. */
async function seedRuns(companyId: string, agentId: string, issueId: string, generation: number, userId: string) {
  const sql = database();
  const finished: string[] = [];
  try {
    const start = Date.now() - 3_600_000;
    for (let index = 0; index <= FINISHED; index += 1) {
      const live = index === FINISHED, runId = randomUUID(), questionId = randomUUID();
      const at = new Date(live ? Date.now() - 5_000 : start + index * 60_000), asked = new Date(+at - 1_000);
      await sql`insert into issue_comments (id, company_id, issue_id, author_type, author_user_id, body, created_at, updated_at)
        values (${questionId}, ${companyId}, ${issueId}, 'user', ${userId}, ${`Question ${index}`}, ${asked}, ${asked})`;
      await sql`insert into heartbeat_runs (id, company_id, agent_id, issue_id, native_issue_id, runtime_mode, status, created_at, started_at, finished_at, updated_at, context_snapshot)
        values (${runId}, ${companyId}, ${agentId}, ${issueId}, ${issueId}, 'native', ${live ? "running" : "cancelled"}, ${at}, ${at}, ${live ? null : at}, ${live ? new Date() : at},
          ${sql.json({ issueId, conversationSessionGeneration: generation, wakeCommentId: questionId })})`;
      const text = live ? "Looking at the plan" : `Answer ${index}`;
      await sql`insert into heartbeat_run_events (company_id, agent_id, run_id, seq, event_type, created_at, payload)
        values (${companyId}, ${agentId}, ${runId}, 1, 'item.completed', ${at}, ${sql.json({ prpEvent: {
          schema: "paperclip.prp.event.v1", schemaVersion: 1, eventType: "item.completed", runId, emittedAt: at.toISOString(),
          itemId: `answer-${runId}`, payload: { kind: "agentMessage", text } } })})`;
      if (live) continue;
      finished.push(runId);
      await sql`insert into issue_comments (company_id, issue_id, author_type, author_agent_id, created_by_run_id, body, created_at, updated_at)
        values (${companyId}, ${issueId}, 'agent', ${agentId}, ${runId}, ${text}, ${at}, ${at})`;
    }
  } finally { await sql.end(); }
  return finished;
}

test("opening a chat while a reply runs reads each finished run's history once", async ({ page, request }) => {
  const f = await setup(request);
  try {
    const chat = await json(await request.post(`/api/companies/${f.company.id}/chats/${f.agent.id}`, { data: {} }));
    const finished = await seedRuns(f.company.id, f.agent.id, chat.id, chat.conversationSessionGeneration, chat.conversationUserId);

    // Each history answer takes a while, as a long one does on a real line: the live line is ready before it.
    const reads: { run: string; ms: number; query: string }[] = [];
    const started = Date.now();
    await page.route(/\/api\/heartbeat-runs\/[^/]+\/events/, async route => {
      const url = new URL(route.request().url());
      reads.push({ run: url.pathname.split("/")[3]!, ms: Date.now() - started, query: url.search });
      const answer = await route.fetch().catch(() => null);
      await new Promise(resolve => setTimeout(resolve, 1_200));
      if (answer) await route.fulfill({ response: answer }).catch(() => {});
    });
    await page.goto(`/${f.company.issuePrefix}/chats/${f.agent.id}`);
    await expect(page.getByText(`Answer ${FINISHED - 1}`, { exact: true })).toBeVisible({ timeout: 45_000 });
    await expect.poll(() => finished.filter(id => reads.some(read => read.run === id)).length, { timeout: 20_000 }).toBeGreaterThan(0);
    await page.waitForTimeout(6_000); // Every read, and any second one, is out by now.
    const live = () => reads.filter(read => !finished.includes(read.run));
    const settledAt = live().length;
    await page.waitForTimeout(5_000); // Longer than two rounds of the poll that stands in for a live line that is not ready.
    const perRun = finished.map(id => reads.filter(read => read.run === id).map(read => `${read.ms}${read.query}`));
    console.log("chat-history-read-once", JSON.stringify({ utc: new Date().toISOString(), finished: perRun, live: live().map(read => `${read.ms}${read.query}`) }));
    expect(Math.max(...perRun.map(list => list.length)), "reads of one finished run's history").toBe(1);
    expect(live().filter(read => read.query.includes("afterSeq=0&")).length, "reads of the running reply's history from its first row").toBe(1);
    expect(live().length - settledAt, "reads of the running reply while its live line is ready and brings nothing new").toBe(0);
  } finally {
    // The run that "is running" has no process behind it: end it in the database, where it was made.
    const sql = database();
    await sql`update heartbeat_runs set status = 'cancelled', finished_at = now() where company_id = ${f.company.id} and status = 'running'`
      .finally(() => sql.end());
    await f.restore();
  }
});
