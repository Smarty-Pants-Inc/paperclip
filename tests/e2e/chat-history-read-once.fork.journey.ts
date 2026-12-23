import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { randomUUID } from "node:crypto";
import { expect, test, type Page, type WebSocketRoute } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

// Ours. A chat opened while a reply runs reads the history of the runs on screen. The page's live line for the running reply
// becomes ready a moment later, or much later on a slow phone; that says nothing new about a finished run, so its history is not
// read a second time. The loss of that line says nothing new about it either: its read goes on, however often the line is lost, and
// only the running reply, whose new rows the line did not bring, is read again.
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

/** The page's live line, connected to the server only when told: no machine's speed decides what comes first, the line or a history. */
async function heldLine(page: Page) {
  let connect!: () => void, ready = 0;
  const told = new Promise<void>(resolve => { connect = resolve; });
  const open = new Set<WebSocketRoute>();
  await page.routeWebSocket("**/api/companies/*/events/ws", async client => {
    await told;
    const server = client.connectToServer();
    open.add(client);
    server.onMessage(message => {
      client.send(message);
      if (String(message).includes('"live.subscribed"')) ready += 1;
    });
    client.onClose((code, reason) => { open.delete(client); void server.close({ code, reason }); });
    server.onClose((code, reason) => { open.delete(client); void client.close({ code, reason }); });
  });
  const lose = () => Promise.all([...open].map(client => { open.delete(client); return client.close({ code: 1012, reason: "test" }); }));
  return { connect, lose, ready: () => ready };
}

/** The reads of the runs' histories, each answered only when told. */
async function heldHistories(page: Page) {
  const reads: { run: string; ms: number; query: string }[] = [], started = Date.now();
  let answer!: () => void;
  const told = new Promise<void>(resolve => { answer = resolve; });
  await page.route(/\/api\/heartbeat-runs\/[^/]+\/events/, async route => {
    const url = new URL(route.request().url());
    reads.push({ run: url.pathname.split("/")[3]!, ms: Date.now() - started, query: url.search });
    const response = await route.fetch().catch(() => null);
    await told;
    if (response) await route.fulfill({ response }).catch(() => {});
  });
  return { reads, answer, age: (read: { ms: number }) => Date.now() - started - read.ms };
}

// Longer than the page trusts a read once its line is lost, and well inside the 15 s it gives one request.
const OLD = 5_500;

test("opening a chat while a reply runs reads each finished run's history once, however late the live line is ready", async ({ page, request }) => {
  const f = await setup(request);
  try {
    const chat = await json(await request.post(`/api/companies/${f.company.id}/chats/${f.agent.id}`, { data: {} }));
    const finished = await seedRuns(f.company.id, f.agent.id, chat.id, chat.conversationSessionGeneration, chat.conversationUserId);
    const line = await heldLine(page), { reads, answer } = await heldHistories(page);
    await page.goto(`/${f.company.issuePrefix}/chats/${f.agent.id}`);
    await expect(page.getByText(`Answer ${FINISHED - 1}`, { exact: true })).toBeVisible({ timeout: 45_000 });
    await expect.poll(() => finished.filter(id => reads.some(read => read.run === id)).length, { timeout: 20_000 }).toBeGreaterThan(0);
    await page.waitForTimeout(OLD);
    line.connect();
    await expect.poll(line.ready, { message: "the live line is ready", timeout: 20_000 }).toBeGreaterThan(0);
    await page.waitForTimeout(500);
    const readyAt = reads.length;
    answer();
    await page.waitForTimeout(6_000); // Every read, and any second one, is out by now.
    const live = () => reads.filter(read => !finished.includes(read.run));
    const settledAt = live().length;
    await page.waitForTimeout(5_000); // Longer than two rounds of the poll that stands in for a live line that is not ready.
    const perRun = finished.map(id => reads.filter(read => read.run === id).map(read => `${read.ms}${read.query}`));
    console.log("chat-history-read-once", JSON.stringify({ utc: new Date().toISOString(), readsUntilReady: readyAt, finished: perRun, live: live().map(read => `${read.ms}${read.query}`) }));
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

test("losing the live line again and again reads the running reply again, and no finished run's history", async ({ page, request }) => {
  const f = await setup(request);
  try {
    const chat = await json(await request.post(`/api/companies/${f.company.id}/chats/${f.agent.id}`, { data: {} }));
    const finished = await seedRuns(f.company.id, f.agent.id, chat.id, chat.conversationSessionGeneration, chat.conversationUserId);
    const line = await heldLine(page), { reads, answer, age } = await heldHistories(page);
    line.connect();
    await page.goto(`/${f.company.issuePrefix}/chats/${f.agent.id}`);
    await expect(page.getByText(`Answer ${FINISHED - 1}`, { exact: true })).toBeVisible({ timeout: 45_000 });
    const ofFinished = () => reads.filter(read => finished.includes(read.run)), ofRunning = () => reads.filter(read => !finished.includes(read.run));
    await expect.poll(() => new Set(ofFinished().map(read => read.run)).size, { timeout: 20_000 }).toBe(FINISHED);
    await expect.poll(line.ready, { message: "the live line is ready", timeout: 20_000 }).toBeGreaterThan(0);
    await page.waitForTimeout(Math.max(0, OLD - age(ofFinished()[0]!)));
    // Twice while the histories are being read, and once when they are on the page.
    for (let loss = 1; loss <= 3; loss += 1) {
      const ready = line.ready(), before = ofRunning().length;
      await line.lose();
      await expect.poll(line.ready, { message: "the live line is ready again", timeout: 20_000 }).toBeGreaterThan(ready);
      if (loss === 1) await expect.poll(() => ofRunning().length, { message: "reads of the running reply after the line is lost", timeout: 5_000 }).toBeGreaterThan(before);
      if (loss === 2) {
        expect(age(ofFinished()[0]!), "the histories were still being read").toBeLessThan(14_500);
        answer();
        await page.waitForTimeout(1_000);
      }
    }
    await page.waitForTimeout(3_000); // Every read, and any second one, is out by now.
    const perRun = finished.map(id => ofFinished().filter(read => read.run === id).map(read => `${read.ms}${read.query}`));
    console.log("chat-history-read-again", JSON.stringify({ utc: new Date().toISOString(), finished: perRun, running: ofRunning().map(read => `${read.ms}${read.query}`) }));
    expect(perRun.map(list => list.length), "reads of each finished run's history").toEqual(finished.map(() => 1));
  } finally {
    const sql = database();
    await sql`update heartbeat_runs set status = 'cancelled', finished_at = now() where company_id = ${f.company.id} and status = 'running'`
      .finally(() => sql.end());
    await f.restore();
  }
});
