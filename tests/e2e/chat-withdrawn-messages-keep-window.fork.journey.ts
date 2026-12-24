import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { randomUUID } from "node:crypto";
import { expect, test, type Page } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

// Ours. An open chat holds its newest messages only. When the messages that wait for a running reply are withdrawn, their rows
// are gone, and every page that shows the chat must find its place again without loading the chat from its first message:
// a long chat would put all its messages, and the history of every reply, on each open page at once.
test.setTimeout(180_000);

const FINISHED = 60;

function database() {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  return createRequire(path.resolve("packages/db/package.json"))("postgres")(config.database.connectionString, { max: 1 });
}

/** Replies the person stopped, with a message each (the page always reads what a stopped reply did), and one that is still running. */
async function seedRuns(companyId: string, agentId: string, issueId: string, generation: number, userId: string) {
  const sql = database();
  try {
    const start = Date.now() - 7_200_000;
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
      if (!live) await sql`insert into issue_comments (company_id, issue_id, author_type, author_agent_id, created_by_run_id, body, created_at, updated_at)
        values (${companyId}, ${issueId}, 'agent', ${agentId}, ${runId}, ${text}, ${at}, ${at})`;
    }
  } finally { await sql.end(); }
}

function requestsOf(page: Page) {
  const histories = new Set<string>(), fromTheStart: string[] = [], read = new Set<string>();
  page.on("request", request => {
    const url = new URL(request.url()), run = /\/heartbeat-runs\/([^/]+)\/events$/.exec(url.pathname)?.[1];
    if (run) histories.add(run);
    if (/\/issues\/[^/]+\/comments$/.test(url.pathname) && request.method() === "GET" && url.searchParams.get("order") === "asc" && !url.searchParams.get("after")) fromTheStart.push(url.search);
  });
  // The messages the page has read: what it knows of the chat, not only what stands on it.
  page.on("response", response => {
    if (response.request().method() !== "GET" || !/\/issues\/[^/]+\/(recent-)?comments$/.test(new URL(response.url()).pathname)) return;
    void response.json().then((body: { id: string }[] | { comments: { id: string }[] }) => { for (const { id } of Array.isArray(body) ? body : body.comments) read.add(id); }, () => {});
  });
  return { histories, fromTheStart, read };
}

test("withdrawing two waiting messages leaves a long chat on every page as it was", async ({ page, context, request }) => {
  const f = await setup(request);
  try {
    const chat = await json(await request.post(`/api/companies/${f.company.id}/chats/${f.agent.id}`, { data: {} }));
    await seedRuns(f.company.id, f.agent.id, chat.id, chat.conversationSessionGeneration, chat.conversationUserId);
    const pages = [page, await context.newPage()], asked = pages.map(requestsOf);
    const answers = (shown: Page) => shown.getByText(/^Answer \d+$/).count();
    for (const shown of pages) {
      await shown.goto(`/${f.company.issuePrefix}/chats/${f.agent.id}`);
      await expect(shown.getByText(`Answer ${FINISHED - 1}`, { exact: true })).toBeVisible({ timeout: 45_000 });
    }
    const waiting: string[] = [], bin = (shown: Page, id: string) => shown.getByTestId(`task-chat-queued-discard-${id}`);
    for (const text of ["First waiting message", "Second waiting message"]) {
      waiting.push((await json(await request.post(`/api/issues/${chat.id}/comments`, { data: { body: text, clientRequestId: randomUUID() } }))).id);
      for (const shown of pages) await expect(bin(shown, waiting.at(-1)!)).toBeAttached({ timeout: 20_000 });
      for (const { read } of asked) await expect.poll(() => read.has(waiting.at(-1)!), { message: "the page has read the message", timeout: 20_000 }).toBe(true);
    }
    const before = await Promise.all(pages.map(answers)), histories = asked.map(({ histories }) => histories.size);
    expect(Math.max(...before), "a long chat opens with its newest replies only").toBeLessThan(FINISHED / 2);

    // Both at the same moment, by the request the bin sends: no page has read again between the two.
    for (const gone of await Promise.all(waiting.map(id => request.delete(`/api/issues/${chat.id}/comments/${id}?mode=cancel`)))) expect(gone.status()).toBe(200);
    for (const shown of pages) for (const id of waiting) await expect(bin(shown, id)).toHaveCount(0, { timeout: 20_000 });
    // A message that comes after them is on both pages: each has read on from where it was.
    await json(await request.post(`/api/issues/${chat.id}/comments`, { data: { body: "A later message", clientRequestId: randomUUID() } }));
    for (const shown of pages) await expect(shown.getByText("A later message", { exact: true }).first()).toBeVisible({ timeout: 20_000 });
    await page.waitForTimeout(6_000); // The message shows before the pages have read the chat again: whatever they load for it is out by now.
    const after = await Promise.all(pages.map(answers));
    console.log("chat-withdrawn-messages-keep-window", JSON.stringify({ utc: new Date().toISOString(), before, after, histories, historiesAfter: asked.map(({ histories }) => histories.size), fromTheStart: asked.map(({ fromTheStart }) => fromTheStart.length) }));
    expect(asked.map(({ fromTheStart }) => fromTheStart), "reads of the chat from its first message").toEqual([[], []]);
    expect(after, "replies on each page").toEqual(before);
    expect(asked.map(({ histories }) => histories.size), "replies whose history was read").toEqual(histories);
  } finally {
    // The run that "is running" has no process behind it: end it in the database, where it was made.
    const sql = database();
    await sql`update heartbeat_runs set status = 'cancelled', finished_at = now() where company_id = ${f.company.id} and status = 'running'`
      .finally(() => sql.end());
    await f.restore();
  }
});
