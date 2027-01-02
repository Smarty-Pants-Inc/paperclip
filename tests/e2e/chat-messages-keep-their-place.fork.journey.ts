import { createHash } from "node:crypto";
import { existsSync, readFileSync } from "node:fs";
import { mkdir, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { dirname, resolve } from "node:path";
import { expect, test, type APIRequestContext, type Page } from "@playwright/test";
import { json, send, setup } from "./agent-chat.shared";

// Ours. A message the person sent keeps its place in the chat: it stands below the answer it waited behind, and above
// whatever was written after it was sent unless it really had to wait for another reply. Every painted frame is read.
// The answered question card needs the native Runner: its cases are in chat-messages-keep-their-place.journey.ts.
test.setTimeout(150_000);

const chat = (page: Page) => page.getByTestId("task-chat-scroller");
const fixtureText = (value: unknown) => `fixture:${Buffer.from(JSON.stringify(value)).toString("base64url")}`;

/** Keeps the order in which these lines stand in the chat, for every painted frame that differs from the one before. */
async function watchOrder(page: Page, lines: Record<string, string>) {
  await page.addInitScript(entries => {
    const seen: string[][] = [];
    (window as any).__order = seen;
    let last = "";
    const look = () => {
      const drawn = (document.querySelector<HTMLElement>('[data-testid="task-chat-scroller"]')?.innerText ?? "").split("\n");
      const order = entries.map(([name, line]) => [name, drawn.indexOf(line!)] as const).filter(([, at]) => at >= 0)
        .sort((left, right) => left[1] - right[1]).map(([name]) => name!);
      if (order.join() !== last) { last = order.join(); seen.push(order); }
      requestAnimationFrame(look);
    };
    requestAnimationFrame(look);
  }, Object.entries(lines));
  return () => page.evaluate(() => (window as any).__order as string[][]);
}
/** A turn that lasts until the test ends it. */
function openTurn(name: string) {
  const until = test.info().outputPath(name);
  return { turn: { action: "delayed", until }, end: async () => { await mkdir(dirname(until), { recursive: true }); await writeFile(until, ""); } };
}
/** Holds back the page's reads of this kind: the server's own answer, only later. */
async function heldReads(page: Page, url: RegExp) {
  let held: Promise<void> | null = null;
  let release = () => {};
  await page.route(url, async route => {
    if (route.request().method() !== "GET") return route.fallback();
    const response = await route.fetch().catch(() => null);
    if (!response) return; // the page is gone
    await held;
    await route.fulfill({ response }).catch(() => {});
  });
  return { hold: () => { held = new Promise<void>(done => { release = done; }); }, release: () => { held = null; release(); } };
}
const chatIssue = async (request: APIRequestContext, path: string) => {
  let id = "";
  await expect.poll(async () => id = (await (await request.get(path)).json().catch(() => null))?.id ?? "", { timeout: 60_000 }).not.toBe("");
  return id;
};
const bodies = async (request: APIRequestContext, id: string) => (await json(await request.get(`/api/issues/${id}/comments`)) as Array<{ body: string }>)
  .map(comment => comment.body);
const paints = (page: Page, count: number) => page.evaluate(async frames => {
  for (let frame = 0; frame < frames; frame += 1) await new Promise(done => requestAnimationFrame(done));
}, count);
/** The frames in which `upper` stood below `lower`. */
const wrong = (frames: string[][], upper: string, lower: string) =>
  frames.filter(order => order.includes(upper) && order.includes(lower) && order.indexOf(upper) > order.indexOf(lower));

for (const size of [
  { name: "computer", use: { viewport: { width: 1280, height: 900 } } },
  { name: "phone", use: { viewport: { width: 390, height: 844 }, isMobile: true, hasTouch: true } },
]) test.describe(size.name, () => {
  test.use(size.use);

  // The agent is at work on a task, so the chat's reply waits its turn. Meanwhile that work writes into the chat.
  // The message was sent first and stays first when the reply starts.
  test("a message stays above a report written while its reply waited for its turn", async ({ page, request }) => {
    const f = await setup(request);
    try {
      await json(await request.patch(`/api/agents/${f.agent.id}`, { data: { runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, maxConcurrentRuns: 1 } } } }));
      const other = openTurn("end-the-other-work");
      const task = await json(await request.post(`/api/companies/${f.company.id}/issues`, { data: { title: "Other work", status: "backlog" } }));
      await json(await request.post(`/api/issues/${task.id}/comments`, { data: { body: fixtureText(other.turn) } }));
      await json(await request.patch(`/api/issues/${task.id}`, { data: { assigneeAgentId: f.agent.id, status: "todo" } }));
      let run = "";
      await expect.poll(async () => run = (await json(await request.get(`/api/issues/${task.id}/live-runs`)) as Array<{ id: string; status: string }>)
        .find(item => item.status === "running")?.id ?? "", { timeout: 60_000 }).not.toBe("");
      const lines = { message: "Please count the chairs for Friday.", report: "Report: the tables are counted, twelve.", answer: "Reply generation 0: Please count the chairs for Friday." };
      const order = await watchOrder(page, lines);
      await page.goto(f.route);
      await send(page, lines.message);
      await expect(chat(page).getByText(lines.message)).toBeVisible({ timeout: 30_000 });
      const id = await chatIssue(request, f.chatPath);
      await expect.poll(async () => (await bodies(request, id)).includes(lines.message), { timeout: 30_000 }).toBe(true);
      // The report's row, as the agent's send_chat_message saves it: written by the run at work on the other task.
      const config = JSON.parse(readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
      const sql = createRequire(resolve("packages/db/package.json"))("postgres")(config.database.connectionString, { max: 1 });
      try {
        // It is dated just after the message: before the message's own reply begins, which is what the page has to tell apart.
        // The server drops metadata that doesn't fit its schema, and the page then takes the report for a reply of the chat.
        await sql`insert into issue_comments (company_id, issue_id, author_agent_id, author_type, body, created_by_run_id, metadata, created_at)
          select company_id, issue_id, ${f.agent.id}, 'agent', ${lines.report}, ${run}, ${sql.json({ version: 1,
            sections: [{ rows: [{ type: "issue_link", issueId: task.id, identifier: task.identifier, label: "Source task" }] }],
            chatMessage: { sourceTaskId: task.id, sourceTaskIdentifier: task.identifier, sourceRunId: run,
              contentHash: createHash("sha256").update(lines.report).digest("hex") } })}, created_at + interval '20 milliseconds'
          from issue_comments where issue_id = ${id} and body = ${lines.message}`;
      } finally { await sql.end(); }
      await page.reload(); // no event tells the page of a row written this way
      await expect(chat(page).getByText(lines.report)).toBeVisible({ timeout: 30_000 });
      await other.end();
      await expect(chat(page).getByText(lines.answer)).toBeVisible({ timeout: 90_000 });
      await page.reload();
      await expect(chat(page).getByText(lines.report)).toBeVisible({ timeout: 60_000 });
      await paints(page, 60);
      const after = await order();
      expect(after.at(-1)!.slice(0, 2), "the order after the reply and a reload").toEqual(["message", "report"]);
      expect(wrong(after, "message", "report"), "frames with the message below the report").toEqual([]);
    } finally {
      await f.restore();
    }
  });

  // Two messages wait behind a reply at work. The page hears of the reply that takes them from its live reads, while
  // its list of runs is late: they must stay below the answer that was there before them.
  test("waiting messages stay below the earlier answer while the list of runs is late", async ({ page, request }) => {
    const f = await setup(request);
    try {
      const first = openTurn("end-the-first-turn"), second = openTurn("end-the-second-turn");
      const lines = { started: "Turn started before feature disable.", settled: "Active turn settled after feature disable.", a: "Also check the invoice.", b: fixtureText(second.turn) };
      const runs = await heldReads(page, /\/api\/issues\/[^/]+\/runs(\?|$)/);
      const order = await watchOrder(page, lines);
      await page.goto(f.route);
      await send(page, first.turn);
      await expect(chat(page).getByText(lines.started)).toBeVisible({ timeout: 60_000 });
      runs.hold();
      await send(page, lines.a);
      await expect(chat(page).getByText(lines.a)).toBeVisible({ timeout: 30_000 });
      await send(page, second.turn);
      const id = await chatIssue(request, f.chatPath);
      await expect.poll(async () => (await bodies(request, id)).includes(lines.b), { timeout: 30_000 }).toBe(true);
      await first.end();
      // The next reply is at work; the page's list of runs still doesn't know it.
      await expect.poll(async () => (await bodies(request, id)).filter(body => body === lines.started).length, { timeout: 60_000 }).toBe(2);
      await expect(chat(page).getByText(lines.started)).toHaveCount(2, { timeout: 30_000 });
      await paints(page, 240);
      runs.release();
      await second.end();
      await expect.poll(async () => (await bodies(request, id)).filter(body => body === lines.settled).length, { timeout: 60_000 }).toBe(2);
      await expect(chat(page).getByText(lines.settled)).toHaveCount(2, { timeout: 30_000 });
      await paints(page, 60);
      const after = await order();
      expect(wrong(after, "settled", "a"), "frames with a waiting message above the earlier answer").toEqual([]);
      expect(wrong(after, "settled", "b"), "frames with a waiting message above the earlier answer").toEqual([]);
      expect(wrong(after, "a", "b"), "frames with the two messages in the other order").toEqual([]);
    } finally {
      await f.restore();
    }
  });
});
