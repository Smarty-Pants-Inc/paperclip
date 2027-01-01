import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test } from "@playwright/test";
import { json } from "./agent-chat.shared";

// Needs the scripted Codex and Telegram: --config tests/e2e/playwright-review-wait.config.ts
const dir = process.env.PAPERCLIP_REVIEW_WAIT_DIR;
test.skip(!dir, "Runs with tests/e2e/playwright-review-wait.config.ts.");

const ENDING = 340_011;
const EARLIER = "The draft of the ledger summary is ready. Please review it before I send it.";
const ANSWER = "There are six inkwells. I will wait for your next message.";
const WAIT = { timeout: 90_000 };

function createSql() {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
  return postgres(config.database.connectionString, { max: 1, onnotice: () => {} });
}

let updates = 0;
/** A made-up person writes to the bot. */
function telegram(text: string) {
  const id = ++updates;
  const person = { id: 777001, first_name: "Uma" };
  const file = path.join(dir!, "telegram", `${id}.json`);
  fs.writeFileSync(`${file}.part`, JSON.stringify({ update_id: id, message: { message_id: id,
    date: Math.floor(Date.now() / 1000), chat: { ...person, type: "private" }, from: { ...person, is_bot: false }, text } }));
  fs.renameSync(`${file}.part`, file);
}
const nextTurn = (mode: "final" | "review" | "wait") => fs.writeFileSync(path.join(dir!, "mode"), mode);

// On a task from an outside chat that already waits for a review, the recovery step saves the next answer while the
// server that ran the turn has not saved it yet. The person keeps the task open on a computer and on a phone.
test("an answer the recovery step saves shows on the open task", async ({ browser, request }) => {
  const sql = createSql(), endingLock = createSql(), turnLock = createSql();
  const settings = await json(await request.get("/api/instance/settings/experimental"));
  await json(await request.patch("/api/instance/settings/experimental",
    { data: { enableNativeRunner: true, enableClassicTaskInterface: false, enableChatConnectors: true } }));
  try {
    const company = await json(await request.post("/api/companies", { data: { name: `Review wait ${Date.now()}` } }));
    const agent = await json(await request.post(`/api/companies/${company.id}/agents`, { data: {
      name: "Alpha", role: "engineer", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
    } }));
    // A new agent is checked once before it can be connected to a chat.
    await expect.poll(async () => (await json(await request.get(`/api/agents/${agent.id}`))).status, WAIT)
      .toMatch(/^(idle|active)$/);
    const endpoint = await json(await request.post(`/api/companies/${company.id}/chat-endpoints`,
      { data: { provider: "telegram", assignedAgentId: agent.id } }));
    const channel = `/api/chat-endpoints/${endpoint.id}`;
    await json(await request.post(`${channel}/setup`,
      { data: { action: "configure", credentials: { botToken: "4242:made-up-test-token" } } }));

    // The person says who they are, then starts a fresh conversation as a known person.
    nextTurn("final");
    telegram("hello");
    const principals = async () => json(await request.get(`${channel}/principals`));
    await expect.poll(async () => (await principals()).length, WAIT).toBe(1);
    const [person] = await principals();
    const intent = await json(await request.post(`${channel}/principals/${person.principalId}/link-intent`, { data: {} }));
    const token = new URL(intent.confirmationUrl, "http://localhost").searchParams.get("token");
    await json(await request.post("/api/chat-identity-links/confirm", { data: { token } }));
    const taken = async () => Number((await sql`select count(*) n from chat_deliveries
      where company_id = ${company.id}::uuid and state = 'processed'`)[0].n);
    await expect.poll(taken, WAIT).toBe(1);
    telegram("/new");
    await expect.poll(taken, WAIT).toBe(2);

    const live = async () => (await json(await request.get(`/api/companies/${company.id}/live-runs`))).length;
    nextTurn("review");
    telegram("Draft the ledger summary.");
    const inReview = async () => (await sql`select id, identifier from issues
      where company_id = ${company.id}::uuid and status = 'in_review'`)[0];
    await expect.poll(async () => Boolean(await inReview()), WAIT).toBe(true);
    const task = await inReview();
    await expect.poll(live, WAIT).toBe(0);

    const views = [];
    for (const screen of [{ viewport: { width: 1280, height: 900 } },
      { viewport: { width: 390, height: 844 }, isMobile: true, hasTouch: true }]) {
      const page = await (await browser.newContext(screen)).newPage();
      await page.goto(`/${company.issuePrefix}/issues/${task.identifier}`);
      await expect(page.getByText(EARLIER).first()).toBeVisible(WAIT);
      views.push(page);
    }

    // Hold the turn before its run is saved as ended.
    await sql.unsafe(`create or replace function holds_ending() returns trigger language plpgsql as $$ begin
      perform pg_advisory_xact_lock(${ENDING}); return new; end $$;
      create or replace trigger holds_ending before update on heartbeat_runs for each row
        when (new.company_id = '${company.id}' and old.status = 'running' and new.status = 'succeeded')
        execute function holds_ending()`);
    await endingLock`select pg_advisory_lock(${ENDING})`;
    nextTurn("wait");
    telegram("How many inkwells are there?");
    await expect.poll(async () => Number((await sql`select count(*) n from pg_locks
      where locktype = 'advisory' and objid = ${ENDING} and not granted`)[0].n), WAIT).toBe(1);
    const [run] = await sql`select id from heartbeat_runs where company_id = ${company.id}::uuid and status = 'running'`;
    // Between ending the run and saving the answer only the server that ran the turn reads the task's documents.
    await turnLock`begin`;
    await turnLock`lock table issue_documents in access exclusive mode`;
    await endingLock`select pg_advisory_unlock(${ENDING})`;
    const answers = () => sql`select id from issue_comments
      where issue_id = ${task.id}::uuid and body = ${ANSWER} and deleted_at is null`;
    await expect.poll(async () => (await answers()).length, WAIT).toBe(1);
    const [answer] = await answers();
    const announcements = async () => Number((await sql`select count(*) n from activity_log
      where company_id = ${company.id}::uuid and action = 'issue.comment_added' and details->>'commentId' = ${answer.id}`)[0].n);
    expect(await announcements(), "announced by the recovery step, before the turn's server goes on").toBe(1);

    await turnLock`commit`;
    await expect.poll(async () => (await sql`select result_json->'presentationDecision'->>'commentId' id
      from heartbeat_runs where id = ${run.id}`)[0].id, WAIT).toBe(answer.id);
    await expect.poll(live, WAIT).toBe(0);
    // Without a reload: the saved answer, with its time and Copy.
    for (const page of views) {
      await expect(page.locator(`#comment-${answer.id}`)).toContainText(ANSWER, WAIT);
      await expect(page.locator(`#comment-${answer.id}`).getByTestId("task-chat-answer-footer")).toBeVisible(WAIT);
    }
    expect(await answers()).toHaveLength(1);
    expect(await announcements()).toBe(1);
  } finally {
    await Promise.all([endingLock.end(), turnLock.end()]);
    await sql.unsafe("drop trigger if exists holds_ending on heartbeat_runs");
    await sql.end();
    await json(await request.patch("/api/instance/settings/experimental", { data: {
      enableNativeRunner: settings.enableNativeRunner === true,
      enableClassicTaskInterface: settings.enableClassicTaskInterface === true,
      enableChatConnectors: settings.enableChatConnectors === true,
    } }));
  }
});
