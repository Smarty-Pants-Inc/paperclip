import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test, type Page } from "@playwright/test";
import { json, send } from "./agent-chat.shared";

test.setTimeout(240_000);
// The views below film their own pages; this films the last test's.
test.use({ video: "on" });
// Needs real runnerd and the deterministic Codex provider:
// --config tests/e2e/playwright-runner-native.config.ts with PAPERCLIP_STOP_FAKE_CODEX and PAPERCLIP_RUNNER_BINARY.
test.skip(!process.env.PAPERCLIP_STOP_FAKE_CODEX, "Set PAPERCLIP_STOP_FAKE_CODEX and PAPERCLIP_RUNNER_BINARY for real runnerd.");

const ENDING = 340_011;
const REPLY = "Codex completed the fake turn.";
// The scripted provider marks its reply as the final answer, as a real one does: only such a reply has an end time.
const ASK = "FINAL-ANSWER";
const WAIT = { timeout: 90_000 };

function createSql() {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
  return postgres(config.database.connectionString, { max: 1, onnotice: () => {} });
}

/**
 * One company whose agent has answered once, and a second turn that can be held back at two places of its ending:
 * before the run is saved as ended (`ENDING`), and after that but before the server that ran the turn saves the
 * answer. That server reads the task's documents between the two, and the recovery step does not: with the documents
 * table locked, the recovery step is the only one that can save the answer.
 */
async function prepare(page: Page, surface: "chat" | "task") {
  const request = page.request;
  const settings = await json(await request.get("/api/instance/settings/experimental"));
  await json(await request.patch("/api/instance/settings/experimental", {
    data: { enableAgentChat: true, enableClassicTaskInterface: false, enableNativeRunner: true },
  }));
  const company = await json(await request.post("/api/companies", { data: { name: `Length ${Date.now()}` } }));
  const agent = await json(await request.post(`/api/companies/${company.id}/agents`, { data: {
    name: "Alpha", role: "engineer", adapterType: "paperclip_runner",
    adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
  } }));
  const sql = createSql(), endingLock = createSql(), turnLock = createSql(), rowLock = createSql(), issueLock = createSql();

  let issue: any;
  let route: string;
  if (surface === "chat") {
    route = `/${company.issuePrefix}/chats/${agent.id}`;
    await page.goto(route);
    await send(page, `Please have the ledgers counted. ${ASK}`);
  } else {
    issue = await json(await request.post(`/api/companies/${company.id}/issues`,
      { data: { title: `Count the ledgers ${ASK}`, status: "todo", assigneeAgentId: agent.id } }));
    route = `/${company.issuePrefix}/issues/${issue.identifier}`;
    await page.goto(route);
  }
  const replies = async () => {
    issue ??= await json(await request.get(`/api/companies/${company.id}/chats/${agent.id}`));
    if (!issue) return [];
    const all = await json(await request.get(`/api/issues/${issue.id}/comments?order=asc`)) as any[];
    return all.filter((comment) => comment.authorAgentId === agent.id && comment.body === REPLY && !comment.deletedAt);
  };
  const idle = () => expect.poll(async () =>
    (await json(await request.get(`/api/companies/${company.id}/live-runs`))).length, WAIT).toBe(0);
  await expect.poll(async () => (await replies()).length, WAIT).toBe(1);
  await idle();
  const [first] = await replies();
  await expect(footer(page, first.id)).toContainText("Worked for", WAIT);

  const waiters = async (key: number) => Number((await sql`select count(*) n from pg_locks
    where locktype = 'advisory' and objid = ${key} and not granted`)[0].n);
  const announcements = async (commentId: string) => Number((await sql`select count(*) n from activity_log
    where company_id = ${company.id}::uuid and action = 'issue.comment_added' and details->>'commentId' = ${commentId}`)[0].n);

  await sql.unsafe(`
    create or replace function holds_ending() returns trigger language plpgsql as $$ begin
      perform pg_advisory_xact_lock(${ENDING}); return new; end $$;
    create or replace trigger holds_ending before update on heartbeat_runs for each row
      when (new.company_id = '${company.id}' and old.status = 'running' and new.status = 'succeeded')
      execute function holds_ending()`);
  await endingLock`select pg_advisory_lock(${ENDING})`;

  /** Starts the second turn and holds it before its run is saved as ended, with both ways to save its answer shut. */
  const startSecondTurn = async () => {
    if (surface === "chat") await send(page, `And the inkwells too. ${ASK}`);
    else await json(await request.post(`/api/issues/${issue.id}/comments`, { data: { body: `And the inkwells too. ${ASK}`, reopen: true } }));
    await expect.poll(() => waiters(ENDING), WAIT).toBe(1);
    const [run] = await sql`select id from heartbeat_runs where company_id = ${company.id}::uuid and status = 'running'`;
    await rowLock`begin`;
    // The recovery step starts with this row.
    await rowLock`select 1 from native_run_finalizations where run_id = ${run.id} for update`;
    await turnLock`begin`;
    await turnLock`lock table issue_documents in access exclusive mode`;
    return run.id as string;
  };
  const endRun = async () => {
    await endingLock`select pg_advisory_unlock(${ENDING})`;
    await expect.poll(async () => (await sql`select status from heartbeat_runs
      where company_id = ${company.id}::uuid order by created_at desc limit 1`)[0].status, WAIT).toBe("succeeded");
  };
  const letRecoverySave = () => rowLock`commit`;
  const letTurnSave = () => turnLock`commit`;
  const wakeSettledAt = async (runId: string) => {
    const read = async () => (await sql`select w.status, w.updated_at from agent_wakeup_requests w
      join heartbeat_runs r on r.wakeup_request_id = w.id where r.id = ${runId}`)[0];
    await expect.poll(async () => (await read()).status, WAIT).toBe("completed");
    return new Date((await read()).updated_at).getTime();
  };
  const turnSaved = async (runId: string) => {
    await expect.poll(async () => Number((await sql`select count(*) n from heartbeat_run_events
      where run_id = ${runId} and event_type = 'run.presentation.resolved'`)[0].n), WAIT).toBe(1);
    await idle();
  };
  const close = async () => {
    // Ending the lock holders' connections releases whatever a failed step left held.
    await Promise.all([endingLock.end(), turnLock.end(), rowLock.end(), issueLock.end()]);
    await sql.unsafe("drop trigger if exists holds_ending on heartbeat_runs");
    await sql.end();
    await json(await request.patch("/api/instance/settings/experimental", { data: {
      enableAgentChat: settings.enableAgentChat === true,
      enableClassicTaskInterface: settings.enableClassicTaskInterface === true,
      enableNativeRunner: settings.enableNativeRunner === true,
    } }));
  };
  const agentKey = async () => (await json(await request.post(`/api/agents/${agent.id}/keys`, { data: { name: "test" } }))).token as string;
  return { agentKey, sql, issueLock, issue: () => issue, route, first, replies, announcements, waiters, idle,
    startSecondTurn, endRun, wakeSettledAt, letRecoverySave, letTurnSave, turnSaved, close };
}

/** The page's reads of the task's runs, and a way to stop it hearing again that one of them has ended. */
async function watchRuns(page: Page) {
  const reading = new Set<unknown>();
  const last = { startedAt: 0 };
  const ofRuns = (url: string) => /\/api\/issues\/[^/]+\/runs\?/.test(url);
  page.on("request", (request) => { if (ofRuns(request.url())) { reading.add(request); last.startedAt = Date.now(); } });
  page.on("requestfinished", (request) => { reading.delete(request); });
  page.on("requestfailed", (request) => { reading.delete(request); });
  // The server's own live events pass through unchanged until `mute`, which drops only news of a run's status.
  let muted = false;
  await page.routeWebSocket(/\/events\/ws/, (socket) => {
    socket.connectToServer().onMessage((message) => {
      if (!muted || !String(message).includes('"type":"heartbeat.run.status"')) socket.send(message);
    });
  });
  return { reading, last, mute: () => { muted = true; } };
}

/** The line under the saved answer: how long it took, when, and Copy. */
function footer(page: Page, commentId: string) {
  return page.locator(`#comment-${commentId}`).getByTestId("task-chat-answer-footer");
}

async function setHidden(page: Page, hidden: boolean) {
  await page.evaluate((value) => {
    Object.defineProperty(document, "visibilityState", { configurable: true, get: () => value ? "hidden" : "visible" });
    Object.defineProperty(document, "hidden", { configurable: true, get: () => value });
    document.dispatchEvent(new Event("visibilitychange"));
  }, hidden);
}

const DESKTOP = { viewport: { width: 1280, height: 900 } };
const PHONE = { viewport: { width: 390, height: 844 }, isMobile: true, hasTouch: true };

const VIEWS = [
  { name: "desktop-chat", surface: "chat", screen: DESKTOP, hidden: false },
  { name: "phone-chat", surface: "chat", screen: PHONE, hidden: false },
  { name: "desktop-chat-hidden-tab", surface: "chat", screen: DESKTOP, hidden: true },
  { name: "desktop-task", surface: "task", screen: DESKTOP, hidden: false },
  { name: "phone-task", surface: "task", screen: PHONE, hidden: false },
] as const;

// A person keeps the page open while the recovery step saves the answer before the server that ran the turn does.
for (const view of VIEWS) {
  test.describe(view.name, () => {
    test("the length stays under an answer that the recovery step saved", async ({ browser }, info) => {
      // Each view is filmed at its own size.
      const context = await browser.newContext({ ...view.screen,
        recordVideo: { dir: info.outputPath("film"), size: view.screen.viewport } });
      const page = await context.newPage();
      const reads = await watchRuns(page);
      const turn = await prepare(page, view.surface);
      const shot = async (name: string) => {
        if (process.env.WC_SHOTS) await page.screenshot({ path: path.join(process.env.WC_SHOTS, `${view.name}-${name}.png`) });
      };
      try {
        const runId = await turn.startSecondTurn();
        await turn.endRun();
        // The server tells the page that the run has ended, and once more when it settles the run's wake. All reads
        // of that are over before anything saves the answer, as when "Worked for" has stood under an answer for a few
        // seconds. The page sends some rereads up to two seconds late, so it has to have been quiet for longer.
        const settledAt = await turn.wakeSettledAt(runId);
        await expect.poll(() => reads.reading.size === 0 &&
          Date.now() - Math.max(reads.last.startedAt, settledAt) > 3_000, WAIT).toBe(true);
        // While that server is held, news that a run has ended can reach the page once more, seconds later. That
        // would read the runs again and bring the line back by itself, so the page hears no more of it from here on.
        reads.mute();
        // The answer is there with its length, and nothing has saved it yet.
        const live = page.getByTestId("task-chat-answer-footer").filter({ hasText: "Worked for" });
        await expect(live).toHaveCount(2, WAIT);
        expect(await turn.replies()).toHaveLength(1);
        await shot("a-answer-comes");

        if (view.hidden) await setHidden(page, true);
        await turn.letRecoverySave();
        await expect.poll(async () => (await turn.replies()).length, WAIT).toBe(2);
        const reply = (await turn.replies())[1];
        // The server that ran the turn is still held, so only the recovery step's save can have told the page. A
        // hidden tab has to hear it too: it reads everything again only once it is looked at.
        await expect.soft(footer(page, reply.id), "after the recovery step saved the answer").toContainText("Worked for");
        if (view.hidden) await setHidden(page, false);
        await shot("b-saved");

        await turn.letTurnSave();
        await turn.turnSaved(runId);
        await expect.soft(footer(page, reply.id), "after the turn finished").toContainText("Worked for");
        expect.soft(await turn.announcements(reply.id), "announcements of the answer").toBe(1);
        expect.soft(await turn.announcements(turn.first.id), "announcements of an answer nothing held back").toBe(1);
        expect(await turn.replies()).toHaveLength(2);
        await shot("c-finished");

        await page.reload();
        await expect(footer(page, reply.id)).toContainText("Worked for", WAIT);
        await shot("d-reloaded");

        if (view.name === "desktop-chat") {
          // A deleted answer is neither saved nor announced again, also after a later turn has run.
          // Only its author may delete it: the agent, with a key of its own.
          await json(await page.request.delete(`/api/issues/${turn.issue().id}/comments/${reply.id}`,
            { headers: { authorization: `Bearer ${await turn.agentKey()}` } }));
          await send(page, `And the quills. ${ASK}`);
          await expect.poll(async () => (await turn.replies()).length, WAIT).toBe(2);
          await turn.idle();
          expect((await turn.replies()).map((comment) => comment.id)).not.toContain(reply.id);
          expect.soft(await turn.announcements(reply.id), "announcements of the deleted answer").toBe(1);
          expect(Number((await turn.sql`select count(*) n from issue_comments
            where created_by_run_id = ${runId}`)[0].n)).toBe(1);
        }
      } finally {
        await turn.close();
        await context.close();
        if (process.env.WC_SHOTS) await page.video()!.saveAs(path.join(process.env.WC_SHOTS, `${view.name}.webm`));
      }
    });
  });
}

// Both reach the save at the same moment: the turn has already read that there is no answer yet, the recovery step
// saves it first, and the turn then asks for the same answer to be saved.
test("an answer that both save at the same moment is announced once", async ({ page }) => {
  const turn = await prepare(page, "chat");
  const inLine = async (query: string) => Number((await turn.sql`select count(*) n from pg_stat_activity
    where datname = current_database() and wait_event_type = 'Lock' and wait_event in ('transactionid', 'tuple')
    and query like ${query}`)[0].n);
  try {
    const runId = await turn.startSecondTurn();
    await turn.endRun();
    // Both have to lock the task to save. The recovery step stands in line first.
    await turn.issueLock`begin`;
    await turn.issueLock`select 1 from issues where id = ${turn.issue().id} for no key update`;
    await turn.letRecoverySave();
    await expect.poll(() => inLine("%from \"issues\"%"), WAIT).toBeGreaterThan(0);
    await turn.letTurnSave();
    // The comment writer's own lock of the task, which only the server that ran the turn takes this way.
    await expect.poll(() => inLine('select "id" from "issues" where%for update'), WAIT).toBe(1);
    expect(await turn.replies()).toHaveLength(1);
    await turn.issueLock`commit`;
    await turn.turnSaved(runId);

    const replies = await turn.replies();
    expect(replies).toHaveLength(2);
    const [run] = await turn.sql`select result_json->'presentationDecision' as decision from heartbeat_runs where id = ${runId}`;
    // The turn went its own way to save: it had not seen the recovery step's answer when it chose to.
    expect(run.decision.reasonCodes).toContain("resolved_response_materialized");
    expect(run.decision.commentId).toBe(replies[1].id);
    expect(await turn.announcements(replies[1].id)).toBe(1);
    await expect(footer(page, replies[1].id)).toContainText("Worked for", WAIT);
  } finally {
    await turn.close();
  }
});
