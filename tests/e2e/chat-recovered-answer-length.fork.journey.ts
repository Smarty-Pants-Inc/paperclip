import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test, type APIResponse, type Page } from "@playwright/test";
import { send } from "./agent-chat.shared";

test.setTimeout(240_000);
// The views below film their own pages; this films the last test's.
test.use({ video: "on" });
// The generic journey job has no native runner. Never fall through to an installed provider.
test.skip(!process.env.RECOVERED_REPLY_FIXTURE, "Use tests/e2e/playwright-recovered-reply.config.ts with real runnerd.");

const ENDING = 340_011;
const REPLY = "Codex completed the fake turn.";
// The scripted provider marks its reply as the final answer, as a real one does: only such a reply has an end time.
const ASK = "FINAL-ANSWER";
// What it reports when it ends its turn to wait for the task's monitor; that report is posted as the answer.
const WAITING = "The ledgers are still being counted. I will look again later.";
const inAnHour = () => `WAIT-UNTIL:${new Date(Date.now() + 3_600_000).toISOString()}`;
const WAIT = { timeout: 90_000 };

function createSql() {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
  return postgres(config.database.connectionString, { max: 1, onnotice: () => {} });
}

/** Reads an answer. Playwright's report keeps the title of a check that passes, too, and the error for an answer that
 * isn't JSON quotes it: so both name only the status, never the answer. */
async function readAnswer(ok: boolean, status: number, parse: () => Promise<any>) {
  expect(ok, `status ${status}`).toBe(true);
  return parse().catch(() => { throw new Error(`The answer with status ${status} could not be read as JSON.`); });
}
const json = (response: APIResponse) => readAnswer(response.ok(), response.status(), () => response.json());

/** Sends one request as the agent, with a key made for it. Playwright's own client writes the headers of a failed request
 * into its error, and a trace keeps every answer. So Node's fetch sends both requests, and the key never leaves here. */
async function asAgent(page: Page, agentId: string, method: "POST" | "DELETE", url: string,
  headers: Record<string, string> = {}, data?: unknown) {
  const { origin } = new URL(page.url());
  const call = async (method: string, url: string, headers: Record<string, string>, data?: unknown) => {
    const response = await fetch(origin + url, { method, headers: { "content-type": "application/json", ...headers },
      body: JSON.stringify(data), signal: AbortSignal.timeout(30_000) }).catch(() => null);
    if (!response) throw new Error(`The ${method} request got no answer.`);
    return readAnswer(response.ok, response.status, () => response.json());
  };
  const { token } = await call("POST", `/api/agents/${agentId}/keys`, {}, { name: "test" });
  return call(method, url, { ...headers, authorization: `Bearer ${token}` }, data);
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
  /** The agent's comments that stand, in order; with `body`, those that say it. */
  const replies = async (body: string | null = REPLY) => {
    issue ??= await json(await request.get(`/api/companies/${company.id}/chats/${agent.id}`));
    if (!issue) return [];
    const all = await json(await request.get(`/api/issues/${issue.id}/comments?order=asc`)) as any[];
    return all.filter((comment) => comment.authorAgentId === agent.id && (!body || comment.body === body) && !comment.deletedAt);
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
  const startSecondTurn = async (also = "") => {
    if (surface === "chat") await send(page, `And the inkwells too. ${ASK} ${also}`.trim());
    else await json(await request.post(`/api/issues/${issue.id}/comments`, { data: { body: `And the inkwells too. ${ASK} ${also}`, reopen: true } }));
    return holdEnding();
  };
  const holdEnding = async () => {
    await expect.poll(() => waiters(ENDING), WAIT).toBe(1);
    const [run] = await sql`select id from heartbeat_runs where company_id = ${company.id}::uuid and status = 'running'`;
    await rowLock`begin`;
    // The recovery step starts with this row.
    await rowLock`select 1 from native_run_finalizations
      where company_id = ${company.id}::uuid and run_id = ${run.id} for update`;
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
      join heartbeat_runs r on r.wakeup_request_id = w.id and r.company_id = w.company_id
      where r.company_id = ${company.id}::uuid and r.id = ${runId}`)[0];
    await expect.poll(async () => (await read()).status, WAIT).toBe("completed");
    return new Date((await read()).updated_at).getTime();
  };
  const turnSaved = async (runId: string) => {
    await expect.poll(async () => Number((await sql`select count(*) n from heartbeat_run_events
      where company_id = ${company.id}::uuid and run_id = ${runId} and event_type = 'run.presentation.resolved'`)[0].n), WAIT).toBe(1);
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
  return { companyId: company.id, agentId: agent.id as string, sql, issueLock, issue: () => issue, route, first, replies, announcements, waiters, idle,
    startSecondTurn, holdEnding, endRun, wakeSettledAt, letRecoverySave, letTurnSave, turnSaved, close };
}

const RUNS_READ = /\/api\/issues\/[^/]+\/runs(\?|$)/;

/**
 * The page's reads of the task's runs, and when an answer's announcement reached it. `mute` stops the page hearing
 * that a run has changed; `hold` keeps the answers to reads sent from then on, until `release`.
 */
async function watchRuns(page: Page) {
  const reading = new Set<unknown>();
  const last = { startedAt: 0, releasedAt: 0 };
  const sent: string[] = [];
  const announced = new Map<string, number>();
  let onComment: ((id: string) => void) | undefined;
  const nextComment = () => new Promise<string>(resolve => { onComment = resolve; });
  const ofRuns = (url: string) => RUNS_READ.test(url);
  page.on("request", (request) => {
    if (!ofRuns(request.url())) return;
    reading.add(request);
    last.startedAt = Date.now();
    sent.push(request.url().replace(/.*\/api\/issues\/[^/]+/, ""));
  });
  page.on("requestfinished", (request) => { reading.delete(request); });
  page.on("requestfailed", (request) => { reading.delete(request); });
  // The server's own live events pass through unchanged until `mute`, which drops only news of a run's status.
  let muted = false;
  await page.routeWebSocket(/\/events\/ws/, (socket) => {
    socket.connectToServer().onMessage((message) => {
      const event = JSON.parse(String(message));
      if (muted && event.type === "heartbeat.run.status") return;
      socket.send(message);
      if (event.payload?.action === "issue.comment_added") {
        const commentId = event.payload.details?.commentId;
        announced.set(commentId, Date.now());
        onComment?.(commentId);
        onComment = undefined;
      }
    });
  });
  // The server answers a held read at once, with what it has then; only the page gets that answer late.
  let holding = false;
  let release!: () => void;
  const released = new Promise<void>((resolve) => { release = resolve; });
  const held: string[] = [];
  await page.route(RUNS_READ, async (route) => {
    if (!holding) return route.continue();
    const response = await route.fetch();
    held.push(route.request().url());
    await released;
    await route.fulfill({ response });
  });
  return { reading, last, sent, announced, nextComment, held, mute: () => { muted = true; },
    hold: () => { holding = true; }, stopHolding: () => { holding = false; },
    release: () => { last.releasedAt ||= Date.now(); release(); } };
}

/** The answer's announcement reached the page, and the page has read no runs for a while, also since a release. */
function heardAndQuiet(reads: Awaited<ReturnType<typeof watchRuns>>, commentId: string) {
  const heard = reads.announced.get(commentId);
  return heard !== undefined && Date.now() - Math.max(heard, reads.last.startedAt, reads.last.releasedAt) > 3_000;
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
        const before = reads.sent.length;
        await turn.letRecoverySave();
        await expect.poll(async () => (await turn.replies()).length, WAIT).toBe(2);
        const reply = (await turn.replies())[1];
        // The server that ran the turn is still held, so only the recovery step's save can have told the page. A
        // hidden tab has to hear it too: it reads everything again only once it is looked at.
        await expect.soft(footer(page, reply.id), "after the recovery step saved the answer").toContainText("Worked for");
        if (view.hidden) await setHidden(page, false);
        await shot("b-saved");
        await expect.poll(() => heardAndQuiet(reads, reply.id), WAIT).toBe(true);
        console.log("RUN READS", view.name, "nothing under way", JSON.stringify(reads.sent.slice(before)));

        await turn.letTurnSave();
        await turn.turnSaved(runId);
        await expect.soft(footer(page, reply.id), "after the turn finished").toContainText("Worked for");
        expect.soft(await turn.announcements(reply.id), "announcements of the answer").toBe(1);
        expect.soft(await turn.announcements(turn.first.id), "announcements of an answer nothing held back").toBe(1);
        expect(await turn.replies()).toHaveLength(2);
        await shot("c-finished");

        await page.reload();
        await expect(footer(page, reply.id)).toContainText("Worked for", WAIT);
        // Chats keep both runs. A reopened task can render the earlier, non-recovered
        // answer as a plain comment on reload, including on the unmodified base.
        if (view.surface === "chat") await expect(footer(page, turn.first.id)).toContainText("Worked for", WAIT);
        else await expect(page.locator(`#comment-${turn.first.id}`)).toContainText(REPLY, WAIT);
        await shot("d-reloaded");

        if (view.name === "desktop-chat") {
          // A deleted answer is neither saved nor announced again, also after a later turn has run.
          // Only its author may delete it: the agent, with a key of its own.
          await asAgent(page, turn.agentId, "DELETE", `/api/issues/${turn.issue().id}/comments/${reply.id}`);
          await send(page, `And the quills. ${ASK}`);
          await expect.poll(async () => (await turn.replies()).length, WAIT).toBe(2);
          await turn.idle();
          expect((await turn.replies()).map((comment) => comment.id)).not.toContain(reply.id);
          expect.soft(await turn.announcements(reply.id), "announcements of the deleted answer").toBe(1);
          expect(Number((await turn.sql`select count(*) n from issue_comments
            where company_id = ${turn.companyId}::uuid and created_by_run_id = ${runId}`)[0].n)).toBe(1);
        }
      } finally {
        await turn.close();
        await context.close();
        if (process.env.WC_SHOTS) await page.video()!.saveAs(path.join(process.env.WC_SHOTS, `${view.name}.webm`));
      }
    });
  });
}

// A read of the runs from before the save can still be under way when the save is announced. What it brings has no
// end time for the answer, so the page has to read once more after it, whoever saved the answer.
for (const surface of ["chat", "task"] as const) {
  for (const saver of ["recovery-step", "turn"] as const) {
    for (const [size, screen] of [["desktop", DESKTOP], ["phone", PHONE]] as const) {
      const name = `${size}-${surface}-older-read-${saver}-saves`;
      test(`${name}: the length stays when an older read of the runs is under way`, async ({ browser }, info) => {
        const context = await browser.newContext({ ...screen,
          recordVideo: { dir: info.outputPath("film"), size: screen.viewport } });
        const page = await context.newPage();
        const reads = await watchRuns(page);
        const turn = await prepare(page, surface);
        try {
          const runId = await turn.startSecondTurn();
          reads.hold();
          await turn.endRun();
          const settledAt = await turn.wakeSettledAt(runId);
          await expect.poll(() => reads.held.length > 0 &&
            Date.now() - Math.max(reads.last.startedAt, settledAt) > 3_000, WAIT).toBe(true);
          reads.mute();
          reads.stopHolding();
          const before = reads.sent.length;
          if (saver === "turn") await turn.letTurnSave();
          else await turn.letRecoverySave();
          await expect.poll(async () => (await turn.replies()).length, WAIT).toBe(2);
          const reply = (await turn.replies())[1];
          await expect.poll(() => heardAndQuiet(reads, reply.id), WAIT).toBe(true);
          // The reply is drawn. Until the page has read the run it may not know yet that the reply has a length to show.
          await expect(page.locator(`#comment-${reply.id}`)).toBeVisible(WAIT);
          // Only now do the older reads bring what they were answered with.
          reads.release();
          await expect.soft(footer(page, reply.id), "after the older read has ended").toContainText("Worked for", WAIT);
          await expect.poll(() => reads.reading.size === 0 && heardAndQuiet(reads, reply.id), WAIT).toBe(true);
          const sent = reads.sent.slice(before);
          console.log("RUN READS", name, "older read under way", JSON.stringify(sent));
          // The runs are slow to read: one more read of the history, for the older one, and no read sent twice.
          expect.soft(sent.filter((read) => !read.includes("requestCommentIds=")).length, "history reads").toBeLessThanOrEqual(1);
          expect.soft(new Set(sent).size, "reads sent once each").toBe(sent.length);
          if (process.env.WC_SHOTS) await page.screenshot({ path: path.join(process.env.WC_SHOTS, `${name}.png`) });
          // The other one finds the answer there and announces nothing more.
          if (saver === "turn") await turn.letRecoverySave();
          else await turn.letTurnSave();
          await turn.turnSaved(runId);
          expect(await turn.replies()).toHaveLength(2);
          expect(await turn.announcements(reply.id)).toBe(1);
        } finally {
          reads.release();
          await turn.close();
          await context.close();
          if (process.env.WC_SHOTS) await page.video()!.saveAs(path.join(process.env.WC_SHOTS, `${name}.webm`));
        }
      });
    }
  }
}

// The comment arrives while the previous history read is held. Leave before
// the live batch flushes, let that old answer land off screen, then go Back.
for (const saver of ["recovery-step", "turn"] as const) {
  for (const [size, screen] of [["desktop", DESKTOP], ["phone", PHONE]] as const) {
    const name = `${size}-back-before-flush-${saver}`;
    test(`${name}: the saved reply has its time on return without a reload`, async ({ browser }, info) => {
      const context = await browser.newContext({ ...screen,
        recordVideo: { dir: info.outputPath("film"), size: screen.viewport } });
      const page = await context.newPage();
      const reads = await watchRuns(page);
      const turn = await prepare(page, "chat");
      try {
        const chat = page.url();
        const origin = await page.evaluate(() => performance.timeOrigin);
        const runId = await turn.startSecondTurn();
        reads.hold();
        await turn.endRun();
        const settledAt = await turn.wakeSettledAt(runId);
        await expect.poll(() => reads.held.some(url => url.endsWith("/runs?view=recent")) &&
          Date.now() - Math.max(reads.last.startedAt, settledAt) > 3_000, WAIT).toBe(true);
        reads.mute();
        reads.stopHolding();
        const before = reads.sent.length;
        const announcement = reads.nextComment();
        if (saver === "turn") await turn.letTurnSave();
        else await turn.letRecoverySave();
        const replyId = await announcement;
        // Use the existing navigation link immediately, without a locator retry or a new document.
        await page.evaluate(() => document.querySelector<HTMLAnchorElement>('a[href$="/issues"]')!.click());
        await page.waitForURL(url => url.pathname.endsWith("/issues"));
        await expect.poll(() => heardAndQuiet(reads, replyId), WAIT).toBe(true);
        expect(reads.sent.slice(before), "left before an active refresh").not.toContain("/runs?view=recent");
        reads.release();
        await expect.poll(() => reads.reading.size === 0 && heardAndQuiet(reads, replyId), WAIT).toBe(true);
        await page.goBack();
        await page.waitForURL(chat);
        expect(await page.evaluate(() => performance.timeOrigin)).toBe(origin);
        await expect(page.locator(`#comment-${replyId}`)).toBeVisible();
        await expect(footer(page, replyId), "after Back without reload").toContainText("Worked for");
        await expect(footer(page, turn.first.id)).toContainText("Worked for");
        if (process.env.WC_SHOTS) await page.screenshot({ path: path.join(process.env.WC_SHOTS, `${name}.png`) });
        if (saver === "turn") await turn.letRecoverySave();
        else await turn.letTurnSave();
        await turn.turnSaved(runId);
        expect((await turn.replies()).map(c => c.id)).toEqual([turn.first.id, replyId]);
        expect(await turn.announcements(replyId)).toBe(1);
      } finally {
        reads.release();
        await turn.close();
        await context.close();
        if (process.env.WC_SHOTS) await page.video()!.saveAs(path.join(process.env.WC_SHOTS, `${name}.webm`));
      }
    });
  }
}

// An agent that ends its turn to wait for the task's monitor has its report posted as the answer. The person only
// sees it if whoever saves it says so.
for (const [size, screen] of [["desktop", DESKTOP], ["phone", PHONE]] as const) {
  const name = `${size}-task-monitor-answer`;
  test(`${name}: the answer of a turn that waits for its monitor shows when the recovery step saves it`, async ({ browser }, info) => {
    const context = await browser.newContext({ ...screen,
      recordVideo: { dir: info.outputPath("film"), size: screen.viewport } });
    const page = await context.newPage();
    const reads = await watchRuns(page);
    const turn = await prepare(page, "task");
    const shot = async (stage: string) => {
      if (process.env.WC_SHOTS) await page.screenshot({ path: path.join(process.env.WC_SHOTS, `${name}-${stage}.png`) });
    };
    try {
      const runId = await turn.startSecondTurn(inAnHour());
      await turn.endRun();
      const settledAt = await turn.wakeSettledAt(runId);
      await expect.poll(() => reads.reading.size === 0 &&
        Date.now() - Math.max(reads.last.startedAt, settledAt) > 3_000, WAIT).toBe(true);
      reads.mute();
      expect(await turn.replies(null)).toHaveLength(1);
      await turn.letRecoverySave();
      await expect.poll(async () => (await turn.replies(null)).length, WAIT).toBe(2);
      const answer = (await turn.replies(null))[1];
      expect(answer.body).toBe(WAITING);
      const shown = page.locator(`#comment-${answer.id}`);
      await expect.soft(shown, "after the recovery step saved the answer").toContainText(WAITING);
      await shot("a-saved");

      await turn.letTurnSave();
      await turn.turnSaved(runId);
      await expect.soft(shown, "after the turn finished").toContainText(WAITING);
      console.log("SEEN", name, JSON.stringify({ afterTheTurn: await shown.allInnerTexts() }));
      await shot("b-finished");
      expect.soft(await turn.announcements(answer.id), "announcements of the answer").toBe(1);

      await page.reload();
      await expect(shown).toContainText(WAITING, WAIT);
      console.log("SEEN", name, JSON.stringify({ afterAReload: await shown.allInnerTexts() }));
      await shot("c-reloaded");
    } finally {
      await turn.close();
      await context.close();
      if (process.env.WC_SHOTS) await page.video()!.saveAs(path.join(process.env.WC_SHOTS, `${name}.webm`));
    }
  });
}

// The agent may have written its report's words as a note during the turn. The note is the answer then: it was
// announced when it was written, and isn't announced a second time.
test("a waiting turn's report that the agent already wrote as a note is announced once", async ({ page }) => {
  const turn = await prepare(page, "task");
  try {
    const runId = await turn.startSecondTurn(inAnHour());
    await turn.endRun();
    const note = await asAgent(page, turn.agentId, "POST", `/api/issues/${turn.issue().id}/comments`,
      { "x-paperclip-run-id": runId }, { body: WAITING });
    await turn.letRecoverySave();
    await expect.poll(async () => (await turn.sql`select result_json->'presentationDecision'->>'commentId' as id
      from heartbeat_runs where company_id = ${turn.companyId}::uuid and id = ${runId}`)[0].id, WAIT).toBe(note.id);
    await turn.letTurnSave();
    await turn.turnSaved(runId);
    expect(await turn.replies(null)).toHaveLength(2);
    expect(await turn.announcements(note.id)).toBe(1);
    await expect(page.locator(`#comment-${note.id}`)).toContainText(WAITING, WAIT);
  } finally {
    await turn.close();
  }
});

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
    await turn.issueLock`select 1 from issues
      where company_id = ${turn.companyId}::uuid and id = ${turn.issue().id} for no key update`;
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
    const [run] = await turn.sql`select result_json->'presentationDecision' as decision from heartbeat_runs
      where company_id = ${turn.companyId}::uuid and id = ${runId}`;
    // The turn went its own way to save: it had not seen the recovery step's answer when it chose to.
    expect(run.decision.reasonCodes).toContain("resolved_response_materialized");
    expect(run.decision.commentId).toBe(replies[1].id);
    expect(await turn.announcements(replies[1].id)).toBe(1);
    await expect(footer(page, replies[1].id)).toContainText("Worked for", WAIT);
  } finally {
    await turn.close();
  }
});

// The Codex protocol doesn't pass a steer's comment id to the provider. Queue a real second message, then
// include its input id in the delivered text so the scripted final can name exactly the question it answers.
async function steerSecondMessage(page: Page, turn: Awaited<ReturnType<typeof prepare>>) {
  await send(page, `And the inkwells too. ${ASK} WAIT-FOR-STEER`);
  await expect(page.getByText(INKWELLS, { exact: true }).first()).toBeVisible(WAIT);
  const body = "And the pens?";
  await page.getByRole("textbox", { name: "editable markdown" }).last().fill(body);
  await page.getByTestId("task-chat-composer-send-menu").click();
  await page.getByTestId("task-chat-send-mode-queue").click();
  const url = `/api/issues/${turn.issue().id}/queued-comments`;
  const read = async () => json(await page.request.get(url));
  await expect.poll(async () => (await read()).entries[0]?.comment.body, WAIT).toBe(body);
  const { queueId, revision, targetRunId, entries } = await read();
  const commentId = entries[0].comment.id;
  const [opening] = await turn.sql`select payload #>> '{prpEvent,turnId}' as turn_id from heartbeat_run_events
    where company_id = ${turn.companyId}::uuid and run_id = ${targetRunId} and event_type = 'turn.started' order by seq limit 1`;
  const edited = await json(await page.request.patch(`${url}/${commentId}`, { data: {
    queueId, revision, body: `${body} EMOJI-REPLY-TO:${opening.turn_id}:input:${commentId}`,
  } }));
  await json(await page.request.post(`${url}/${commentId}/steer`, { data: {
    queueId, revision: edited.revision, targetRunId,
  } }));
  return turn.holdEnding();
}

// A UTF-16 slice at 120 would leave a lone high surrogate in the activity and roll back the entire save.
const EMOJI = "I counted the inkwells and checked the ledgers. Everything is in order, including the extra pens in the bottom drawer. 😀 The final count is twelve.";
const INKWELLS = "There are six inkwells.";
for (const kind of ["chat", "monitor", "steered"] as const) {
  for (const [size, screen] of [["desktop", DESKTOP], ["phone", PHONE]] as const) {
    const name = `${size}-${kind}-emoji`;
    test(`${name}: recovery saves and announces the whole answer once`, async ({ browser }, info) => {
      const context = await browser.newContext({ ...screen, recordVideo: { dir: info.outputPath("film"), size: screen.viewport } });
      const page = await context.newPage();
      const reads = await watchRuns(page);
      const turn = await prepare(page, kind === "monitor" ? "task" : "chat");
      const shot = async (stage: string) => {
        if (process.env.WC_SHOTS) await page.screenshot({ path: path.join(process.env.WC_SHOTS, `${name}-${stage}.png`) });
      };
      const expected = kind === "steered" ? [INKWELLS, EMOJI] : [EMOJI];
      try {
        expect(EMOJI.indexOf("😀")).toBe(119);
        const runId = kind === "steered" ? await steerSecondMessage(page, turn)
          : await turn.startSecondTurn(kind === "monitor" ? `EMOJI-ANSWER ${inAnHour()}` : "EMOJI-ANSWER");
        await turn.endRun();
        await turn.wakeSettledAt(runId);
        reads.mute();
        expect(await turn.replies(null)).toHaveLength(1);
        await shot("a-before-save");
        const notices = await page.evaluateHandle(() => {
          const seen: string[] = [];
          new MutationObserver(() => {
            if (document.querySelector('[aria-label="Dismiss notification"]')) seen.push("toast");
          }).observe(document.body, { childList: true, subtree: true });
          return seen;
        });
        // Only recovery can save until letTurnSave. Read back the comments, not the live preview.
        await turn.letRecoverySave();
        await expect.poll(async () => (await turn.replies(null)).slice(1).map(c => c.body),
          { message: "answers committed by recovery", timeout: 30_000 }).toEqual(expected);
        const answers = (await turn.replies(null)).slice(1);
        const savedTimes = new Map<string, string>();
        const checkAnswers = async () => {
          for (const answer of answers) {
            const shown = page.locator(`#comment-${answer.id}`);
            await expect(shown).toContainText(answer.body, WAIT);
            await expect(shown).toBeVisible();
            if (kind !== "monitor") {
              const label = footer(page, answer.id).getByTestId("task-chat-answer-end-state");
              await expect(label).toContainText("Worked for", WAIT);
              const elapsed = await label.innerText();
              if (!savedTimes.has(answer.id)) savedTimes.set(answer.id, elapsed);
              expect(elapsed).toBe(savedTimes.get(answer.id));
            }
            expect(await turn.announcements(answer.id)).toBe(1);
          }
        };
        await checkAnswers();
        for (const answer of answers) {
          await expect.poll(() => reads.announced.has(answer.id), WAIT).toBe(true);
          const [entry] = await turn.sql`select details from activity_log
            where company_id = ${turn.companyId}::uuid and run_id = ${runId}
            and action = 'issue.comment_added' and details->>'commentId' = ${answer.id}`;
          expect(entry.details).toEqual({ commentId: answer.id, authorizationReason: "internal_agent_write",
            source: "run_presentation_resolver", presentationSource: kind === "monitor" ? "semantic_result_summary" : "final_agent_message" });
        }
        await shot("b-saved");
        await turn.letTurnSave();
        await turn.turnSaved(runId);
        await checkAnswers();
        expect(await notices.jsonValue()).toEqual([]);
        await page.reload();
        await checkAnswers();
        expect(await turn.replies(null)).toHaveLength(1 + expected.length);
        if (savedTimes.size) console.log("DURATIONS", name, [...savedTimes.values()]);
        await shot("c-reloaded");
      } catch (error) {
        await shot("failure");
        throw error;
      } finally {
        await turn.close();
        await context.close();
        if (process.env.WC_SHOTS) await page.video()!.saveAs(path.join(process.env.WC_SHOTS, `${name}.webm`));
      }
    });
  }
}
