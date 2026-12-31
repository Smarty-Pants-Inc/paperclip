import { randomUUID } from "node:crypto";
import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test, type APIRequestContext, type Page } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

test.setTimeout(180_000);
test.use({ serviceWorkers: "block", trace: "retain-on-failure", viewport: { width: 1440, height: 900 } });

type Fixture = Awaited<ReturnType<typeof setup>>;

// performance.now() in the page starts at navigation, before the thread starts
// INITIAL_HISTORY_REVEAL_TIMEOUT_MS and before we wait for plugins. The loading
// notice alone is unreliable: it disappears offline and during recovery.
function expectReplyBeforeLimit(at: number) {
  expect(at, `Reply observed ${Math.round(at)} ms after navigation; cannot tell whether the reply or the 15 s history timeout opened the chat`)
    .toBeLessThan(15_000);
}

async function boardUserId(request: APIRequestContext): Promise<string> {
  const me = await json(await request.get("/api/cli-auth/me"));
  return me.userId as string;
}

async function createChat(request: APIRequestContext, f: Fixture) {
  return json(await request.post(f.chatPath));
}

// Seeds the real tables a completed chat turn leaves behind: comments, linked
// runs with wake comments, activity, and delivered wakeup rows (the durable
// outbox fence). The last turn can still be running with or without a reply.
async function seedConversation(
  request: APIRequestContext,
  f: Fixture,
  turns: number,
  options: { openLast?: boolean; repliedWhileRunning?: boolean; pendingQuestion?: boolean; followUpBeforeReply?: string; returned?: string } = {},
) {
  const userId = await boardUserId(request);
  const chat = await createChat(request, f);
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
  const sql = postgres(config.database.connectionString, { max: 1 });
  const base = Date.now() - 30 * 60_000;
  const step = 60_000;
  const comments: Array<{ id: string; runId: string | null; body: string; at: Date }> = [];
  const runs: Array<{
    id: string;
    status: string;
    startedAt: Date;
    finishedAt: Date | null;
    userCommentId: string;
    at: Date;
  }> = [];
  try {
    await sql`update issues set created_at = ${new Date(base - 60_000)}, updated_at = ${new Date(base + turns * step)}
      where id = ${chat.id}`;
    for (let index = 0; index < turns; index += 1) {
      const last = index === turns - 1;
      const open = options.openLast === true && last;
      const at = new Date(open ? Date.now() - 5_000 : +base + index * step);
      const startedAt = new Date(+at + (open ? 1_000 : 5_000));
      const replyAt = new Date(+at + (open ? 2_000 : 20_000));
      const userCommentId = randomUUID();
      const replyCommentId = randomUUID();
      const runId = randomUUID();
      runs.push({ id: runId, status: open ? "running" : "succeeded", startedAt, finishedAt: open ? null : replyAt, userCommentId, at });
      comments.push({ id: userCommentId, runId: null, body: `Person message ${index}`, at });
      if (!open || options.repliedWhileRunning) {
        comments.push({
          id: replyCommentId,
          runId,
          body: last ? "Newest saved agent reply." : `Agent reply ${index}`,
          at: replyAt,
        });
      }
    }
    if (options.followUpBeforeReply) {
      // Sent while the last turn was still working: the turn's own answer is saved after it.
      const reply = comments.at(-1)!;
      comments.push({ id: randomUUID(), runId: null, body: options.followUpBeforeReply, at: new Date(+reply.at - 500) });
    }
    let returned: { id: string; runId: string } | null = null;
    if (options.returned) {
      // Two answered turns follow it, so only the read by request comments still finds its stopped turn.
      const at = new Date(+runs.at(-3)!.at + 30_000);
      returned = { id: randomUUID(), runId: randomUUID() };
      comments.splice(comments.length - 4, 0, { id: returned.id, runId: null, body: options.returned, at });
      runs.splice(runs.length - 2, 0, { id: returned.runId, status: "cancelled", startedAt: at, finishedAt: new Date(+at + 2_000), userCommentId: returned.id, at });
    }
    for (const run of runs) {
      await sql`insert into heartbeat_runs (id, company_id, agent_id, issue_id, scope_kind, invocation_source, status,
        runtime_mode, context_snapshot, created_at, started_at, finished_at, log_bytes)
        values (${run.id}, ${f.company.id}, ${f.agent.id}, ${chat.id}, 'issue', 'on_demand', ${run.status},
        'native', ${sql.json({ issueId: chat.id, wakeCommentId: run.userCommentId })},
        ${run.at}, ${run.startedAt}, ${run.finishedAt}, 0)`;
    }
    if (returned) {
      const personStop = { actorType: "user", userId, requestedAt: new Date().toISOString(), returned: [returned.id] };
      await sql`update heartbeat_runs set result_json = ${sql.json({ personStop })} where id = ${returned.runId}`;
    }
    if (options.openLast) {
      const running = runs.at(-1)!;
      await sql`update issues set status = 'in_progress', conversation_state = 'active',
        execution_run_id = ${running.id}, updated_at = ${new Date()}
        where id = ${chat.id}`;
    }
    for (const comment of comments) {
      const isAgent = comment.runId !== null;
      if (!isAgent) {
        const run = runs.find((candidate) => candidate.userCommentId === comment.id);
        if (run) await sql`insert into agent_wakeup_requests (id, company_id, agent_id, source, trigger_detail, reason,
          payload, status, requested_by_actor_type, requested_by_actor_id, idempotency_key, run_id,
          requested_at, claimed_at, finished_at, created_at, updated_at)
          values (${randomUUID()}, ${f.company.id}, ${f.agent.id}, 'on_demand', 'manual', 'issue_commented',
          ${sql.json({ issueId: chat.id, commentId: comment.id })}, ${run.status === "running" ? "claimed" : "completed"},
          'user', ${userId}, ${`conversation-comment:${comment.id}`}, ${run.id}, ${comment.at}, ${run.startedAt},
          ${run.finishedAt}, ${comment.at}, ${comment.at})`;
      }
      await sql`insert into issue_comments (id, company_id, issue_id, author_type, author_agent_id, author_user_id,
        created_by_run_id, body, origin, client_request_id, created_at, updated_at)
        values (${comment.id}, ${f.company.id}, ${chat.id}, ${isAgent ? "agent" : "user"},
        ${isAgent ? f.agent.id : null}, ${isAgent ? null : userId}, ${comment.runId}, ${comment.body}, 'comment',
        ${isAgent ? null : randomUUID()}, ${comment.at}, ${comment.at})`;
      await sql`insert into activity_log (company_id, actor_type, actor_id, action, entity_type, entity_id,
        agent_id, run_id, details, created_at)
        values (${f.company.id}, ${isAgent ? "agent" : "user"}, ${isAgent ? f.agent.id : userId}, 'issue.comment_added',
        'issue', ${chat.id}, ${isAgent ? f.agent.id : null}, ${comment.runId},
        ${sql.json({ commentId: comment.id, identifier: chat.identifier, bodySnippet: comment.body.slice(0, 120) })},
        ${comment.at})`;
    }
    if (options.pendingQuestion) {
      const reply = comments.at(-1)!;
      const payload = {
        version: 1, title: "Choose a destination", submitLabel: "Send answers",
        questions: [{ id: "destination", prompt: "Where should the draft go?", selectionMode: "single", required: true,
          options: [{ id: "inbox", label: "Inbox" }, { id: "archive", label: "Archive" }] }],
      };
      await sql`insert into issue_thread_interactions (company_id, issue_id, kind, status, title, continuation_policy,
        addressee_user_id, created_by_agent_id, source_run_id, source_comment_id, payload)
        values (${f.company.id}, ${chat.id}, 'ask_user_questions', 'pending', ${payload.title}, 'none',
        ${userId}, ${f.agent.id}, ${reply.runId}, ${reply.id}, ${sql.json(payload)})`;
    }
  } finally {
    await sql.end();
  }
  return { chat, userId, comments, runs };
}


// What native recovery does to a turn that fell: it fails, then goes on under the same run id. Written straight to
// the tables, so the page hears no event, as when it has read its runs but isn't subscribed yet.
async function setSeededRun(f: Fixture, chatId: string, runId: string, status: "failed" | "succeeded" | "running") {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
  const sql = postgres(config.database.connectionString, { max: 1 });
  const failed = status === "failed", ended = status !== "running";
  try {
    await sql`update heartbeat_runs set status = ${status}, finished_at = ${ended ? new Date() : null},
      error = ${failed ? "The connection to the provider was lost." : null}, updated_at = now() where id = ${runId}`;
    await sql`update issues set conversation_state = ${ended ? "waiting" : "active"},
      execution_run_id = ${ended ? null : runId}, updated_at = now() where id = ${chatId}`;
  } finally {
    await sql.end();
  }
}

async function settleSeededRun(f: Fixture, runId: string) {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
  const sql = postgres(config.database.connectionString, { max: 1 });
  try {
    await sql`update heartbeat_runs set status = 'cancelled', finished_at = now(), updated_at = now()
      where id = ${runId} and status in ('queued', 'running')`;
    await sql`update issues set status = 'in_review', conversation_state = 'waiting',
      execution_run_id = null, updated_at = now() where execution_run_id = ${runId}`;
  } finally {
    await sql.end();
  }
}

test("a chat whose newest person message has a visible reply reveals it before the request-comment runs read arrives", async ({ page, request }) => {
  const f = await setup(request);
  let release = () => {};
  try {
    const { comments } = await seedConversation(request, f, 12);
    const newestReply = comments.at(-1)!;
    expect(newestReply.body).toBe("Newest saved agent reply.");
    const held = new Promise<void>((resolve) => { release = resolve; });
    let heldCount = 0;
    await page.route(/\/api\/issues\/[^/]+\/runs\?[^#]*requestCommentIds=/, async (route) => {
      heldCount += 1;
      await held;
      await route.continue();
    });
    // Not the load event: that waits for every picture, and the time below is taken after it.
    await page.goto(f.route, { waitUntil: "commit" });
    await expect.poll(() => heldCount, { timeout: 30_000 }).toBeGreaterThan(0);
    // A visible comment can still contain an empty or hidden answer.
    const answer = page.locator(`#comment-${newestReply.id}`).getByText(newestReply.body, { exact: true });
    await expect(answer, "the newest reply text must be visible while runs are held").toBeVisible({ timeout: 30_000 });
    await expect(answer).toBeInViewport();
    const shown = await answer.evaluate((node) => ({
      at: performance.now(),
      readable: node.checkVisibility({ checkOpacity: true, checkVisibilityCSS: true }),
      text: (node as HTMLElement).innerText,
    }));
    expectReplyBeforeLimit(shown.at);
    expect(shown.readable).toBe(true);
    expect(shown.text).toBe(newestReply.body);
  } finally {
    release();
    await f.restore();
  }
});

test("the first reply frame has a usable message box and a stable position with a pending question", async ({ page, request }) => {
  const f = await setup(request);
  let releasePlugins = () => {};
  let releaseRuns = () => {};
  try {
    const { comments } = await seedConversation(request, f, 12, { pendingQuestion: true });
    const reply = comments.at(-1)!;
    const plugins = new Promise<void>((resolve) => { releasePlugins = resolve; });
    const runs = new Promise<void>((resolve) => { releaseRuns = resolve; });
    const pluginsStarted = page.waitForRequest(/\/api\/plugins$/);
    const runsStarted = page.waitForRequest(/\/api\/issues\/[^/]+\/runs\?[^#]*requestCommentIds=/);
    await page.route(/\/api\/plugins$/, async (route) => { await plugins; await route.continue(); });
    await page.route(/\/api\/issues\/[^/]+\/runs\?[^#]*requestCommentIds=/, async (route) => { await runs; await route.continue(); });
    await page.addInitScript((id) => {
      const visible = (node: Element | null) => {
        if (!node) return false;
        const rect = node.getBoundingClientRect();
        return rect.width > 0 && rect.height > 0 && rect.bottom > 0 && rect.top < innerHeight &&
          getComputedStyle(node).visibility !== "hidden";
      };
      type Frame = { at: number; top: number; editable: boolean; question: boolean };
      const w = window as unknown as { firstReply?: Frame; laterReply?: Frame };
      const sample = () => {
        const reply = document.getElementById(`comment-${id}`);
        if (reply && visible(reply)) {
          const dock = document.querySelector('[data-testid="task-chat-composer-dock"]');
          const editor = dock?.querySelector<HTMLElement>('[data-testid="task-chat-composer-input"] [contenteditable="true"]');
          const frame = {
            at: performance.now(), top: reply.getBoundingClientRect().top,
            editable: !!editor && visible(editor) && editor.isContentEditable && !editor.closest('[inert],[aria-disabled="true"],[aria-hidden="true"]'),
            question: visible(dock?.querySelector('[data-testid="task-chat-composer-takeover"]') ?? null),
          };
          w.firstReply ??= frame;
          if (frame.at - w.firstReply.at >= 1_000) { w.laterReply = frame; return; }
        }
        requestAnimationFrame(sample);
      };
      requestAnimationFrame(sample);
    }, reply.id);
    await page.goto(f.route);
    await Promise.all([pluginsStarted, runsStarted]);
    // The real availability check can finish later than the saved transcript.
    // Release it first: the request-comment read must not gate this reply.
    const early = await page.waitForFunction(() => "firstReply" in window, undefined, { timeout: 2_500 })
      .then(() => true, (error) => { if (error.name !== "TimeoutError") throw error; return false; });
    releasePlugins();
    await page.waitForFunction(() => "firstReply" in window, undefined, { timeout: 30_000 });
    releaseRuns();
    await page.waitForFunction(() => "laterReply" in window);
    const [first, later] = await page.evaluate(() => {
      type Frame = { at: number; top: number; editable: boolean; question: boolean };
      const w = window as unknown as { firstReply: Frame; laterReply: Frame };
      return [w.firstReply, w.laterReply] as const;
    });
    console.log(`reply-before-availability=${early} first=${JSON.stringify(first)} later=${JSON.stringify(later)}`);
    expectReplyBeforeLimit(first.at);
    expect(first.editable).toBe(true);
    expect(first.question).toBe(true);
    // Pinning the thread to its end can round the scroll offset by a fraction of a pixel. A jump a person sees is larger.
    expect(Math.abs(later.top - first.top), `the reply moved from ${first.top} to ${later.top}`).toBeLessThan(1);
    expect(early).toBe(false);
  } finally {
    releasePlugins();
    releaseRuns();
    await f.restore();
  }
});

test("a visible reply on a still-running turn has the warm status row on the first cold frame", async ({ page, request }) => {
  const f = await setup(request);
  let release = () => {};
  let runId: string | null = null;
  try {
    const { comments, runs } = await seedConversation(request, f, 12, { openLast: true, repliedWhileRunning: true });
    runId = runs.at(-1)!.id;
    const reply = comments.at(-1)!;
    expect(reply.runId).toBe(runId);
    const requestRuns = /\/api\/issues\/[^/]+\/runs\?[^#]*requestCommentIds=/;
    const held = new Promise<void>((resolve) => { release = resolve; });
    let intercepted = false;
    await page.route(requestRuns, async (route) => {
      intercepted = true;
      await held;
      await route.continue();
    });
    await page.addInitScript(({ replyId, run }) => {
      const visible = (node: Element | null) => {
        if (!node) return false;
        const rect = node.getBoundingClientRect();
        return rect.width > 0 && rect.height > 0 && rect.bottom > 0 && rect.top < innerHeight &&
          getComputedStyle(node).visibility !== "hidden";
      };
      const frame = () => {
        const status = document.querySelector('[data-testid="task-chat-status-line"]');
        return {
          at: performance.now(),
          reply: visible(document.getElementById(`comment-${replyId}`)),
          status: status && visible(status) ? {
            state: status.getAttribute("data-state"),
            label: status.querySelector('[role="status"]')?.textContent,
            thisRun: status.getAttribute("data-clock-key")?.startsWith(`${run}:`),
          } : null,
        };
      };
      const w = window as unknown as { firstChatFrame?: ReturnType<typeof frame>; currentChatFrame: typeof frame };
      w.currentChatFrame = frame;
      const sample = () => {
        if (visible(document.querySelector('[data-testid="task-chat-history-content"]'))) w.firstChatFrame = frame();
        else requestAnimationFrame(sample);
      };
      requestAnimationFrame(sample);
    }, { replyId: reply.id, run: runId });
    await page.goto(f.route);
    await expect.poll(() => intercepted, { timeout: 30_000 }).toBe(true);
    // The read stays held until the chat is open.
    await page.waitForFunction(() => "firstChatFrame" in window, undefined, { timeout: 30_000 });
    const first = await page.evaluate(() => (window as unknown as { firstChatFrame: { at: number; reply: boolean; status: unknown } }).firstChatFrame);
    expectReplyBeforeLimit(first.at);
    const coldResponse = page.waitForResponse(requestRuns);
    release();
    expect((await coldResponse).ok()).toBe(true);
    await expect(page.getByText(reply.body, { exact: true })).toBeVisible();

    const warmResponse = page.waitForResponse(requestRuns);
    await page.reload();
    expect((await warmResponse).ok()).toBe(true);
    await expect(page.getByText(reply.body, { exact: true })).toBeVisible();
    await page.evaluate(() => new Promise<void>((resolve) => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
    const warm = await page.evaluate(() => (window as unknown as { currentChatFrame: () => { reply: boolean; status: unknown } }).currentChatFrame());
    expect((await json(await request.get(`/api/heartbeat-runs/${runId}`))).status).toBe("running");
    console.log(`running-reply first=${JSON.stringify(first)} warm=${JSON.stringify(warm)}`);
    expect(first.status, "the first frame must show this run's status").toMatchObject({ state: "working", thisRun: true });
    expect(warm.reply).toBe(true);
    expect(first.reply).toBe(true);
    expect(first.status).toEqual(warm.status);
  } finally {
    release();
    if (runId) await settleSeededRun(f, runId);
    await f.restore();
  }
});

test("a late answer of the previous turn does not open the chat before the runs read when a newer message waits", async ({ page, request }) => {
  const f = await setup(request);
  let release = () => {};
  let openRunId: string | null = null;
  try {
    const followUp = "Follow-up that waits its turn";
    const { comments, runs } = await seedConversation(request, f, 12, { openLast: true, repliedWhileRunning: true, followUpBeforeReply: followUp });
    openRunId = runs.at(-1)!.id;
    const newestPerson = comments.at(-1)!, lateAnswer = comments.at(-2)!;
    expect(newestPerson.body).toBe(followUp);
    expect(lateAnswer.runId).toBe(openRunId);
    expect(+lateAnswer.at).toBeGreaterThan(+newestPerson.at);
    const held = new Promise<void>((resolve) => { release = resolve; });
    let heldCount = 0;
    await page.route(/\/api\/issues\/[^/]+\/runs\?[^#]*requestCommentIds=/, async (route) => {
      heldCount += 1;
      await held;
      await route.continue();
    });
    const recentRuns = page.waitForResponse(/\/api\/issues\/[^/]+\/runs\?[^#]*view=recent/);
    const permission = page.waitForResponse(/\/api\/plugins$/);
    await page.goto(f.route);
    await expect.poll(() => heldCount, { timeout: 30_000 }).toBeGreaterThan(0);
    // Every other answer the first frame waits for is in: only the held read can keep the chat closed.
    await Promise.all([recentRuns, permission]);
    const content = page.getByTestId("task-chat-history-content");
    const openedWhileHeld = await content.waitFor({ state: "visible", timeout: 2_500 }).then(() => true, () => false);
    expect(openedWhileHeld, "the chat must not open on the previous turn's answer while the runs read is held").toBe(false);
    release();
    await expect(content).toBeVisible({ timeout: 30_000 });
    await expect(page.getByText(lateAnswer.body, { exact: true })).toBeVisible();
  } finally {
    release();
    if (openRunId) await settleSeededRun(f, openRunId).catch(() => {});
    await f.restore();
  }
});

test("an unanswered newest person message with a running run still holds the first frame until the read and paints its status row", async ({ page, request }) => {
  const f = await setup(request);
  let release = () => {};
  let openRunId: string | null = null;
  try {
    const { comments, runs } = await seedConversation(request, f, 12, { openLast: true });
    const newestUser = comments.at(-1)!;
    openRunId = runs.at(-1)!.id;
    expect(newestUser.runId).toBeNull();
    const startedMs = Date.now();
    const held = new Promise<void>((resolve) => { release = resolve; });
    let heldCount = 0;
    let heldAt: number | null = null;
    await page.route(/\/api\/issues\/[^/]+\/runs\?[^#]*requestCommentIds=/, async (route) => {
      heldCount += 1;
      heldAt ??= Date.now() - startedMs;
      await held;
      await route.continue();
    });
    await page.addInitScript((newestBody) => {
      const w = window as unknown as {
        __frames?: { at: number; revealed: boolean; statusVisible: boolean; newestVisible: boolean; statusText: string }[];
      };
      w.__frames = [];
      const visible = (node: Element | null) => {
        if (!node) return false;
        const rect = node.getBoundingClientRect();
        return rect.width > 0 && rect.height > 0 && getComputedStyle(node).visibility !== "hidden";
      };
      const check = () => {
        const content = document.querySelector('[data-testid="task-chat-history-content"]');
        const newest = [...document.querySelectorAll('[id^="comment-"]')].find((node) =>
          node.textContent?.includes(newestBody)) ?? null;
        const status = document.querySelector('[data-testid="task-chat-status-line"]');
        const revealed = visible(content);
        w.__frames!.push({ at: Date.now(), revealed, statusVisible: visible(status), newestVisible: visible(newest),
          statusText: status && visible(status) ? (status.textContent ?? "").trim() : "" });
        requestAnimationFrame(check);
      };
      requestAnimationFrame(check);
    }, newestUser.body);
    await page.goto(f.route);
    await expect.poll(() => heldCount, { timeout: 30_000 }).toBeGreaterThan(0);
    await page.evaluate(() => new Promise<void>((resolve) =>
      requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
    const framesHeld = await page.evaluate(() => (window as unknown as {
      __frames?: { at: number; revealed: boolean; statusVisible: boolean; newestVisible: boolean; statusText: string }[];
    }).__frames ?? []);
    const heldRevealed = framesHeld.filter((frame) => frame.revealed);
    const newestVisibleWhileHeld = framesHeld.some((frame) => frame.newestVisible);
    const loadingVisible = await page.getByTestId("task-chat-history-loading").isVisible();
    const releasedAt = Date.now() - startedMs;
    release();
    await expect(page.getByText(newestUser.body, { exact: true })).toBeVisible({ timeout: 30_000 });
    await expect(page.getByTestId("task-chat-status-line")).toBeVisible({ timeout: 30_000 });
    const frames = await page.evaluate(() => (window as unknown as {
      __frames?: { at: number; revealed: boolean; statusVisible: boolean; newestVisible: boolean; statusText: string }[];
    }).__frames ?? []);
    const revealed = frames.filter((frame) => frame.revealed);
    const firstRevealed = revealed[0] ?? null;
    const revealedWithoutStatus = revealed.filter((frame) => !frame.statusVisible);
    console.log(`hold-seen=${heldAt}ms hold-released=${releasedAt}ms revealed-while-held=${heldRevealed.length} newest-visible-while-held=${newestVisibleWhileHeld} loading-visible-while-held=${loadingVisible}`);
    console.log(`first-revealed-at-ms=${firstRevealed ? firstRevealed.at - startedMs : null} revealed-without-status=${revealedWithoutStatus.length} status-visible-first=${firstRevealed?.statusVisible} status-text-first=${JSON.stringify(firstRevealed?.statusText)} newest-visible-first=${firstRevealed?.newestVisible}`);
    expect(heldRevealed, "the thread must not reveal while the request-comment read is held").toHaveLength(0);
    expect(newestVisibleWhileHeld).toBe(false);
    expect(loadingVisible).toBe(true);
    expect(firstRevealed, "the thread must reveal after the read is released").not.toBeNull();
    expect(firstRevealed!.at - startedMs).toBeGreaterThanOrEqual(releasedAt);
    expect(firstRevealed!.statusVisible, "the first revealed frame must already carry the running status row").toBe(true);
    expect(firstRevealed!.newestVisible).toBe(true);
    expect(revealedWithoutStatus, "no revealed frame may paint without the running status row").toHaveLength(0);
  } finally {
    release();
    if (openRunId) await settleSeededRun(f, openRunId).catch(() => {});
    await f.restore();
  }
});

// A turn that failed can go on, and so can one that had already succeeded when its files could not be saved.
for (const ended of ["failed", "succeeded"] as const) test(`a ${ended} turn that goes on under the same run before the live line opens shows its status row and Stop`, async ({ page, request }) => {
  const f = await setup(request);
  let release = () => {};
  let runId: string | null = null;
  try {
    const { chat, runs } = await seedConversation(request, f, 12, { openLast: true });
    runId = runs.at(-1)!.id;
    await setSeededRun(f, chat.id, runId, ended);
    const connected = new Promise<void>((resolve) => { release = resolve; });
    let socketHeld = false;
    await page.routeWebSocket(`**/api/companies/${f.company.id}/events/ws`, async (socket) => {
      socketHeld = true;
      await connected;
      socket.connectToServer();
    });
    const coldRead = page.waitForResponse(/\/api\/issues\/[^/]+\/runs\?[^#]*requestCommentIds=/);
    await page.goto(f.route);
    const cold: { runId: string; status: string }[] = await json(await coldRead);
    expect(cold.find((run) => run.runId === runId)?.status).toBe(ended);
    await expect(page.getByTestId("task-chat-history-content")).toBeVisible({ timeout: 30_000 });
    await expect.poll(() => socketHeld).toBe(true);
    const stop = page.getByRole("button", { name: "Stop", exact: true });
    await expect(stop).toBeHidden();

    await setSeededRun(f, chat.id, runId, "running");
    release();
    await expect(stop).toBeVisible({ timeout: 20_000 });
    await expect(page.getByTestId("task-chat-status-line")).toBeVisible();
  } finally {
    release();
    if (runId) await settleSeededRun(f, runId).catch(() => {});
    await f.restore();
  }
});

const SCREENS = [["computer", { width: 1440, height: 900 }], ["phone", { width: 390, height: 844 }]] as const;

/** An answered chat with an older message that the person had stopped. Only the held read can say that it comes back. */
async function openWithStoppedMessage(page: Page, request: APIRequestContext, f: Fixture, stopped: string) {
  const { chat, comments } = await seedConversation(request, f, 12, { returned: stopped });
  let release = () => {};
  const held = new Promise<void>((resolve) => { release = resolve; });
  let heldCount = 0;
  await page.route(/\/api\/issues\/[^/]+\/runs\?[^#]*requestCommentIds=/, async (route) => {
    heldCount += 1;
    await held;
    await route.continue();
  });
  await page.goto(f.route, { waitUntil: "commit" });
  await expect.poll(() => heldCount, { timeout: 30_000 }).toBeGreaterThan(0);
  await expect(page.getByText(comments.at(-1)!.body, { exact: true })).toBeVisible({ timeout: 14_000 });
  const personMessages = async () => (await json(await request.get(`/api/issues/${chat.id}/comments?order=asc`)))
    .filter((comment: any) => comment.authorType === "user" && !comment.deletedAt).map((comment: any) => comment.body as string);
  return {
    release, personMessages,
    box: page.locator('[data-testid="task-chat-composer-input"] [contenteditable="true"]'),
    send: page.getByTestId("task-chat-composer-send"),
  };
}

for (const [screen, viewport] of SCREENS) test(`words typed before the runs are read stay alone in the message box, and a stopped message stays in the thread, on a ${screen}`, async ({ page, request }) => {
  await page.setViewportSize(viewport);
  const f = await setup(request);
  let release = () => {};
  try {
    const stopped = "Words the person stopped", typed = "New words";
    const chat = await openWithStoppedMessage(page, request, f, stopped);
    release = chat.release;
    await chat.box.click();
    await page.keyboard.type(typed);
    await expect(chat.box).toHaveText(typed);

    release();
    await expect(page.getByTestId("task-chat-not-read")).toBeVisible({ timeout: 30_000 });
    await expect(page.getByTestId("task-chat-thread").getByText(stopped, { exact: true })).toBeVisible();
    await expect(chat.box).toHaveText(typed);
    await page.keyboard.type(" and more");
    await chat.send.click();
    await expect.poll(async () => (await chat.personMessages()).filter((body) => body.includes(typed)), { timeout: 30_000 })
      .toEqual([`${typed} and more`]);
  } finally {
    release();
    await f.restore();
  }
});

for (const back of ["another page", "a reload"] as const) test(`words typed before the runs are read are still alone in the message box after ${back}`, async ({ page, request }) => {
  const f = await setup(request);
  let release = () => {};
  try {
    const stopped = "Words the person stopped", typed = "New words";
    const chat = await openWithStoppedMessage(page, request, f, stopped);
    release = chat.release;
    await chat.box.click();
    await page.keyboard.type(typed);
    await expect(chat.box).toHaveText(typed);
    const url = page.url();
    if (back === "another page") {
      const read = page.waitForResponse(/\/api\/issues\/[^/]+\/runs\?[^#]*requestCommentIds=/);
      await page.locator('a[href$="/agents"]:visible, a[href$="/dashboard"]:visible, a[href$="/inbox"]:visible, a[href$="/issues"]:visible').first().click();
      await expect(page).not.toHaveURL(url);
      // The read lands while the chat is closed, so the page knows of the stopped message as soon as it is back.
      release();
      await (await read).finished();
      await page.goBack();
    } else {
      // The box saves a draft shortly after the last key.
      await expect.poll(() => page.evaluate((text) => [sessionStorage, localStorage].some((store) =>
        Object.keys(store).some((key) => store.getItem(key) === text)), typed)).toBe(true);
      release();
      await page.reload();
    }
    await expect(page).toHaveURL(url);
    await expect(page.getByTestId("task-chat-not-read")).toBeVisible({ timeout: 30_000 });
    await expect(chat.box).toHaveText(typed);
    await chat.send.click();
    await expect.poll(async () => (await chat.personMessages()).filter((body) => body.includes(typed)), { timeout: 30_000 }).toEqual([typed]);
  } finally {
    release();
    await f.restore();
  }
});

test("words sent before the runs are read go out alone, and a stopped message then comes back to the empty box", async ({ page, request }) => {
  const f = await setup(request);
  let release = () => {};
  try {
    const stopped = "Words the person stopped", typed = "New words";
    const chat = await openWithStoppedMessage(page, request, f, stopped);
    release = chat.release;
    await chat.box.click();
    await page.keyboard.type(typed);
    await chat.send.click();
    await expect.poll(async () => (await chat.personMessages()).filter((body) => body.includes(typed)), { timeout: 30_000 }).toEqual([typed]);
    release();
    await expect(chat.box).toHaveText(stopped, { timeout: 30_000 });
    expect((await chat.personMessages()).filter((body) => body.includes(typed))).toEqual([typed]);
  } finally {
    release();
    await f.restore();
  }
});

test("a stopped message comes back to a message box that nobody has typed in", async ({ page, request }) => {
  const f = await setup(request);
  let release = () => {};
  try {
    const stopped = "Words the person stopped";
    const chat = await openWithStoppedMessage(page, request, f, stopped);
    release = chat.release;
    await expect(chat.box).toHaveText("");
    release();
    await expect(chat.box).toHaveText(stopped, { timeout: 30_000 });
    await expect(chat.send).toBeEnabled();
  } finally {
    release();
    await f.restore();
  }
});
