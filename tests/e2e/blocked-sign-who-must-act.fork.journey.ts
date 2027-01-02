import { execFileSync } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test, type APIRequestContext, type Locator, type Page, type TestInfo, type WebSocket } from "@playwright/test";
import { json } from "./agent-chat.shared";

// A blocked sign is red only when somebody must act, and the server says who, once. Each case below is one task;
// the project list, the board, the task page and the sidebar's Recents must all draw the same sign for it, the sign
// must change without a reload, and every feed that carries a task's sign must send the same answer.

const RED_ANSWER = "red · Person: Answer question";
const RED_APPROVAL = "red · Person: Decide approval";
const RED_RECOVERY = "red · Person: Resolve recovery";
const BLUE = "blue · waiting";
const VIOLET = "violet · In Review";
const RUNNING = "running · In Progress";
const SEND = "Send the signed offer";
const VENUE = "Pick the venue";

const CASES = {
  "01 waits on a task that is being worked on": BLUE,
  "02 a named person owns the next step": `red · Person: ${SEND}`,
  "03 the board owns it and nothing else is open": `red · Person: ${VENUE}`,
  "04 the board owns it but a blocking task is open": BLUE,
  "04b the board owns it but a run is queued": BLUE,
  "05 an open recovery that the board owns": RED_RECOVERY,
  "05b a wait for a computer that Paperclip stopped": RED_RECOVERY,
  "06 a provider limit whose work has resumed": BLUE,
  "06b a wait for a computer that Paperclip still retries": BLUE,
  "07 blocked with an open question": RED_ANSWER,
  "08 in review with an open question": RED_ANSWER,
  "08b shown in review for its open question": RED_ANSWER,
  "09 in review with a card only a person may answer": RED_APPROVAL,
  "09b in review with a pending approval": RED_APPROVAL,
  "09c a review only a person may decide, on a card anyone may answer": RED_APPROVAL,
  "09d in review with a card that an agent may answer too": VIOLET,
  "09e a review only a person may decide, with an open checkbox card": RED_APPROVAL,
  "10a in review, the question was answered": VIOLET,
  "10b in review, the question was withdrawn": VIOLET,
  "10c in review, the question was dismissed": VIOLET,
  "11 in review with nothing open": VIOLET,
  "12 in review, assigned to a person": RED_APPROVAL,
  "13 a run is working and a question is open": RUNNING,
} as const;
type CaseName = keyof typeof CASES;
type Task = { id: string; identifier: string; title: CaseName };
type Signs = Partial<Record<CaseName, string>>;

const QUESTION = {
  kind: "ask_user_questions",
  continuationPolicy: "none",
  payload: {
    version: 1,
    questions: [{ id: "day", prompt: "Which day?", selectionMode: "single", options: [{ id: "mon", label: "Monday" }, { id: "fri", label: "Friday" }] }],
  },
};

async function database() {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
  return postgres(config.database.connectionString, { max: 1 });
}

async function seed(request: APIRequestContext) {
  const company = await json(await request.post("/api/companies", { data: { name: `Signs ${Date.now()}` } }));
  const project = await json(await request.post(`/api/companies/${company.id}/projects`, { data: { name: "Spring event" } }));
  const agent = async (name: string) => json(await request.post(`/api/companies/${company.id}/agents`, {
    data: {
      name,
      adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", "setInterval(() => {}, 1000)"], graceSec: 1 },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, maxConcurrentRuns: 1 } },
    },
  }));
  const [first, second, idle] = [await agent("Worker one"), await agent("Worker two"), await agent("Resting one")];

  const create = async (title: string): Promise<Task> => json(await request.post(`/api/companies/${company.id}/issues`, {
    data: { title, status: "todo", projectId: project.id },
  }));
  const patch = async (task: { id: string }, data: object) => json(await request.fetch(`/api/issues/${task.id}`, { method: "PATCH", data }));
  const card = async (task: { id: string }, data: object) => json(await request.post(`/api/issues/${task.id}/interactions`, { data }));
  const running = async (task: { id: string }) => expect.poll(async () => {
    const runs = await json(await request.get(`/api/issues/${task.id}/live-runs`));
    return runs.map((run: { status: string }) => run.status);
  }, { timeout: 60_000 }).toContain("running");
  const tasks = {} as Record<CaseName, Task>;
  for (const title of Object.keys(CASES) as CaseName[]) tasks[title] = await create(title);
  const of = (prefix: string) => tasks[(Object.keys(CASES) as CaseName[]).find((name) => name.startsWith(`${prefix} `))!];

  // Two tasks that are being worked on by real runs.
  const worked = await create("Book the hall");
  await patch(worked, { assigneeAgentId: first.id });
  await running(worked);
  await patch(of("13"), { assigneeAgentId: second.id });
  await running(of("13"));
  const open = await create("Choose the menu");

  await patch(of("01"), { status: "blocked", blockedByIssueIds: [worked.id] });
  await patch(of("02"), { status: "blocked", unblockDescriptor: { owner: { userId: "local-board" }, action: SEND } });
  await patch(of("03"), { status: "blocked", unblockDescriptor: { owner: "board", action: VENUE } });
  await patch(of("04"), { status: "blocked", blockedByIssueIds: [open.id], unblockDescriptor: { owner: "board", action: VENUE } });
  // The first worker is busy, so this task's run waits in the queue.
  await patch(of("04b"), { assigneeAgentId: first.id });
  await patch(of("04b"), { status: "blocked", unblockDescriptor: { owner: "board", action: VENUE } });

  await card(of("07"), QUESTION);
  await patch(of("07"), { status: "blocked" });
  for (const name of ["08", "10a", "10b", "10c"]) {
    const question = await card(of(name), QUESTION);
    await patch(of(name), { status: "in_review" });
    const url = `/api/issues/${of(name).id}/interactions/${question.id}`;
    if (name === "10a") await json(await request.post(`${url}/respond`, { data: { answers: [{ questionId: "day", optionIds: ["mon"] }] } }));
    if (name === "10b") await json(await request.post(`${url}/withdraw`, { data: {} }));
    if (name === "10c") await json(await request.post(`${url}/dismiss`, { data: {} }));
  }
  await card(of("09"), { kind: "request_confirmation", continuationPolicy: "none", resolverPolicy: "human_only",
    payload: { version: 1, prompt: "Send the invitations?" } });
  await patch(of("09"), { status: "in_review" });
  await json(await request.post(`/api/companies/${company.id}/approvals`, {
    data: { type: "request_board_approval", payload: { title: "Pay the deposit" }, issueIds: [of("09b").id] },
  }));
  const open9 = { kind: "request_confirmation", continuationPolicy: "none", resolverPolicy: "anyone", payload: { version: 1, prompt: "Is this right?" } };
  const verdict = await card(of("09c"), open9);
  await patch(of("09c"), { status: "in_review", reviewPolicy: "human_only", reviewInteractionId: verdict.id });
  await card(of("09d"), open9);
  await patch(of("09d"), { status: "in_review" });
  await card(of("09e"), { kind: "request_checkbox_confirmation", continuationPolicy: "none", resolverPolicy: "anyone",
    payload: { version: 1, prompt: "Which ones?", options: [{ id: "a", label: "The first" }] } });
  await patch(of("09e"), { status: "in_review", reviewPolicy: "human_only" });
  await patch(of("12"), { assigneeUserId: "local-board", status: "in_review" });
  await patch(of("13"), { status: "in_progress" });
  await card(of("13"), QUESTION);
  await card(of("08b"), QUESTION);

  // States that no request of a person can make: a recovery that Paperclip opened, and a review with nothing left open.
  const sql = await database();
  try {
    for (const name of ["09b", "11"]) {
      await sql`update issues set status = 'in_review' where company_id = ${company.id} and id = ${of(name).id}`;
    }
    await sql`update issues set status = 'in_progress', assignee_agent_id = ${idle.id}
      where company_id = ${company.id} and id = ${of("08b").id}`;
    const recovery = async (name: string, kind: string, cause: string, evidence: object) => {
      await sql`update issues set status = 'blocked', assignee_agent_id = ${idle.id}
        where company_id = ${company.id} and id = ${of(name).id}`;
      await sql`insert into issue_recovery_actions
        (company_id, source_issue_id, kind, status, owner_type, cause, fingerprint, evidence, next_action)
        values (${company.id}, ${of(name).id}, ${kind}, 'active', 'board', ${cause}, ${randomUUID()},
          ${sql.json(evidence)}, 'Choose how this goes on.')`;
    };
    await recovery("05", "stranded_assigned_issue", "stranded_assigned_issue", {});
    await recovery("05b", "stranded_assigned_issue", "stranded_assigned_issue",
      { setupWait: { missing: "computer", since: "2026-01-01T00:00:00.000Z", personMessage: false, stoppedAt: "2026-01-02T00:00:00.000Z" } });
    const limited = randomUUID();
    await sql`insert into heartbeat_runs (id, company_id, agent_id, scope_kind, issue_id, status, error_code, context_snapshot, created_at, finished_at)
      values (${limited}, ${company.id}, ${idle.id}, 'issue', ${of("06").id}, 'failed', 'native_provider_usage_limit',
          ${sql.json({ issueId: of("06").id })}, now() - interval '120 seconds', now() - interval '120 seconds'),
        (${randomUUID()}, ${company.id}, ${idle.id}, 'issue', ${of("06").id}, 'succeeded', null,
          ${sql.json({ issueId: of("06").id })}, now() - interval '60 seconds', now() - interval '60 seconds')`;
    await recovery("06", "stranded_assigned_issue", "native_provider_usage_limit", { runId: limited });
    // The assignee's run got no computer and Paperclip's own sweep will try again. The run's end is put ahead,
    // so that the next try is not due while this journey reads the sign.
    const unstarted = randomUUID();
    await sql`insert into heartbeat_runs (id, company_id, agent_id, scope_kind, issue_id, status, error_code, result_json, context_snapshot, finished_at)
      values (${unstarted}, ${company.id}, ${idle.id}, 'issue', ${of("06b").id}, 'failed', 'setup_failed',
        ${sql.json({ executionRecovery: { kind: "bootstrap", providerWorkStarted: false } })}, ${sql.json({ issueId: of("06b").id })},
        now() + interval '1 hour')`;
    await recovery("06b", "stranded_assigned_issue", "stranded_assigned_issue",
      { latestRunId: unstarted, setupWait: { missing: "computer", since: new Date().toISOString(), personMessage: false } });
  } finally {
    await sql.end();
  }
  return { company, project, tasks, of, patch, card, worked };
}

const SIGN = 'svg[role="img"][style*="--status-task-icon-"]';
const COLOURS: Record<string, string> = { blocked: "red", in_queue: "blue", in_review: "violet", in_progress: "running" };

const drawn = (node: Element) => ({
  colour: /--status-task-icon-([a-z_]+)/.exec(node.getAttribute("style") ?? "")?.[1] ?? "",
  label: node.getAttribute("aria-label") ?? "",
});

/** What the person sees: the glyph's colour and the words it carries. */
function words(seen: { colour: string; label: string }): string {
  const colour = COLOURS[seen.colour] ?? seen.colour;
  return `${colour} · ${colour === "blue" && seen.label.startsWith("Blocked · ") ? "waiting" : seen.label}`;
}

async function sign(glyph: Locator): Promise<string> {
  return words(await glyph.first().evaluate(drawn, undefined, { timeout: 15_000 }));
}

/** The sign in the row of one task: the nearest box around the task's link that holds a sign. */
function rowSign(scope: Locator, task: Task): Locator {
  return scope.locator(`a[href$="/issues/${task.identifier}"]`).first()
    .locator(`xpath=ancestor-or-self::*[.//*[local-name()="svg" and @role="img" and contains(@style, "--status-task-icon-")]][1]`)
    .locator(SIGN);
}

async function readRows(scope: Locator, tasks: Record<CaseName, Task>): Promise<Signs> {
  const signs: Signs = {};
  for (const task of Object.values(tasks)) signs[task.title] = await sign(rowSign(scope, task)).catch(() => "no sign");
  return signs;
}

/** Every sign the task page draws for its own task (top bar and task header) must agree. */
async function pageSign(page: Page): Promise<string> {
  const own = page.locator(["h1", "header", "[data-slot=\"breadcrumb\"]", "[data-pinned-thread-header]"].map((box) => `${box} ${SIGN}`).join(", "));
  await own.first().waitFor({ state: "attached", timeout: 60_000 });
  // One read of all of them: the header may redraw between two reads.
  const signs = await own.evaluateAll((nodes) => nodes.map((node) => ({
    colour: /--status-task-icon-([a-z_]+)/.exec(node.getAttribute("style") ?? "")?.[1] ?? "",
    label: node.getAttribute("aria-label") ?? "",
  })));
  return [...new Set(signs.map(words))].join(" AND ");
}
const main = (page: Page) => page.locator("#main-content");
const recents = (page: Page) => page.locator("nav").filter({ has: page.getByText("Recents", { exact: true }) }).last();

async function openProperties(page: Page) {
  await page.getByRole("button", { name: /show properties|^properties$/i }).first().click();
  // The side panel may first ask which view to show.
  const choice = page.getByRole("option", { name: "Properties" });
  const rows = page.locator("[data-property-row]").first();
  await expect(choice.or(rows).first()).toBeVisible({ timeout: 30_000 });
  if (await choice.isVisible()) await choice.click();
  await expect(rows).toBeVisible({ timeout: 30_000 });
}

async function openRecents(page: Page, phone: boolean) {
  if (phone) await page.getByRole("button", { name: /open sidebar/i }).first().click();
  await expect(page.getByText("Recents", { exact: true }).first()).toBeVisible({ timeout: 30_000 });
}

/** Opens a page and waits for its live connection: an event sent before that is never replayed. */
async function openLive(page: Page, url: string) {
  const subscribed = page.waitForEvent("websocket", { predicate: (socket) => socket.url().endsWith("/events/ws"), timeout: 60_000 })
    .then(async (socket) => {
      await socket.waitForEvent("framereceived", { predicate: (frame) => String(frame.payload).includes("live.subscribed"), timeout: 60_000 });
      return socket;
    });
  await page.goto(url);
  return subscribed;
}

async function picture(page: Page, info: TestInfo, name: string) {
  await page.screenshot({ path: info.outputPath(`${name}.png`), animations: "disabled" });
}

for (const [device, viewport] of [["desktop", { width: 1440, height: 1500 }], ["phone", { width: 393, height: 1900 }]] as const) {
  test(`red means somebody must act, on every screen (${device})`, async ({ page, request }, info) => {
    test.setTimeout(900_000);
    const phone = device === "phone";
    await page.setViewportSize(viewport);
    const { company, project, tasks, of, patch, card, worked } = await seed(request);
    const all = Object.values(tasks);
    const prefix = company.issuePrefix;
    const seen: Record<string, Signs> = { "task page": {}, recents: {}, "project list": {}, board: {} };

    for (const task of all) {
      await page.goto(`/${prefix}/issues/${task.identifier}`);
      await expect(page.getByText(task.title).first()).toBeVisible({ timeout: 60_000 });
      // The visit puts the task in Recents: wait until the server holds it before leaving the page.
      await expect.poll(async () => (await json(await request.get(`/api/companies/${company.id}/recent-tasks/me`)))
        .entries.map((entry: { issueId: string }) => entry.issueId), { timeout: 60_000 }).toContain(task.id);
      seen["task page"]![task.title] = await pageSign(page).catch(() => "no sign");
      if (/^(02|08|09|05) /.test(task.title)) await picture(page, info, `${device}-page-${task.title.slice(0, 2)}`);
    }

    await page.goto(`/${prefix}/projects/${project.urlKey}/issues`);
    await expect(main(page).getByText(of("13").title).first()).toBeVisible({ timeout: 60_000 });
    seen["project list"] = await readRows(main(page), tasks);
    await picture(page, info, `${device}-list`);
    await openRecents(page, phone);
    for (const task of all) await expect.soft(recents(page).locator(`a[href$="/issues/${task.identifier}"]`).first()).toBeAttached();
    seen.recents = await readRows(recents(page), tasks);
    await picture(page, info, `${device}-recents`);
    if (phone) await page.keyboard.press("Escape");
    await page.goto(`/${prefix}/projects/${project.urlKey}/issues`);
    await page.getByRole("button", { name: "Board view" }).first().click();
    await expect(main(page).getByText(of("13").title).first()).toBeVisible({ timeout: 60_000 });
    // A column shows ten cards first: open the whole review column.
    const more = main(page).getByRole("button", { name: /show \d+ more/i }).first();
    if (await more.isVisible()) await more.click();
    seen.board = await readRows(main(page), tasks);
    await picture(page, info, `${device}-board`);
    for (const column of ["07", "08", "09", "11", "12"]) {
      await main(page).locator(`a[href$="/issues/${of(column).identifier}"]`).first().scrollIntoViewIfNeeded();
    }
    await picture(page, info, `${device}-board-review`);

    // Every feed that carries a task's sign sends the server's one answer.
    const feeds: Record<string, Record<string, string>> = {};
    const answer = (row: Record<string, any> | undefined) => !row ? "no row"
      : !("actionRequired" in row) ? "field left out" : row.actionRequired?.action ?? "null";
    const api = async (url: string) => json(await request.get(url));
    const list = `/api/companies/${company.id}/issues?projectId=${project.id}&limit=200`;
    const byId = (rows: any[]) => new Map(rows.map((row) => [row.id, row]));
    const collections: Record<string, Map<string, any>> = {
      "list (full)": byId(await api(list)),
      "list index": byId(await api(`${list}&view=index`)),
      "list rows": byId(await api(`${list}&view=rows`)),
      "list compact": byId(await api(`${list}&view=compact`)),
      summaries: byId(await api(`/api/companies/${company.id}/issues/summaries?ids=${all.map((task) => task.id).join(",")}`)),
      search: byId((await api(`/api/companies/${company.id}/search?q=${encodeURIComponent("Signs")}&limit=50`)).results
        .flatMap((result: any) => result.issue ? [result.issue] : [])),
    };
    for (const word of ["review", "board", "question", "waits", "recovery", "computer", "provider", "run", "person"]) {
      for (const result of (await api(`/api/companies/${company.id}/search?q=${word}&limit=50`)).results) {
        if (result.issue) collections.search!.set(result.issue.id, result.issue);
      }
    }
    // A task that waits on all of them: the pills of its blockers read the same answer.
    const follower = await json(await request.post(`/api/companies/${company.id}/issues`,
      { data: { title: "Hold the event", status: "todo", blockedByIssueIds: all.map((task) => task.id) } }));
    collections["blocker pills"] = byId((await api(`/api/issues/${follower.id}`)).blockedBy);
    for (const task of all) {
      feeds[task.title] = { "task read": answer(await api(`/api/issues/${task.id}`)) };
      for (const [name, rows] of Object.entries(collections)) feeds[task.title]![name] = answer(rows.get(task.id));
      feeds[task.title]!["answer to a write"] = answer(await patch(task, { title: task.title }));
      // What a hard load of the task's address reads first: alone, and in a batch.
      feeds[task.title]!["first read"] = answer((await api(`/api/issues/${task.identifier}/chat-bootstrap`)).issue);
      feeds[task.title]!["first reads"] = answer((await api(`/api/companies/${company.id}/issues/chat-bootstrap?ids=${task.id}`)).items[0]?.issue);
    }
    // The blocked list and the Inbox cards hold only some of the tasks; each one they hold carries the answer.
    const partial = {
      "blocked list": byId(await api(`/api/companies/${company.id}/issues?attention=blocked`)),
      "inbox cards": byId((await api(`/api/companies/${company.id}/attention`)).items
        .flatMap((item: any) => [item.subject, item.relatedIssue]).filter((subject: any) => subject?.kind === "issue")),
    };
    for (const [name, rows] of Object.entries(partial)) {
      expect.soft(all.filter((task) => rows.has(task.id)).length, `${name} holds some of the tasks`).toBeGreaterThan(0);
      for (const task of all) if (rows.has(task.id)) feeds[task.title]![name] = answer(rows.get(task.id));
    }

    const expected: Signs = CASES;
    fs.writeFileSync(info.outputPath(`${device}-signs.json`), JSON.stringify({ expected, seen, feeds }, null, 2));
    for (const [screen, signs] of Object.entries(seen)) expect.soft(signs, `${screen}, ${device}`).toEqual(expected);
    for (const task of all) {
      const words = CASES[task.title].startsWith("red · Person: ") ? CASES[task.title].slice("red · Person: ".length) : "null";
      // A running run keeps its own sign; the server still says who the question waits for.
      const server = task.title.startsWith("13 ") ? "Answer question" : words;
      expect.soft(feeds[task.title], `feeds of ${task.title}`)
        .toEqual(Object.fromEntries(Object.keys(feeds[task.title]!).map((name) => [name, server])));
    }

    // The sign follows a question that is asked, answered or withdrawn, without a reload.
    const live = [of("08"), of("11")];
    const changes: Record<string, string[]> = {};
    await openLive(page, `/${prefix}/projects/${project.urlKey}/issues`);
    await page.getByRole("button", { name: "List view" }).first().click();
    await page.evaluate(() => { (window as any).__notReloaded = true; });
    const listShows = (task: Task, value: string) => expect.soft.poll(() => sign(rowSign(main(page), task)),
      { message: `project list: ${task.title}`, timeout: 30_000 }).toBe(value);
    await expect(main(page).getByText(of("08").title).first()).toBeVisible({ timeout: 60_000 });
    const [pending] = (await api(`/api/issues/${of("08").id}/interactions`)).filter((row: any) => row.status === "pending");
    await json(await request.post(`/api/issues/${of("08").id}/interactions/${pending.id}/respond`,
      { data: { answers: [{ questionId: "day", optionIds: ["fri"] }] } }));
    await listShows(of("08"), VIOLET);
    const asked = await card(of("11"), QUESTION);
    await listShows(of("11"), RED_ANSWER);
    if (!phone) {
      await expect.soft.poll(() => sign(rowSign(recents(page), of("11"))), { message: "recents after the question", timeout: 20_000 }).toBe(RED_ANSWER);
      await expect.soft.poll(() => sign(rowSign(recents(page), of("08"))), { message: "recents after the answer", timeout: 20_000 }).toBe(VIOLET);
    }
    await picture(page, info, `${device}-live-list`);
    await json(await request.post(`/api/issues/${of("11").id}/interactions/${asked.id}/withdraw`, { data: {} }));
    await listShows(of("11"), VIOLET);
    expect(await page.evaluate(() => (window as any).__notReloaded), "the list was not reloaded").toBe(true);

    await openLive(page, `/${prefix}/issues/${of("10b").identifier}`);
    await expect.soft.poll(() => pageSign(page), { timeout: 20_000 }).toBe(VIOLET);
    await page.evaluate(() => { (window as any).__notReloaded = true; });
    const again = await card(of("10b"), QUESTION);
    await expect.soft.poll(() => pageSign(page), { message: "task page after the question", timeout: 20_000 }).toBe(RED_ANSWER);
    await json(await request.post(`/api/issues/${of("10b").id}/interactions/${again.id}/withdraw`, { data: {} }));
    await expect.soft.poll(() => pageSign(page), { message: "task page after the withdrawal", timeout: 20_000 }).toBe(VIOLET);
    expect(await page.evaluate(() => (window as any).__notReloaded), "the page was not reloaded").toBe(true);

    // Another task's page draws this task too (a blocker), and so does a search result. Both follow a question.
    const waiter = await json(await request.post(`/api/companies/${company.id}/issues`,
      { data: { title: "Print the programme", status: "todo" } }));
    await patch(waiter, { status: "blocked", blockedByIssueIds: [of("11").id] });
    const elsewhere = [
      ["a blocker on another task's page", `/${prefix}/issues/${waiter.identifier}`],
      ["a search result", `/${prefix}/search?q=${encodeURIComponent("nothing open")}`],
    ] as const;
    for (const [where, url] of elsewhere) {
      await openLive(page, url);
      const onTaskPage = where.startsWith("a blocker");
      if (onTaskPage) await openProperties(page);
      // The blocker's pill in the properties, or the search result's own row.
      const drawnIn = onTaskPage ? page.locator("[data-property-row]") : main(page);
      const shows = (value: string, when: string) => expect.soft.poll(() => sign(rowSign(drawnIn, of("11"))).catch(() => "no sign"),
        { message: `${where}, ${when}`, timeout: 30_000 }).toBe(value);
      await shows(VIOLET, "before the question");
      await page.evaluate(() => { (window as any).__notReloaded = true; });
      const question = await card(of("11"), QUESTION);
      await shows(RED_ANSWER, "after the question");
      await picture(page, info, `${device}-live-${where.startsWith("a search") ? "search" : "blocker"}`);
      await json(await request.post(`/api/issues/${of("11").id}/interactions/${question.id}/withdraw`, { data: {} }));
      await shows(VIOLET, "after the withdrawal");
      expect(await page.evaluate(() => (window as any).__notReloaded), `${where} was not reloaded`).toBe(true);
    }

    // End the runs that this journey started, the queued one first.
    for (const task of [of("04b"), worked, of("13")]) await patch(task, { status: "cancelled" });
  });
}

// Cases that a card, its agent and a dependency that still saves its files decide. Each is one task in a second
// company, made through the person's and the agents' own requests; only the recovery is written into the database.
const NEXT = {
  "14 blocked, another agent was refused its question": RED_ANSWER,
  "15 blocked, a question to an agent that cannot run": RED_ANSWER,
  "16 blocked, a question its agent can still answer": BLUE,
  "17 in review, a question its agent can still answer": VIOLET,
  "18 the board owns it and its done blocker still saves": BLUE,
  "19 in review, a question that a plain comment ends": RED_ANSWER,
  "20 in review, a card only a person may decide, to an agent": RED_APPROVAL,
  "21 the board owns it and a question is open": RED_ANSWER,
  "22 in review, the newer of two same asks was answered": VIOLET,
  "23 a recovery behind a card its agent can answer": RED_RECOVERY,
} as const;
type NextName = keyof typeof NEXT;
const SAVED_SIGN = `red · Person: ${VENUE}`;

async function seedNext(request: APIRequestContext, dir: string) {
  const company = await json(await request.post("/api/companies", { data: { name: `Cards ${Date.now()}` } }));
  const release = path.join(dir, "let-the-run-end");
  const repo = path.join(dir, "repo");
  fs.mkdirSync(repo, { recursive: true });
  const git = (...args: string[]) => execFileSync("git", ["-C", repo, ...args], { stdio: "pipe" });
  git("init", "-b", "main");
  fs.writeFileSync(path.join(repo, "plan.md"), "Spring event\n");
  git("add", "plan.md");
  git("-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-m", "Plan");
  await json(await request.patch("/api/instance/settings/experimental", { data: { enableIsolatedWorkspaces: true } }));
  const project = await json(await request.post(`/api/companies/${company.id}/projects`, { data: {
    name: "Autumn event",
    executionWorkspacePolicy: { enabled: true, defaultMode: "isolated_workspace", workspaceStrategy: { type: "git_worktree" } },
    workspace: { name: "plans", cwd: repo, isPrimary: true },
  } }));
  const agent = async (name: string, script: string, wakeOnDemand: boolean) =>
    json(await request.post(`/api/companies/${company.id}/agents`, { data: {
      name,
      adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", script], graceSec: 1 },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand, maxConcurrentRuns: 1 } },
    } }));
  const stays = "setInterval(() => {}, 1000)";
  // Paperclip never starts a run for these two, so a card that waits for one of them stays with it.
  const quiet = await agent("Quiet one", "", false);
  const owner = await agent("Owner of the work", "", false);
  // Paperclip does start this one, and refuses it a card on a task that another agent holds.
  const helper = await agent("Helper", "", true);
  // This one is asked while it can run and is paused afterwards. No run is ever started for it, so nothing refuses it.
  const paused = await agent("Paused one", "", false);
  const asker = [await agent("First asker", stays, true), await agent("Second asker", stays, true)];
  const saver = await agent("Saving one",
    `const fs = require("node:fs"); setInterval(() => { if (fs.existsSync(${JSON.stringify(release)})) process.exit(0); }, 200)`, true);

  const create = async (title: string, data: object = {}) => json(await request.post(`/api/companies/${company.id}/issues`,
    { data: { title, status: "todo", projectId: project.id, ...data } }));
  const patch = async (task: { id: string }, data: object) => json(await request.fetch(`/api/issues/${task.id}`, { method: "PATCH", data }));
  const card = async (task: { id: string }, data: object, headers?: Record<string, string>) =>
    json(await request.post(`/api/issues/${task.id}/interactions`, { data, headers }));
  const liveRun = async (task: { id: string }) => {
    let id = "";
    await expect.poll(async () => {
      const runs = await json(await request.get(`/api/issues/${task.id}/live-runs`));
      id = runs.find((run: { status: string }) => run.status === "running")?.id ?? "";
      return id;
    }, { timeout: 90_000 }).not.toBe("");
    return id;
  };
  /** The headers of an agent's own request: its key and the run that it is working in. */
  const as = async (who: { id: string }) => {
    // A title of its own: a second task with the same title is answered with the first, and giving that one away stops its run.
    const work = await create(`An asker's own task (${who.id})`, { projectId: null });
    await patch(work, { assigneeAgentId: who.id });
    const run = await liveRun(work);
    const key = await json(await request.post(`/api/agents/${who.id}/keys`, { data: { name: "journey" } }));
    return { headers: { Authorization: `Bearer ${key.token}`, "x-paperclip-run-id": run }, work, run };
  };
  const ask = (addresseeAgentId: string) => ({ ...QUESTION, addresseeAgentId });
  const confirm = { kind: "request_confirmation", continuationPolicy: "none", resolverPolicy: "human_only",
    payload: { version: 1, prompt: "Publish the programme?" } };

  const tasks = {} as Record<NextName, Task>;
  for (const title of Object.keys(NEXT) as NextName[]) tasks[title] = await create(title);
  const of = (prefix: string) => tasks[(Object.keys(NEXT) as NextName[]).find((name) => name.startsWith(`${prefix} `))!];

  await patch(of("14"), { assigneeAgentId: owner.id });
  const refused = await card(of("14"), ask(helper.id));
  await patch(of("14"), { status: "blocked" });
  await expect.poll(async () => (await json(await request.get(`/api/companies/${company.id}/heartbeat-runs?agentId=${helper.id}`)))
    .map((run: { status: string; errorCode: string | null }) => `${run.status} ${run.errorCode}`), { timeout: 90_000 })
    .toContain("cancelled interaction_addressee_cannot_run");

  await patch(of("15"), { assigneeAgentId: owner.id });
  await card(of("15"), ask(paused.id));
  await patch(of("15"), { status: "blocked" });
  await json(await request.post(`/api/agents/${paused.id}/pause`, { data: {} }));
  await patch(of("16"), { assigneeAgentId: quiet.id });
  await card(of("16"), ask(quiet.id));
  await patch(of("16"), { status: "blocked" });
  await patch(of("17"), { assigneeAgentId: quiet.id, status: "in_review" });
  await card(of("17"), ask(quiet.id));

  // The blocker's run holds its workspace until the release file exists; the blocker is marked done while it holds.
  const blocker = await create("Draw the floor plan");
  await patch(blocker, { assigneeAgentId: saver.id });
  const savingRun = await liveRun(blocker);
  await expect.poll(async () => (await json(await request.get(`/api/heartbeat-runs/${savingRun}/workspace-operations`)))
    .map((operation: { phase: string }) => operation.phase), { timeout: 90_000 }).toContain("worktree_prepare");
  await patch(of("18"), { status: "blocked", blockedByIssueIds: [blocker.id], unblockDescriptor: { owner: "board", action: VENUE } });
  const saverKey = await json(await request.post(`/api/agents/${saver.id}/keys`, { data: { name: "journey" } }));
  await json(await request.fetch(`/api/issues/${blocker.id}`, { method: "PATCH", data: { status: "done" },
    headers: { Authorization: `Bearer ${saverKey.token}`, "x-paperclip-run-id": savingRun } }));

  // A comment ends only a question that says so; any other stays in the Inbox until it is settled.
  await card(of("19"), { ...QUESTION, payload: { ...QUESTION.payload, supersedeOnUserComment: true } });
  await patch(of("19"), { status: "in_review" });
  await card(of("20"), { ...confirm, payload: { version: 1, prompt: "Send the invitations?" }, addresseeAgentId: quiet.id });
  await patch(of("20"), { status: "in_review" });
  await patch(of("21"), { status: "blocked", unblockDescriptor: { owner: "board", action: VENUE } });
  await card(of("21"), QUESTION);

  const [one, two] = [await as(asker[0]), await as(asker[1])];
  const older = await card(of("22"), confirm, one.headers);
  const newer = await card(of("22"), confirm, two.headers);
  await patch(of("22"), { status: "in_review" });
  await json(await request.post(`/api/issues/${of("22").id}/interactions/${newer.id}/accept`, { data: {} }));
  const asks = await json(await request.get(`/api/issues/${of("22").id}/interactions`));
  expect(asks.find((row: any) => row.id === older.id)?.status, "the older ask is still open").toBe("pending");

  await patch(of("23"), { assigneeAgentId: quiet.id });
  await card(of("23"), ask(quiet.id));
  await patch(of("23"), { status: "blocked" });
  // No request of a person makes a recovery: Paperclip opens it. It is written in as in the cases above.
  const sql = await database();
  try {
    await sql`insert into issue_recovery_actions
      (company_id, source_issue_id, kind, status, owner_type, cause, fingerprint, evidence, next_action)
      values (${company.id}, ${of("23").id}, 'stranded_assigned_issue', 'active', 'board', 'stranded_assigned_issue',
        ${randomUUID()}, ${sql.json({})}, 'Choose how this goes on.')`;
  } finally {
    await sql.end();
  }
  const state = {
    refusedCard: refused.id,
    olderAsk: (await json(await request.get(`/api/issues/${of("22").id}/interactions`))).map((row: any) => `${row.status}`),
    blockerWhileSaving: {
      status: (await json(await request.get(`/api/issues/${blocker.id}`))).status,
      run: (await json(await request.get(`/api/heartbeat-runs/${savingRun}`))).status,
      operations: (await json(await request.get(`/api/heartbeat-runs/${savingRun}/workspace-operations`)))
        .map((operation: any) => `${operation.phase} ${operation.status}`),
    },
  };
  const finish = async () => {
    fs.writeFileSync(release, "");
    await expect.poll(async () => (await json(await request.get(`/api/heartbeat-runs/${savingRun}/workspace-operations`)))
      .map((operation: any) => `${operation.phase} ${operation.status}`), { timeout: 90_000 }).toContain("workspace_finalize succeeded");
  };
  return { company, project, tasks, of, patch, card, create, state, finish, askers: [one, two] };
}

// The cases below switch isolated workspaces on for the whole instance. However a test ends, also halfway, the
// setting goes off again, so that the journeys after this file start as they would have.
test.afterEach(async ({ request }) => {
  await json(await request.patch("/api/instance/settings/experimental", { data: { enableIsolatedWorkspaces: false } }));
});

for (const [device, viewport] of [["desktop", { width: 1440, height: 1500 }], ["phone", { width: 393, height: 1900 }]] as const) {
  test(`cards, their agents and a blocker that still saves decide who must act (${device})`, async ({ page, context, request }, info) => {
    test.setTimeout(900_000);
    const phone = device === "phone";
    await page.setViewportSize(viewport);
    const { company, project, tasks, of, patch, create, state, finish, askers } = await seedNext(request, info.outputDir);
    const all = Object.values(tasks);
    const prefix = company.issuePrefix;
    const seen: Record<string, Partial<Record<NextName, string>>> = { "task page": {}, recents: {}, "project list": {}, board: {} };

    for (const task of all) {
      await page.goto(`/${prefix}/issues/${task.identifier}`);
      await expect(page.getByText(task.title).first()).toBeVisible({ timeout: 60_000 });
      await expect.poll(async () => (await json(await request.get(`/api/companies/${company.id}/recent-tasks/me`)))
        .entries.map((entry: { issueId: string }) => entry.issueId), { timeout: 60_000 }).toContain(task.id);
      seen["task page"]![task.title as NextName] = await pageSign(page).catch(() => "no sign");
      await picture(page, info, `${device}-next-page-${task.title.slice(0, 2)}`);
    }
    const rows = async (scope: Locator) => {
      const signs: Partial<Record<NextName, string>> = {};
      for (const task of all) signs[task.title as NextName] = await sign(rowSign(scope, task)).catch(() => "no sign");
      return signs;
    };
    await page.goto(`/${prefix}/projects/${project.urlKey}/issues`);
    await page.getByRole("button", { name: "List view" }).first().click();
    await expect(main(page).getByText(of("23").title).first()).toBeVisible({ timeout: 60_000 });
    seen["project list"] = await rows(main(page));
    await picture(page, info, `${device}-next-list`);
    await openRecents(page, phone);
    seen.recents = await rows(recents(page));
    await picture(page, info, `${device}-next-recents`);
    if (phone) await page.keyboard.press("Escape");
    await page.goto(`/${prefix}/projects/${project.urlKey}/issues`);
    await page.getByRole("button", { name: "Board view" }).first().click();
    await expect(main(page).getByText(of("23").title).first()).toBeVisible({ timeout: 60_000 });
    const more = main(page).getByRole("button", { name: /show \d+ more/i });
    while (await more.first().isVisible()) await more.first().click();
    seen.board = await rows(main(page));
    await picture(page, info, `${device}-next-board`);

    const api = async (url: string) => json(await request.get(url));
    const answer = (row: Record<string, any> | undefined) => !row ? "no row"
      : !("actionRequired" in row) ? "field left out" : row.actionRequired?.action ?? "null";
    const byId = (list: any[]) => new Map(list.map((row) => [row.id, row]));
    const readFeeds = async () => {
      const list = `/api/companies/${company.id}/issues?projectId=${project.id}&limit=200`;
      const follower = await create("Hold the fair", { projectId: null, blockedByIssueIds: all.map((task) => task.id) });
      const collections: Record<string, Map<string, any>> = {
        "list (full)": byId(await api(list)),
        "list index": byId(await api(`${list}&view=index`)),
        summaries: byId(await api(`/api/companies/${company.id}/issues/summaries?ids=${all.map((task) => task.id).join(",")}`)),
        search: byId((await api(`/api/companies/${company.id}/search?q=${encodeURIComponent("review")}&limit=50`)).results
          .flatMap((result: any) => result.issue ? [result.issue] : [])),
        "blocker pills": byId((await api(`/api/issues/${follower.id}`)).blockedBy),
      };
      for (const word of ["blocked", "board", "recovery"]) {
        for (const result of (await api(`/api/companies/${company.id}/search?q=${word}&limit=50`)).results) {
          if (result.issue) collections.search!.set(result.issue.id, result.issue);
        }
      }
      const feeds: Record<string, Record<string, string>> = {};
      for (const task of all) {
        feeds[task.title] = { "task read": answer(await api(`/api/issues/${task.id}`)) };
        for (const [name, found] of Object.entries(collections)) feeds[task.title]![name] = answer(found.get(task.id));
      }
      await patch(follower, { blockedByIssueIds: [], status: "cancelled" });
      return feeds;
    };
    const wanted = (value: string) => value.startsWith("red · Person: ") ? value.slice("red · Person: ".length) : "null";
    const feeds = await readFeeds();
    fs.writeFileSync(info.outputPath(`${device}-next-signs.json`), JSON.stringify({ expected: NEXT, state, seen, feeds }, null, 2));
    for (const [screen, signs] of Object.entries(seen)) expect.soft(signs, `${screen}, ${device}`).toEqual(NEXT);
    for (const task of all) {
      expect.soft(feeds[task.title], `feeds of ${task.title}`).toEqual(Object.fromEntries(
        Object.keys(feeds[task.title]!).map((name) => [name, wanted(NEXT[task.title as NextName])])));
    }

    // A person's plain comment ends the open question: Search and another task's "Blocked by" follow without a reload.
    const waiter = await create("Print the badges", { projectId: null });
    await patch(waiter, { status: "blocked", blockedByIssueIds: [of("19").id] });
    const search = await context.newPage();
    await search.setViewportSize(viewport);
    await openLive(search, `/${prefix}/search?q=${encodeURIComponent("plain comment ends")}`);
    await openLive(page, `/${prefix}/issues/${waiter.identifier}`);
    await openProperties(page);
    const inSearch = () => sign(rowSign(main(search), of("19"))).catch(() => "no sign");
    const inBlockedBy = () => sign(rowSign(page.locator("[data-property-row]"), of("19"))).catch(() => "no sign");
    const live: Record<string, string> = {};
    await expect.soft.poll(inSearch, { message: "search before the comment", timeout: 30_000 }).toBe(RED_ANSWER);
    await expect.soft.poll(inBlockedBy, { message: "blocked by before the comment", timeout: 30_000 }).toBe(RED_ANSWER);
    live["search before"] = await inSearch();
    live["blocked by before"] = await inBlockedBy();
    await picture(search, info, `${device}-next-search-before`);
    await picture(page, info, `${device}-next-blocked-by-before`);
    await search.evaluate(() => { (window as any).__notReloaded = true; });
    await page.evaluate(() => { (window as any).__notReloaded = true; });
    await json(await request.post(`/api/issues/${of("19").id}/comments`, { data: { body: "Let me think about this first." } }));
    await expect.soft.poll(inSearch, { message: "search after the comment", timeout: 30_000 }).toBe(VIOLET);
    await expect.soft.poll(inBlockedBy, { message: "blocked by after the comment", timeout: 30_000 }).toBe(VIOLET);
    live["search after"] = await inSearch();
    live["blocked by after"] = await inBlockedBy();
    live["task read after"] = answer(await api(`/api/issues/${of("19").id}`));
    await picture(search, info, `${device}-next-search-after`);
    await picture(page, info, `${device}-next-blocked-by-after`);
    expect(await search.evaluate(() => (window as any).__notReloaded), "search was not reloaded").toBe(true);
    expect(await page.evaluate(() => (window as any).__notReloaded), "the task page was not reloaded").toBe(true);
    await search.close();

    // The blocker's run ends and its files are saved: now the board's own step is the next one.
    await finish();
    live["18 task read, saved"] = answer(await api(`/api/issues/${of("18").id}`));
    await page.goto(`/${prefix}/issues/${of("18").identifier}`);
    await expect.soft.poll(() => pageSign(page), { message: "task page after the save", timeout: 30_000 }).toBe(SAVED_SIGN);
    live["18 task page, saved"] = await pageSign(page);
    await picture(page, info, `${device}-next-saved-page`);
    await page.goto(`/${prefix}/projects/${project.urlKey}/issues`);
    await page.getByRole("button", { name: "List view" }).first().click();
    await expect.soft.poll(() => sign(rowSign(main(page), of("18"))), { message: "project list after the save", timeout: 30_000 })
      .toBe(SAVED_SIGN);
    live["18 project list, saved"] = await sign(rowSign(main(page), of("18")));
    await picture(page, info, `${device}-next-saved-list`);
    fs.writeFileSync(info.outputPath(`${device}-next-live.json`), JSON.stringify(live, null, 2));

    for (const each of askers) await patch(each.work, { status: "cancelled" });
  });
}

/**
 * A second person of the company, with a key of their own. No request on this server can make one, so the person,
 * their membership and the key are written into the database; what they then do is their own request.
 */
async function secondPerson(companyId: string) {
  const id = `ben-${companyId}`;
  const token = `pcp_board_${randomBytes(24).toString("hex")}`;
  const sql = await database();
  try {
    await sql`insert into "user" (id, name, email, email_verified, created_at, updated_at)
      values (${id}, 'Ben', ${`${id}@example.test`}, true, now(), now())`;
    await sql`insert into company_memberships (company_id, principal_type, principal_id, status, membership_role)
      values (${companyId}, 'user', ${id}, 'active', 'owner')`;
    await sql`insert into board_api_keys (user_id, name, key_hash)
      values (${id}, 'journey', ${createHash("sha256").update(token).digest("hex")})`;
  } finally {
    await sql.end();
  }
  return { id, headers: { Authorization: `Bearer ${token}` } };
}

// A question that names a person waits for that person, whatever somebody else writes. For every other question the
// sign asks the Inbox's own rule, so the two are compared with each other and no colour is written down for them.
for (const [device, viewport] of [["desktop", { width: 1440, height: 1500 }], ["phone", { width: 393, height: 1900 }]] as const) {
  test(`a comment on a question: the sign says what the Inbox shows (${device})`, async ({ page, request }, info) => {
    test.setTimeout(600_000);
    const phone = device === "phone";
    await page.setViewportSize(viewport);
    const company = await json(await request.post("/api/companies", { data: { name: `Comments ${Date.now()}` } }));
    const project = await json(await request.post(`/api/companies/${company.id}/projects`, { data: { name: "Winter event" } }));
    const prefix = company.issuePrefix;
    const other = await secondPerson(company.id);
    const ask = async (title: string, question: object) => {
      const task = await json(await request.post(`/api/companies/${company.id}/issues`,
        { data: { title, status: "todo", projectId: project.id } }));
      const card = await json(await request.post(`/api/issues/${task.id}/interactions`, { data: question }));
      await json(await request.patch(`/api/issues/${task.id}`, { data: { status: "in_review" } }));
      return { task, card };
    };
    // "local-board" is the person who is signed in here; the screens and the Inbox below are theirs.
    const named = { ...QUESTION, addresseeUserId: "local-board" };
    const asked = {
      otherComments: await ask("24 asks a named person, somebody else comments", named),
      nobodyNamed: await ask("25 asks nobody by name, the person comments", QUESTION),
      namedComments: await ask("26 asks a named person, who comments", named),
      dismissed: await ask("27 a named person's question, dismissed", named),
      untouched: await ask("28 a question that nobody has touched", QUESTION),
    };
    const comment = async (issueId: string, headers?: Record<string, string>) => json(await request.post(`/api/issues/${issueId}/comments`,
      { data: { body: "Let me think about this first." }, headers }));
    expect((await comment(asked.otherComments.task.id, other.headers)).authorUserId, "the second person wrote it").toBe(other.id);
    expect((await comment(asked.nobodyNamed.task.id)).authorUserId).toBe("local-board");
    expect((await comment(asked.namedComments.task.id)).authorUserId).toBe("local-board");
    await json(await request.post(`/api/issues/${asked.dismissed.task.id}/interactions/${asked.dismissed.card.id}/dismiss`, { data: {} }));

    const api = async (url: string) => json(await request.get(url));
    const items = (await api(`/api/companies/${company.id}/attention?all=true`)).items;
    const inInbox = (card: { id: string }) => items.some((item: any) => item.sourceKind === "issue_thread_interaction" && item.subject.id === card.id);
    // The comparison below means something only if the Inbox lists cards at all; and the named person keeps theirs.
    expect(inInbox(asked.untouched.card), "the Inbox lists an open question").toBe(true);
    expect(inInbox(asked.otherComments.card), "the Inbox keeps the named person's question").toBe(true);

    const all = Object.values(asked);
    const feeds = [
      await api(`/api/companies/${company.id}/issues?projectId=${project.id}&limit=50`),
      await api(`/api/companies/${company.id}/issues/summaries?ids=${all.map(({ task }) => task.id).join(",")}`),
    ];
    const record: Record<string, unknown> = {};
    const seen: Record<string, Record<string, string>> = { "task page": {}, "project list": {}, board: {}, recents: {} };
    for (const { task } of all) {
      await page.goto(`/${prefix}/issues/${task.identifier}`);
      await expect(page.getByText(task.title).first()).toBeVisible({ timeout: 60_000 });
      await expect.poll(async () => (await api(`/api/companies/${company.id}/recent-tasks/me`))
        .entries.map((entry: { issueId: string }) => entry.issueId), { timeout: 60_000 }).toContain(task.id);
      seen["task page"]![task.title] = await pageSign(page).catch(() => "no sign");
    }
    await picture(page, info, `${device}-comment-page`);
    await page.goto(`/${prefix}/projects/${project.urlKey}/issues`);
    await page.getByRole("button", { name: "List view" }).first().click();
    await expect(main(page).getByText(asked.untouched.task.title).first()).toBeVisible({ timeout: 60_000 });
    for (const { task } of all) seen["project list"]![task.title] = await sign(rowSign(main(page), task)).catch(() => "no sign");
    await picture(page, info, `${device}-comment-list`);
    await openRecents(page, phone);
    for (const { task } of all) seen.recents![task.title] = await sign(rowSign(recents(page), task)).catch(() => "no sign");
    await picture(page, info, `${device}-comment-recents`);
    if (phone) await page.keyboard.press("Escape");
    await page.goto(`/${prefix}/projects/${project.urlKey}/issues`);
    await page.getByRole("button", { name: "Board view" }).first().click();
    await expect(main(page).getByText(asked.untouched.task.title).first()).toBeVisible({ timeout: 60_000 });
    for (const { task } of all) seen.board![task.title] = await sign(rowSign(main(page), task)).catch(() => "no sign");
    await picture(page, info, `${device}-comment-board`);

    for (const { task, card } of all) {
      const listed = inInbox(card);
      const says = [(await api(`/api/issues/${task.id}`)).actionRequired?.action ?? null,
        ...feeds.map((rows) => rows.find((row: any) => row.id === task.id).actionRequired?.action ?? null)];
      record[task.title] = { listed, says, seen: Object.fromEntries(Object.entries(seen).map(([screen, signs]) => [screen, signs[task.title]])) };
      expect.soft(says, `${task.title}: the server's answer against the Inbox`).toEqual(Array(3).fill(listed ? "Answer question" : null));
      for (const [screen, signs] of Object.entries(seen)) {
        expect.soft(signs[task.title], `${task.title}: ${screen} has drawn a sign`).not.toBe("no sign");
        expect.soft(signs[task.title] === RED_ANSWER, `${task.title}: ${screen} against the Inbox`).toBe(listed);
      }
    }
    fs.writeFileSync(info.outputPath(`${device}-comment-signs.json`), JSON.stringify(record, null, 2));
    await page.goto(`/${prefix}/decisions`);
    await expect.soft(main(page).getByText(asked.otherComments.task.title).first()).toBeVisible({ timeout: 60_000 });
    await picture(page, info, `${device}-comment-decisions`);
  });
}

// The lists, panels and pages that ask for less than a whole task, or merge one read into another, draw the same sign
// as the task's own page, and lose it without a reload when the person has answered.

const ASKS = {
  "Pick the day": RED_ANSWER,
  "Send the offer": `red · Person: ${SEND}`,
  "Pay the deposit": RED_APPROVAL,
  "Check the draft": RED_APPROVAL,
  "Print the menus": BLUE,
} as const;
type Ask = keyof typeof ASKS;
type Asked = Record<Ask, Task & { title: any }>;

// A task's sign is a glyph, or a status chip with the words in it.
const ANY_SIGN = `${SIGN}, span.status-chip`;

async function signs(scope: Locator, tasks: Asked): Promise<Record<string, string>> {
  const read: Record<string, string> = {};
  for (const [name, task] of Object.entries(tasks)) {
    const link = scope.locator(`a[href$="/issues/${task.identifier}"], a[href*="/issues/${task.identifier}?"]`).first();
    const glyph = link.locator(`xpath=ancestor-or-self::*[.//*[(local-name()="svg" and @role="img" and contains(@style, "--status-task-icon-")) or contains(concat(" ", @class, " "), " status-chip ")]][1]`)
      .locator(ANY_SIGN).first();
    read[name] = await glyph.evaluate((node) => {
      if (!node.classList.contains("status-chip")) {
        return {
          colour: /--status-task-icon-([a-z_]+)/.exec(node.getAttribute("style") ?? "")?.[1] ?? "",
          label: node.getAttribute("aria-label") ?? "",
        };
      }
      // A chip: the hue of the text as painted, whatever its words say.
      const canvas = document.createElement("canvas").getContext("2d")!;
      canvas.fillStyle = getComputedStyle(node).color;
      canvas.fillRect(0, 0, 1, 1);
      const [r, g, b] = [...canvas.getImageData(0, 0, 1, 1).data].map((value) => value / 255) as [number, number, number];
      const max = Math.max(r, g, b), spread = max - Math.min(r, g, b);
      const hue = spread === 0 ? -1 : (60 * (max === r ? (g - b) / spread : max === g ? 2 + (b - r) / spread : 4 + (r - g) / spread) + 360) % 360;
      const colour = hue >= 345 || (hue >= 0 && hue < 15) ? "red" : hue >= 200 && hue < 250 ? "blue" : `hue ${Math.round(hue)}`;
      return { colour, label: node.textContent ?? "" };
    }, undefined, { timeout: 4_000 }).then(words).catch(() => "no sign");
  }
  return read;
}

for (const [device, viewport] of [["desktop", { width: 1440, height: 1500 }], ["phone", { width: 393, height: 1900 }]] as const) {
  test(`red follows the task into every list, panel and page, and leaves with the answer (${device})`, async ({ browser, request, baseURL, storageState }, info) => {
    test.setTimeout(900_000);
    const phone = device === "phone";
    const flags = (data: object) => request.patch("/api/instance/settings/experimental", { data }).then(json);
    await flags({ enableResponsibilities: true, enableStatusCards: true, enableRecords: false });

    const company = await json(await request.post("/api/companies", { data: { name: `Lists ${Date.now()}` } }));
    const prefix = company.issuePrefix;
    const post = async (url: string, data: object) => json(await request.post(url, { data }));
    const get = async (url: string) => json(await request.get(url));
    const patch = async (task: { id: string }, data: object) => json(await request.fetch(`/api/issues/${task.id}`, { method: "PATCH", data }));
    const project = await post(`/api/companies/${company.id}/projects`, { name: "Autumn fair" });
    const worker = await post(`/api/companies/${company.id}/agents`, {
      name: "Worker", adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", "setInterval(() => {}, 1000)"], graceSec: 1 },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, maxConcurrentRuns: 1 } },
    });
    const create = (data: object) => post(`/api/companies/${company.id}/issues`, { status: "todo", projectId: project.id, ...data });

    const tasks = {} as Asked;
    for (const title of Object.keys(ASKS) as Ask[]) tasks[title] = await create({ title });
    const all = Object.values(tasks);
    const worked = await create({ title: "Book the tent" });
    await patch(worked, { assigneeAgentId: worker.id });
    await expect.poll(async () => (await get(`/api/issues/${worked.id}/live-runs`)).map((run: { status: string }) => run.status),
      { timeout: 60_000 }).toContain("running");

    const question = await post(`/api/issues/${tasks["Pick the day"].id}/interactions`, QUESTION);
    await patch(tasks["Pick the day"], { status: "blocked" });
    await patch(tasks["Send the offer"], { status: "blocked", unblockDescriptor: { owner: { userId: "local-board" }, action: SEND } });
    const approval = await post(`/api/companies/${company.id}/approvals`,
      { type: "request_board_approval", payload: { title: "Pay the deposit" }, issueIds: [tasks["Pay the deposit"].id] });
    await patch(tasks["Pay the deposit"], { status: "blocked" });
    await patch(tasks["Check the draft"], { assigneeUserId: "local-board", status: "in_review" });
    await patch(tasks["Print the menus"], { status: "blocked", blockedByIssueIds: [worked.id] });

    // A task that names the five (related work).
    const hub = await create({ title: "Run the fair", description: all.map((task) => task.identifier).join(" and ") });

    const responsibility = await post(`/api/companies/${company.id}/responsibilities`, { title: "The fair" });
    const emptyOne = await post(`/api/companies/${company.id}/responsibilities`, { title: "The venue" });
    const card = { id: randomUUID() };
    const stalls = await post(`/api/companies/${company.id}/record-databases`, { path: "fair/stalls", name: "Stalls" });
    const record = await post(`/api/companies/${company.id}/record-databases/${stalls.id}/records`, { title: "Cake stall" });
    for (const task of all) await post(`/api/companies/${company.id}/records/${record.id}/issues`, { issueId: task.id });
    const requirement = await post(`/api/companies/${company.id}/requirements`, { key: "stall-ready", title: "The stall is ready", kind: "quality", reviewConfig: { reviewerKind: "human" } });
    const attached = await json(await request.put(`/api/companies/${company.id}/records/${record.id}/requirements`,
      { data: { items: [{ requirementId: requirement.requirement.id }] } }));
    expect(attached, "the requirement is on the record").toBeTruthy();
    const routine = await post(`/api/companies/${company.id}/routines`, { title: "Check the stalls", assigneeAgentId: worker.id, projectId: project.id });
    await post(`/api/responsibilities/${responsibility.id}/links`, { routineId: routine.id });

    // Rows that no request of a person writes: the card's watched tasks, the requirement's tasks and the routine's runs.
    const sql = await database();
    try {
      // A card's summary is written by the company's summarizer agent; this one has its watched tasks already.
      await sql`insert into status_cards (id, company_id, created_by_user_id, title, interest_prompt, refresh_policy, state, mentioned_issue_ids)
        values (${card.id}, ${company.id}, 'local-board', 'The fair', 'The fair', ${sql.json({ mode: "manual", triggers: {
          statusTransitions: false, membershipChanges: false, humanComments: false, assigneeChanges: false, anyUpdate: false } })},
          'active', ${sql.json(all.map((task) => task.id))})`;
      const [attachedRow] = await sql`select id from record_requirements where company_id = ${company.id} and record_id = ${record.id}`;
      for (const task of all) {
        await sql`insert into issue_requirement_links (company_id, issue_id, record_requirement_id, role)
          values (${company.id}, ${task.id}, ${attachedRow!.id}, 'fulfills')`;
        await sql`insert into routine_runs (company_id, routine_id, source, status, linked_issue_id)
          values (${company.id}, ${routine.id}, 'manual', 'completed', ${task.id})`;
      }
    } finally {
      await sql.end();
    }

    const context = () => browser.newContext({ baseURL, storageState, viewport });
    const seen: Record<string, Record<string, string>> = {};
    const expected: Record<string, string> = ASKS;
    const open: { name: string; page: Page; read: () => Promise<Record<string, string>> }[] = [];
    const main_ = (page: Page) => page.locator("#main-content");

    /** Opens a view on a page of its own, live, and reads its signs. It stays open for the answers. */
    const view = async (name: string, url: string, arrange: (page: Page) => Promise<Locator>, keep = true) => {
      const page = await (await context()).newPage();
      await openLive(page, url);
      const scope = await arrange(page).catch(async (error) => { await picture(page, info, `${device}-failed-${name}`); throw error; });
      await expect.soft(scope.locator(`a[href*="/issues/${tasks["Print the menus"].identifier}"]`).first(), name).toBeAttached({ timeout: 30_000 });
      const read = () => signs(scope, tasks);
      seen[name] = await read();
      await page.evaluate(() => { (window as any).__notReloaded = true; });
      await picture(page, info, `${device}-${name}-asked`);
      expect.soft(seen[name], `${name}, ${device}`).toEqual(expected);
      if (keep) open.push({ name, page, read });
      else await page.context().close();
    };
    const within = (locator: (page: Page) => Locator) => async (page: Page) => {
      const scope = locator(page);
      await expect(scope.first()).toBeVisible({ timeout: 60_000 });
      return scope;
    };

    /** What each request says for the five: every request that names one sends the server's answer with it. */
    const feeds: Record<string, Record<string, unknown>> = {};
    const note = (feed: string, rows: any[], id = (row: any) => row.id) => {
      for (const [title, task] of Object.entries(tasks)) {
        const row = rows.find((candidate) => id(candidate) === task.id);
        (feeds[title] ??= {})[feed] = !row ? "no row" : !("actionRequired" in row) ? "field left out" : row.actionRequired?.action ?? "null";
      }
    };
    // Before the tasks are filed under a responsibility, they are its loose work. Filing takes them off this list,
    // so it is read here and watched in the case on live changes below.
    await view("loose-work", `/${prefix}/responsibilities?view=full`, async (page) => {
      const section = page.locator('section[aria-labelledby="loose-work-heading"]');
      await section.getByRole("button", { name: /^show all/i }).last().click({ timeout: 60_000 });
      return section;
    }, false);
    note("loose work", (await get(`/api/companies/${company.id}/responsibilities`)).loose.tasks);
    for (const task of all) await post(`/api/responsibilities/${responsibility.id}/links`, { issueId: task.id });
    await view("responsibility", `/${prefix}/responsibilities/${responsibility.id}`, within(main_));
    // The profile lists the tasks that changed last.
    for (const task of all) await patch(task, { priority: "high" });
    await view("profile", `/${prefix}/u/local-board`, async (page) => {
      await expect(main_(page).getByText(/recent/i).first()).toBeVisible({ timeout: 60_000 });
      return main_(page);
    });
    // The sidebar merges each task's own read into its lists: a project's tasks, and Recents.
    await view("sidebar-project", `/${prefix}/projects/${project.urlKey}/issues`, async (page) => {
      if (phone) await page.getByRole("button", { name: /open sidebar/i }).first().click();
      const toggle = page.locator("button.design-sidebar-project-toggle").filter({ hasText: "Autumn fair" }).first();
      if (await toggle.getAttribute("aria-expanded") !== "true") await toggle.click();
      return page.locator(`[id="${await toggle.getAttribute("aria-controls")}"]`);
    });
    for (const task of all) await post(`/api/companies/${company.id}/recent-tasks/me`, { issueId: task.id });
    await view("recents", `/${prefix}/dashboard`, async (page) => {
      await openRecents(page, phone);
      return recents(page);
    });
    await view("status-card", `/${prefix}/status/${card.id}`, async (page) => {
      await page.getByRole("tab", { name: /watched/i }).click({ timeout: 60_000 });
      return page.getByRole("tabpanel");
    });
    await view("dashboard", `/${prefix}/dashboard`, within((page) => page.locator("div")
      .filter({ has: page.locator('h3:text-is("Recent Tasks")') }).last()));
    await view("project-list", `/${prefix}/projects/${project.urlKey}/issues`, async (page) => {
      await page.getByRole("button", { name: "List view" }).first().click();
      return main_(page);
    });
    await view("inbox", `/${prefix}/inbox/all`, within(main_));

    // Records on: the record, its requirement, the responsibility's work and its routine.
    await flags({ enableRecords: true });
    await view("record-tasks", `/${prefix}/records/item/${record.id}`, within((page) => main_(page).locator("ul").filter({ has: page.locator(`a[href*="/issues/${tasks["Print the menus"].identifier}"]`) }).first()));
    await view("record-requirement", `/${prefix}/records/item/${record.id}`, async (page) => {
      const item = main_(page).locator("li, div").filter({ has: page.getByRole("button", { name: "The stall is ready" }) })
        .filter({ has: page.locator(`a[href*="/issues/${tasks["Print the menus"].identifier}"]`) }).last();
      await expect(item).toBeVisible({ timeout: 60_000 });
      return item;
    });
    await view("work", `/${prefix}/responsibilities/${responsibility.id}`, within((page) => page.locator('section[aria-label="Work"]')));
    await view("routine", `/${prefix}/responsibilities/${responsibility.id}`, async (page) => {
      await main_(page).getByText("Check the stalls").first().click({ timeout: 60_000 });
      const drawer = page.getByRole("dialog");
      await expect(drawer.getByText("Recent tasks")).toBeVisible({ timeout: 30_000 });
      return drawer;
    });

    const follower = await create({ title: "Open the gates", blockedByIssueIds: all.map((task) => task.id) });
    note("blockers in a list", (await get(`/api/companies/${company.id}/issues?includeBlockedBy=true&q=gates`))
      .find((row: any) => row.id === follower.id).blockedBy);
    note("related work", (await get(`/api/issues/${hub.id}`)).relatedWork.outbound.map((item: any) => item.issue));
    note("responsibility", (await get(`/api/responsibilities/${responsibility.id}`)).tasks);
    note("profile", (await get(`/api/companies/${company.id}/users/local-board/profile`)).recentIssues);
    note("status card", (await get(`/api/status-cards/${card.id}/dry-run`)).mentionedIssues);
    note("record", (await get(`/api/companies/${company.id}/records/${record.id}`)).linkedIssues, (row) => row.issueId);
    note("record requirement", (await get(`/api/companies/${company.id}/records/${record.id}/requirements`)).requirements.flatMap((item: any) => item.linkedTasks));
    const overview = await get(`/api/responsibilities/${responsibility.id}/coordination`);
    note("work", overview.tasks);
    note("routine", overview.routines.flatMap((item: any) => item.recentTasks));
    fs.writeFileSync(info.outputPath(`${device}-lists.json`), JSON.stringify({ seen, feeds }, null, 2));
    for (const [title, words_] of Object.entries(ASKS)) {
      const server = words_.startsWith("red · Person: ") ? words_.slice("red · Person: ".length) : "null";
      // "recent" lists are cut to a few rows; a feed that does not hold a task says nothing about it.
      const got = Object.fromEntries(Object.entries(feeds[title]!).filter(([, value]) => value !== "no row"));
      expect.soft(got, `feeds of ${title}`).toEqual(Object.fromEntries(Object.keys(got).map((feed) => [feed, server])));
    }

    // First the approval, alone: nothing else changes, so only its own event can reach the open views.
    const stillOpen = { ...ASKS, "Pay the deposit": BLUE };
    await post(`/api/approvals/${approval.id}/approve`, {});
    for (const { name, page, read } of open) {
      await page.bringToFront();
      await expect.soft.poll(read, { message: `${name}: after the approval alone`, timeout: 30_000 }).toEqual(stillOpen);
      await picture(page, info, `${device}-${name}-approved`);
    }

    // Then the other three answers. The draft goes back to the list of things to do, so that it stays in every view.
    await post(`/api/issues/${tasks["Pick the day"].id}/interactions/${question.id}/respond`, { answers: [{ questionId: "day", optionIds: ["mon"] }] });
    await patch(tasks["Send the offer"], { status: "todo", unblockDescriptor: null });
    await patch(tasks["Check the draft"], { assigneeUserId: null, status: "todo" });
    // The profile and the dashboard list the tasks that changed last: the two that did not change now do.
    for (const title of ["Pay the deposit", "Print the menus"] as const) await patch(tasks[title], { priority: "medium" });
    const answered: Record<string, Record<string, string>> = {};
    for (const { name, page, read } of open) {
      await page.bringToFront();
      // Every row is there, none is red, and the running work is still blue.
      const wrong = async () => Object.entries(await read())
        .filter(([title, value]) => value === "no sign" || value.startsWith("red") || (title === "Print the menus" && value !== BLUE))
        .map(([title, value]) => `${title}: ${value}`);
      await expect.soft.poll(wrong, { message: `${name}: after the answers`, timeout: 30_000 }).toEqual([]);
      answered[name] = await read();
      expect.soft(await page.evaluate(() => (window as any).__notReloaded), `${name} was not reloaded`).toBe(true);
      await picture(page, info, `${device}-${name.replace(/[^a-z-]+/gi, "-")}-answered`);
      await page.context().close();
    }
    fs.writeFileSync(info.outputPath(`${device}-lists-answered.json`), JSON.stringify(answered, null, 2));

    await patch(worked, { status: "cancelled" });
    await flags({ enableRecords: false, enableStatusCards: false, enableResponsibilities: false });
  });
}

// An approval can be given while the dashboard still reads its "Recent Tasks" for the first time. The answer on its way
// was written before the approval, so it says red; the list has to be read once more when it arrives.
for (const [device, viewport] of [["desktop", { width: 1440, height: 1500 }], ["phone", { width: 393, height: 1900 }]] as const) {
  test(`an approval given while a list is read for the first time still takes the red away (${device})`, async ({ page, request }, info) => {
    test.setTimeout(300_000);
    await page.setViewportSize(viewport);
    const post = async (url: string, data: object) => json(await request.post(url, { data }));
    const company = await post("/api/companies", { name: `Held ${Date.now()}` });
    const task: Task = await post(`/api/companies/${company.id}/issues`, { title: "Pay for the flowers", status: "todo" });
    const approval = await post(`/api/companies/${company.id}/approvals`,
      { type: "request_board_approval", payload: { title: "Pay the florist" }, issueIds: [task.id] });
    await json(await request.fetch(`/api/issues/${task.id}`, { method: "PATCH", data: { status: "blocked" } }));

    let release = () => {};
    let released = false;
    const gate = new Promise<void>((resolve) => { release = () => { released = true; resolve(); }; });
    let caught = (_answer: string) => {};
    const held = new Promise<string>((resolve) => { caught = resolve; });
    // The answer is held in the browser: the server wrote it before the approval, and the page gets it after.
    await page.route((url) => url.pathname === `/api/companies/${company.id}/issues/summaries` && !url.searchParams.has("navigation"),
      async (route) => {
        if (released) return route.continue();
        const response = await route.fetch();
        caught(await response.text());
        await gate;
        await route.fulfill({ response }).catch(() => undefined);
      });
    const socket = await openLive(page, `/${company.issuePrefix}/dashboard`);
    expect(await held, "the held answer still says red").toContain("Decide approval");
    const told = socket.waitForEvent("framereceived",
      { predicate: (frame) => String(frame.payload).includes("approval.approved") && String(frame.payload).includes(approval.id), timeout: 60_000 });
    await post(`/api/approvals/${approval.id}/approve`, {});
    await told;
    // The page handles a message in the step that receives it, so this round trip into the page comes after it.
    await page.evaluate(() => new Promise<void>((done) => requestAnimationFrame(() => setTimeout(done, 0))));
    release();
    const recent = page.locator("div").filter({ has: page.locator('h3:text-is("Recent Tasks")') }).last();
    await expect.soft.poll(() => sign(rowSign(recent, task)).catch(() => "no sign"), { message: device, timeout: 30_000 }).toBe(BLUE);
    await picture(page, info, `${device}-held-dashboard`);
    await page.unrouteAll({ behavior: "wait" });

    // The same with a change that is no approval: the held answer is from before a person was asked, and says nothing.
    const patch = async (changed: { id: string }, data: object) => json(await request.fetch(`/api/issues/${changed.id}`, { method: "PATCH", data }));
    const create = async (title: string): Promise<Task> => post(`/api/companies/${company.id}/issues`, { title, status: "todo" });
    const offer = await create("Offer the stall");
    let releaseLate = () => {};
    let releasedLate = false;
    const lateGate = new Promise<void>((resolve) => { releaseLate = () => { releasedLate = true; resolve(); }; });
    let caughtLate = () => {};
    const heldLate = new Promise<void>((resolve) => { caughtLate = resolve; });
    await page.route((url) => url.pathname === `/api/companies/${company.id}/issues/summaries` && !url.searchParams.has("navigation"),
      async (route) => {
        if (releasedLate) return route.continue();
        const response = await route.fetch();
        caughtLate();
        await lateGate;
        await route.fulfill({ response }).catch(() => undefined);
      });
    const again = await openLive(page, `/${company.issuePrefix}/dashboard`);
    await heldLate;
    // The dashboard's own task list is read again for the change, and already says who must act.
    const listed = page.waitForResponse(async (got) => new URL(got.url()).pathname === `/api/companies/${company.id}/issues`
      && (await got.text().catch(() => "")).includes(SEND), { timeout: 60_000 });
    const heard = again.waitForEvent("framereceived",
      { predicate: (frame) => String(frame.payload).includes("issue.updated") && String(frame.payload).includes(offer.id), timeout: 60_000 });
    await patch(offer, { status: "blocked", unblockDescriptor: { owner: { userId: "local-board" }, action: SEND } });
    await heard;
    await listed;
    releaseLate();
    const late = () => sign(rowSign(recent, offer)).catch(() => "no sign");
    await expect.soft.poll(late, { message: `named person, ${device}`, timeout: 30_000 }).toBe(`red · Person: ${SEND}`);
    await picture(page, info, `${device}-held-named-person`);
    await page.unrouteAll({ behavior: "wait" });

    // A finished blocker hands the next step to the board: Recents hears of it although the task itself did not change.
    const count = await create("Count the guests");
    const chairs = await create("Order the chairs");
    await patch(chairs, { status: "blocked", blockedByIssueIds: [count.id], unblockDescriptor: { owner: "board", action: VENUE } });
    await post(`/api/companies/${company.id}/recent-tasks/me`, { issueId: chairs.id });
    await openLive(page, `/${company.issuePrefix}/projects`);
    await openRecents(page, device === "phone");
    const listedRecent = () => sign(rowSign(recents(page), chairs)).catch(() => "no sign");
    await expect.poll(listedRecent, { message: `recents before, ${device}`, timeout: 30_000 }).toBe(BLUE);
    await patch(count, { status: "done" });
    await expect.soft.poll(listedRecent, { message: `recents after, ${device}`, timeout: 30_000 }).toBe(`red · Person: ${VENUE}`);
    await picture(page, info, `${device}-recents-after-blocker`);

    // Cancelling a parent's tree and restoring it erases what its child asked for: Recents hears of both.
    const stage = await create("Set up the stage");
    const lights = await post(`/api/companies/${company.id}/issues`, { title: "Rent the lights", status: "todo", parentId: stage.id });
    await patch(lights, { status: "blocked", unblockDescriptor: { owner: { userId: "local-board" }, action: SEND } });
    await post(`/api/companies/${company.id}/recent-tasks/me`, { issueId: lights.id });
    await openLive(page, `/${company.issuePrefix}/projects`);
    await openRecents(page, device === "phone");
    const child = () => sign(rowSign(recents(page), lights)).catch(() => "no sign");
    await expect.poll(child, { message: `recents, child asks, ${device}`, timeout: 30_000 }).toBe(`red · Person: ${SEND}`);
    await post(`/api/issues/${stage.id}/tree-holds`, { mode: "cancel" });
    await expect.soft.poll(child, { message: `recents, tree cancelled, ${device}`, timeout: 30_000 }).not.toMatch(/^(red|no sign)/);
    await post(`/api/issues/${stage.id}/tree-holds`, { mode: "restore" });
    await expect.soft.poll(child, { message: `recents, tree restored, ${device}`, timeout: 30_000 }).toBe(BLUE);
    await picture(page, info, `${device}-recents-after-tree`);

    // The server keeps a list's answer for a moment. An approval has to end that, or the next read says red again.
    const paid = await create("Pay the baker");
    const bill = await post(`/api/companies/${company.id}/approvals`,
      { type: "request_board_approval", payload: { title: "Pay the baker" }, issueIds: [paid.id] });
    await patch(paid, { status: "blocked" });
    const asks = async () => (await json(await request.get(`/api/companies/${company.id}/issues?view=compact`)))
      .find((row: any) => row.id === paid.id).actionRequired?.action ?? null;
    expect(await asks(), "the list before the approval").toBe("Decide approval");
    await post(`/api/approvals/${bill.id}/approve`, {});
    expect.soft(await asks(), "the same list right after the approval").toBe(null);
  });
}

// Related work is listed in the classic task interface only.
for (const [device, viewport] of [["desktop", { width: 1440, height: 1500 }], ["phone", { width: 393, height: 1900 }]] as const) {
  test(`related work draws the same sign, and loses the red with the answer (${device})`, async ({ page, request }, info) => {
    test.setTimeout(300_000);
    await page.setViewportSize(viewport);
    const flags = (data: object) => request.patch("/api/instance/settings/experimental", { data }).then(json);
    await flags({ enableClassicTaskInterface: true });
    const company = await json(await request.post("/api/companies", { data: { name: `Related ${Date.now()}` } }));
    const classic = (on: boolean) => request.put(`/api/companies/${company.id}/workspace-preferences/me`,
      { data: { coordinatorWorkspaceEnabled: !on } }).then(json);
    await classic(true);
    const create = async (data: object) => json(await request.post(`/api/companies/${company.id}/issues`, { data: { status: "todo", ...data } }));
    const patch = async (task: { id: string }, data: object) => json(await request.fetch(`/api/issues/${task.id}`, { method: "PATCH", data }));
    const tasks = {} as Asked;
    for (const title of ["Pick the day", "Send the offer"] as const) tasks[title] = await create({ title });
    const question = await json(await request.post(`/api/issues/${tasks["Pick the day"].id}/interactions`, { data: QUESTION }));
    await patch(tasks["Pick the day"], { status: "blocked" });
    await patch(tasks["Send the offer"], { status: "blocked", unblockDescriptor: { owner: { userId: "local-board" }, action: SEND } });
    const hub = await create({ title: "Run the fair", description: Object.values(tasks).map((task) => task.identifier).join(" and ") });

    await openLive(page, `/${company.issuePrefix}/issues/${hub.identifier}`);
    await page.getByRole("tab", { name: "Related work" }).click({ timeout: 60_000 });
    const read = () => signs(page.getByRole("tabpanel"), tasks);
    await expect.soft.poll(read, { message: "related work, asked", timeout: 30_000 })
      .toEqual({ "Pick the day": RED_ANSWER, "Send the offer": `red · Person: ${SEND}` });
    await page.evaluate(() => { (window as any).__notReloaded = true; });
    await picture(page, info, `${device}-related-work-asked`);
    // An edit that carries a comment answers with the task's links, and the page takes them as its own: each says who must act.
    for (const edit of [{ comment: "Both are still waiting." }, { title: "Run the autumn fair", comment: "Renamed." }]) {
      const saved = await patch(hub, edit);
      expect.soft(saved.relatedWork.outbound.map((item: any) => item.issue.actionRequired?.action ?? "left out").sort(),
        `links in the answer to an edit of ${Object.keys(edit).join(" and ")}`).toEqual(["Answer question", SEND]);
    }
    await json(await request.post(`/api/issues/${tasks["Pick the day"].id}/interactions/${question.id}/respond`,
      { data: { answers: [{ questionId: "day", optionIds: ["mon"] }] } }));
    await patch(tasks["Send the offer"], { status: "todo", unblockDescriptor: null });
    await expect.soft.poll(async () => Object.values(await read()).filter((value) => value.startsWith("red") || value === "no sign"),
      { message: "related work, answered", timeout: 30_000 }).toEqual([]);
    expect.soft(await page.evaluate(() => (window as any).__notReloaded), "not reloaded").toBe(true);
    await picture(page, info, `${device}-related-work-answered`);
    await flags({ enableClassicTaskInterface: false });
    await classic(false);
  });
}

// A child's reader who may not open the parent learns nothing about who must act on it.
test("an agent that can open only the child is not told who must act on the parent", async ({ playwright, request, baseURL }) => {
  const post = async (url: string, data: object) => json(await request.post(url, { data }));
  const company = await post("/api/companies", { name: `Closed ${Date.now()}` });
  const create = (data: object) => post(`/api/companies/${company.id}/issues`, { status: "todo", ...data });
  const action = "Sign the private letter";
  const parent = await create({ title: "A private matter", visibility: "private" });
  await json(await request.fetch(`/api/issues/${parent.id}`, {
    method: "PATCH", data: { status: "blocked", unblockDescriptor: { owner: { userId: "local-board" }, action } },
  }));
  const child = await create({ title: "One step of it", parentId: parent.id });
  const agent = (name: string) => post(`/api/companies/${company.id}/agents`, { name, adapterType: "process", adapterConfig: { command: process.execPath } });
  await agent("Worker one");
  const helper = await agent("Helper");
  await post(`/api/issues/${child.id}/access-grants`, { subjectType: "agent", subjectId: helper.id });
  const key = await post(`/api/agents/${helper.id}/keys`, { name: "probe" });
  const reader = await playwright.request.newContext({ baseURL, extraHTTPHeaders: { authorization: `Bearer ${key.token}` } });
  expect((await reader.get(`/api/issues/${parent.id}`)).status(), "the parent stays closed").toBe(404);
  const read = await json(await reader.get(`/api/issues/${child.id}`));
  expect(read.ancestors.map((ancestor: { id: string }) => ancestor.id)).toEqual([parent.id]);
  expect.soft("actionRequired" in read.ancestors[0], "the ancestor says who must act").toBe(false);
  expect.soft(JSON.stringify(read), "the child's read holds the action's words").not.toContain(action);
  await reader.dispose();
});

// The reads that draw the five views' signs.
const COUNTED = /^\/api\/(companies\/[^/]+\/(records\/|record-databases|users\/[^/]+\/profile|responsibilities)|responsibilities\/|status-cards\/|heartbeat-runs\/[^/]+\/issues)/;
type Five = { name: string; url: string; page: Page; scope: () => Promise<Locator>; reads: string[]; socket?: WebSocket; at: number };

/** A record, a profile, a responsibility, a status card and a finished run that all hold the same tasks. */
async function holdEverywhere(request: APIRequestContext, company: { id: string; issuePrefix: string }, agentId: string, held: { id: string }[]) {
  const post = async (url: string, data: object) => json(await request.post(url, { data }));
  const responsibility = await post(`/api/companies/${company.id}/responsibilities`, { title: "The fair" });
  const stalls = await post(`/api/companies/${company.id}/record-databases`, { path: "fair/stalls", name: "Stalls" });
  const record = await post(`/api/companies/${company.id}/record-databases/${stalls.id}/records`, { title: "Cake stall" });
  for (const task of held) {
    await post(`/api/companies/${company.id}/records/${record.id}/issues`, { issueId: task.id });
    await post(`/api/responsibilities/${responsibility.id}/links`, { issueId: task.id });
  }
  const card = randomUUID();
  const run = randomUUID();
  const sql = await database();
  try {
    await sql`insert into status_cards (id, company_id, created_by_user_id, title, interest_prompt, refresh_policy, state, mentioned_issue_ids)
      values (${card}, ${company.id}, 'local-board', 'The fair', 'The fair', ${sql.json({ mode: "manual", triggers: {
        statusTransitions: false, membershipChanges: false, humanComments: false, assigneeChanges: false, anyUpdate: false } })},
        'active', ${sql.json(held.map((task) => task.id))})`;
    await sql`insert into heartbeat_runs (id, company_id, agent_id, scope_kind, issue_id, status, context_snapshot, started_at, finished_at)
      values (${run}, ${company.id}, ${agentId}, 'issue', ${held[0]!.id}, 'succeeded', ${sql.json({ issueId: held[0]!.id })},
        now() - interval '2 minutes', now() - interval '1 minute')`;
    for (const task of held) {
      await sql`insert into activity_log (company_id, actor_type, actor_id, action, entity_type, entity_id, agent_id, run_id)
        values (${company.id}, 'agent', ${agentId}, 'issue.updated', 'issue', ${task.id}, ${agentId}, ${run})`;
    }
  } finally {
    await sql.end();
  }
  const prefix = company.issuePrefix;
  return { responsibility, record, card, run, urls: [
    ["record", `/${prefix}/records/item/${record.id}`],
    ["profile", `/${prefix}/u/local-board`],
    ["responsibility", `/${prefix}/responsibilities/${responsibility.id}`],
    ["status card", `/${prefix}/status/${card}`],
    ["tasks touched", `/${prefix}/agents/${agentId}/runs/${run}`],
  ] as const };
}

/** The part of each view that lists the tasks. */
async function listOf(name: string, page: Page): Promise<Locator> {
  if (name === "record") return page.locator("#main-content");
  if (name === "profile") return page.locator("section").filter({ has: page.locator('h2:text-is("Recent tasks")') });
  if (name === "responsibility") return page.locator('section[aria-label="Work"]');
  if (name === "status card") {
    await page.getByRole("tab", { name: /watched/i }).click({ timeout: 60_000 });
    return page.getByRole("tabpanel");
  }
  await expect(page.getByText(/^Tasks Touched/).first()).toBeVisible({ timeout: 60_000 });
  return page.locator("div.space-y-2").filter({ has: page.getByText(/^Tasks Touched/) }).last();
}

async function openFive(fresh: () => Promise<Page>, urls: readonly (readonly [string, string])[]): Promise<Five[]> {
  const views: Five[] = [];
  for (const [name, url] of urls) {
    const page = await fresh();
    const view: Five = { name, url, page, scope: () => listOf(name, page), reads: [], at: 0 };
    page.on("request", (sent) => {
      const { pathname } = new URL(sent.url());
      if (sent.method() === "GET" && COUNTED.test(pathname)) { view.reads.push(pathname); view.at = Date.now(); }
    });
    views.push(view);
  }
  return views;
}

/** Waits until no page has read any of these for three seconds. */
async function settle(views: Five[]) {
  await expect.poll(() => Date.now() - Math.max(...views.map((view) => view.at)), { timeout: 60_000 }).toBeGreaterThan(3_000);
}

/** Makes a change, waits until every page has heard of that task, and then until the reads stop. */
async function changeHeardByAll(views: Five[], taskId: string, change: () => Promise<unknown>) {
  for (const view of views) view.reads.length = 0;
  const heard = views.map((view) => view.socket!.waitForEvent("framereceived",
    { predicate: (frame) => String(frame.payload).includes(taskId), timeout: 60_000 }));
  await change();
  await Promise.all(heard);
  for (const view of views) view.at = Date.now();
  await settle(views);
}

// A sign can change because of something that happens to another task, a comment, a run or a recovery.
for (const [device, viewport] of [["desktop", { width: 1440, height: 1500 }], ["phone", { width: 393, height: 1900 }]] as const) {
  test(`open views follow a wait that ends or begins, a comment, a cancelled tree, a run and a recovery (${device})`, async ({ browser, request, baseURL, storageState }, info) => {
    test.setTimeout(900_000);
    const flags = (data: object) => request.patch("/api/instance/settings/experimental", { data }).then(json);
    await flags({ enableResponsibilities: true, enableStatusCards: true, enableRecords: true });
    const post = async (url: string, data: object) => json(await request.post(url, { data }));
    const get = async (url: string) => json(await request.get(url));
    const company = await post("/api/companies", { name: `Waits ${Date.now()}` });
    const patch = async (task: { id: string }, data: object) => json(await request.fetch(`/api/issues/${task.id}`, { method: "PATCH", data }));
    const create = (data: object) => post(`/api/companies/${company.id}/issues`, { status: "todo", ...data });
    const gate = info.outputPath("the-run-may-end");
    const agent = (name: string, script: string) => post(`/api/companies/${company.id}/agents`, {
      name, adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", script], graceSec: 1 },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, maxConcurrentRuns: 1 } },
    });
    // One agent works until it is told to stop; the other fails at once.
    const worker = await agent("Worker", `setInterval(() => { if (require("fs").existsSync(${JSON.stringify(gate)})) process.exit(0); }, 100)`);
    const failing = await agent("Failing one", "process.exit(1)");

    const boardWaits = (action: string, more: object = {}) =>
      ({ status: "blocked", unblockDescriptor: { owner: "board", action }, ...more });
    const tasks = {
      cleaner: await create({ title: "Clean the hall" }),
      order: await create({ title: "Order the chairs" }),
      day: await create({ title: "Pick the day" }),
      lights: await create({ title: "Rent the lights" }),
      venue: await create({ title: "Pick the venue" }),
      food: await create({ title: "Order the food" }),
    };
    const mop = await create({ title: "Find a mop", parentId: tasks.cleaner.id });
    await patch(tasks.cleaner, boardWaits("Book the cleaner"));
    const count = await create({ title: "Count the guests" });
    await patch(tasks.order, boardWaits("Sign the order", { blockedByIssueIds: [count.id] }));
    const dayQuestion = await post(`/api/issues/${tasks.day.id}/interactions`, QUESTION);
    await patch(tasks.day, { status: "blocked" });
    // A question saved without `supersedeOnUserComment`, as older ones are: a comment takes it off the Inbox, and
    // deleting that comment brings it back. No request writes such a question now.
    const sql = await database();
    try {
      await sql`update issue_thread_interactions set payload = payload - 'supersedeOnUserComment'
        where company_id = ${company.id} and id = ${dayQuestion.id}`;
    } finally {
      await sql.end();
    }
    const stage = await create({ title: "Set up the stage" });
    await patch(tasks.lights, { parentId: stage.id });
    await patch(tasks.lights, { status: "blocked", unblockDescriptor: { owner: { userId: "local-board" }, action: SEND } });
    await patch(tasks.venue, { assigneeAgentId: worker.id });
    await expect.poll(async () => (await get(`/api/issues/${tasks.venue.id}/live-runs`)).map((run: { status: string }) => run.status),
      { timeout: 60_000 }).toContain("running");
    await patch(tasks.venue, boardWaits("Pick the venue"));
    const { urls } = await holdEverywhere(request, company, worker.id, Object.values(tasks));

    const context = () => browser.newContext({ baseURL, storageState, viewport });
    const views = await openFive(async () => (await context()).newPage(), urls);
    const row = async (scope: Locator, task: Task) => (await signs(scope, { row: task } as unknown as Asked) as Record<string, string>).row!;
    const red = (action: string) => new RegExp(`^red · Person: ${action}$`);
    const blue = /^blue · waiting$/;
    const todo = /· Todo$/;
    const cancelled = /· Cancelled$/;
    const gone = /^no sign$/;
    type Expected = RegExp | ((view: string) => RegExp);
    const on = (expected: Expected, view: string) => typeof expected === "function" ? expected(view) : expected;

    let touched = 0;
    let comment = { id: "" };
    let sibling = { id: "" };
    /** Loads the five pages afresh, makes one change away from the pages, and reads them without a reload. */
    const step = async (name: string, task: Task, before: Expected, change: () => Promise<unknown>, after: Expected) => {
      // The profile lists the tasks that changed last.
      await patch(task, { priority: ["low", "high"][touched++ % 2] });
      const scopes = await Promise.all(views.map(async (view) => {
        view.socket = await openLive(view.page, view.url);
        const scope = await view.scope();
        await expect.soft.poll(() => row(scope, task), { message: `${view.name}, before ${name}`, timeout: 30_000 }).toMatch(on(before, view.name));
        await view.page.evaluate(() => { (window as any).__notReloaded = true; });
        return scope;
      }));
      await change();
      await Promise.all(views.map(async (view, index) => {
        await expect.soft.poll(() => row(scopes[index]!, task), { message: `${view.name}, after ${name}`, timeout: 20_000 }).toMatch(on(after, view.name));
        expect.soft(await view.page.evaluate(() => (window as any).__notReloaded), `${view.name} was not reloaded`).toBe(true);
        await picture(view.page, info, `${device}-${name.replace(/[^a-z]+/gi, "-")}-${view.name.replace(/ /g, "-")}`);
      }));
    };

    await step("the last sub-task closes", tasks.cleaner, blue, () => patch(mop, { status: "done" }), red("Book the cleaner"));
    await step("a new sub-task starts the wait again", tasks.cleaner, red("Book the cleaner"),
      async () => { sibling = await create({ title: "Find a broom", parentId: tasks.cleaner.id }); }, blue);
    await step("that sub-task is deleted", tasks.cleaner, blue,
      async () => json(await request.delete(`/api/issues/${sibling.id}`)), red("Book the cleaner"));
    await step("the last blocker closes", tasks.order, blue, () => patch(count, { status: "done" }), red("Sign the order"));
    await step("a person answers in a comment", tasks.day, red("Answer question"),
      async () => { comment = await post(`/api/issues/${tasks.day.id}/comments`, { body: "Monday, please." }); }, blue);
    await step("that comment is deleted", tasks.day, blue,
      async () => json(await request.delete(`/api/issues/${tasks.day.id}/comments/${comment.id}`)), red("Answer question"));
    // A responsibility's Work list holds only unfinished tasks, so a cancelled one leaves it.
    const whenCancelled = (view: string) => view === "responsibility" ? gone : cancelled;
    await step("the parent is cancelled with its sub-tasks", tasks.lights, red(SEND),
      () => post(`/api/issues/${stage.id}/tree-holds`, { mode: "cancel" }), whenCancelled);
    // Cancelling cleared who had to unblock it, and restoring does not bring that back: the server says nobody.
    await step("the parent is restored", tasks.lights, whenCancelled,
      () => post(`/api/issues/${stage.id}/tree-holds`, { mode: "restore" }), blue);
    await step("the run ends", tasks.venue, blue, async () => { fs.writeFileSync(gate, "now"); }, red("Pick the venue"));
    await step("a recovery is opened for a person", tasks.food, todo,
      () => patch(tasks.food, { assigneeAgentId: failing.id }), red("Resolve recovery"));

    for (const view of views) await view.page.context().close();
    await flags({ enableRecords: false, enableStatusCards: false, enableResponsibilities: false });
  });
}

// A run that only waits in the queue changes the sign too, and its event names the run, not a change to the task.
for (const [device, viewport] of [["desktop", { width: 1440, height: 1500 }], ["phone", { width: 393, height: 1900 }]] as const) {
  test(`an open Board follows a run that is queued for a task, and one that is called off (${device})`, async ({ page, request }, info) => {
    test.setTimeout(300_000);
    await page.setViewportSize(viewport);
    const post = async (url: string, data: object) => json(await request.post(url, { data }));
    const get = async (url: string) => json(await request.get(url));
    const company = await post("/api/companies", { name: `Queued ${Date.now()}` });
    const project = await post(`/api/companies/${company.id}/projects`, { name: "Spring event" });
    const worker = await post(`/api/companies/${company.id}/agents`, {
      name: "Busy one", adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", "setInterval(() => {}, 1000)"], graceSec: 1 },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, maxConcurrentRuns: 1 } },
    });
    const create = (title: string): Promise<Task> => post(`/api/companies/${company.id}/issues`, { title, status: "todo", projectId: project.id });
    const runsOf = async (task: Task) => (await get(`/api/issues/${task.id}/live-runs`)).map((run: { status: string }) => run.status);
    const worked = await create("Book the hall");
    await json(await request.fetch(`/api/issues/${worked.id}`, { method: "PATCH", data: { assigneeAgentId: worker.id } }));
    await expect.poll(() => runsOf(worked), { timeout: 60_000 }).toContain("running");

    const venue = await create(VENUE);
    const day = await create("Pick the day");
    await json(await request.fetch(`/api/issues/${venue.id}`,
      { method: "PATCH", data: { status: "blocked", unblockDescriptor: { owner: "board", action: VENUE } } }));
    await post(`/api/issues/${day.id}/interactions`, QUESTION);
    // Both are already the busy worker's, without the run that an assignment starts.
    const sql = await database();
    try {
      await sql`update issues set assignee_agent_id = ${worker.id} where company_id = ${company.id} and id in (${venue.id}, ${day.id})`;
      await sql`update issues set status = 'in_progress' where company_id = ${company.id} and id = ${day.id}`;
    } finally {
      await sql.end();
    }
    // A third task is a resting agent's, and the busy one is asked to run for it. The event then names neither.
    const resting = await post(`/api/companies/${company.id}/agents`, { name: "Resting one", adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", ""] }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } } });
    const caterer = await create("Pick the caterer");
    await json(await request.fetch(`/api/issues/${caterer.id}`,
      { method: "PATCH", data: { status: "blocked", unblockDescriptor: { owner: "board", action: "Pick the caterer" } } }));
    const own = await database();
    try {
      await own`update issues set assignee_agent_id = ${resting.id} where company_id = ${company.id} and id = ${caterer.id}`;
    } finally {
      await own.end();
    }
    const taskPage = await page.context().newPage();
    await openLive(taskPage, `/${company.issuePrefix}/issues/${caterer.identifier}`);
    await expect.soft.poll(() => pageSign(taskPage), { message: "before a run, the caterer's page", timeout: 30_000 })
      .toBe("red · Person: Pick the caterer");
    expect(await runsOf(venue)).toEqual([]);
    expect(await runsOf(day)).toEqual([]);

    // A second project's Board holds neither task: their runs must not make it read its list again.
    const other = await post(`/api/companies/${company.id}/projects`, { name: "Autumn fair" });
    await post(`/api/companies/${company.id}/issues`, { title: "Print the posters", status: "todo", projectId: other.id });
    const elsewhere = await page.context().newPage();
    // A page that has just subscribed reads its lists again for a while, which would hide a change that it never asks for.
    let readAt = Date.now();
    let elsewhereReads = 0;
    for (const open of [page, elsewhere]) {
      open.on("request", (sent) => {
        const { pathname, searchParams } = new URL(sent.url());
        if (sent.method() !== "GET" || !pathname.endsWith("/issues")) return;
        readAt = Date.now();
        if (searchParams.get("projectId") === other.id) elsewhereReads += 1;
      });
    }
    await openLive(elsewhere, `/${company.issuePrefix}/projects/${other.urlKey}/issues`);
    await elsewhere.getByRole("button", { name: "Board view" }).first().click();
    await expect(main(elsewhere).getByText("Print the posters").first()).toBeVisible({ timeout: 60_000 });
    const quiet = () => expect.poll(() => Date.now() - readAt, { timeout: 90_000 }).toBeGreaterThan(12_000);
    await openLive(page, `/${company.issuePrefix}/projects/${project.urlKey}/issues`);
    await page.getByRole("button", { name: "Board view" }).first().click();
    const card = (task: Task) => sign(rowSign(main(page), task)).catch(() => "no sign");
    const shows = async (task: Task, expected: string, message: string) => {
      await expect.soft.poll(() => card(task), { message, timeout: 20_000 }).toBe(expected);
    };
    await shows(venue, `red · Person: ${VENUE}`, "before a run, the venue");
    await shows(day, RED_ANSWER, "before a run, the day");
    await picture(page, info, `${device}-before-the-runs`);
    await page.evaluate(() => { (window as any).__notReloaded = true; });
    await quiet();
    expect(elsewhereReads, "the other project's Board has read its list").toBeGreaterThan(0);
    elsewhereReads = 0;
    const queue = async (task: Task) => {
      await quiet();
      const run = await post(`/api/agents/${worker.id}/heartbeat/invoke`, { payload: { issueId: task.id } });
      await expect.poll(() => runsOf(task), { timeout: 60_000 }).toEqual(["queued"]);
      return run as { id: string };
    };

    const venueRun = await queue(venue);
    expect((await get(`/api/issues/${venue.id}`)).actionRequired).toBeNull();
    await shows(venue, BLUE, "a run is queued for the venue");
    await queue(day);
    await shows(day, RUNNING, "a run is queued for the day");
    await picture(page, info, `${device}-runs-queued`);
    await queue(caterer);
    await expect.soft.poll(() => pageSign(taskPage), { message: "another agent's run is queued, the open task page", timeout: 20_000 })
      .toBe(BLUE);
    await picture(taskPage, info, `${device}-other-agents-run-queued`);
    await quiet();
    await post(`/api/heartbeat-runs/${venueRun.id}/cancel`, {});
    await shows(venue, `red · Person: ${VENUE}`, "the venue's run is called off");
    expect(await page.evaluate(() => (window as any).__notReloaded), "the Board was not reloaded").toBe(true);
    await picture(page, info, `${device}-run-called-off`);
    await quiet();
    expect(elsewhereReads, "reads of the list of a project that holds neither task").toBe(0);
  });
}

// Where no blocked task is shown, nothing that happens to another task can change a sign.
test("views that show no blocked task read nothing again when another task changes", async ({ browser, request, baseURL, storageState }, info) => {
  test.setTimeout(300_000);
  const flags = (data: object) => request.patch("/api/instance/settings/experimental", { data }).then(json);
  await flags({ enableResponsibilities: true, enableStatusCards: true, enableRecords: true });
  const post = async (url: string, data: object) => json(await request.post(url, { data }));
  const company = await post("/api/companies", { name: `Calm ${Date.now()}` });
  const patch = async (task: { id: string }, data: object) => json(await request.fetch(`/api/issues/${task.id}`, { method: "PATCH", data }));
  const create = (data: object) => post(`/api/companies/${company.id}/issues`, { status: "todo", ...data });
  const agent = await post(`/api/companies/${company.id}/agents`, { name: "Worker", adapterType: "process", adapterConfig: { command: process.execPath } });
  // Older than the profile's newest eight, and in none of the views.
  const elsewhere = await create({ title: "Water the plants" });
  const tree = await create({ title: "Sweep the yard" });
  await create({ title: "Sweep the path", parentId: tree.id });
  for (let n = 1; n <= 8; n++) await create({ title: `Fold the chairs ${n}` });
  const held = [await create({ title: "Pick the day" }), await create({ title: "Order the chairs" })];
  const { urls } = await holdEverywhere(request, company, agent.id, held);
  const context = () => browser.newContext({ baseURL, storageState, viewport: { width: 1440, height: 1500 } });
  const views = await openFive(async () => (await context()).newPage(), urls);
  for (const view of views) {
    view.socket = await openLive(view.page, view.url);
    const scope = await view.scope();
    await expect.soft.poll(async () => (await signs(scope, { row: held[0]! } as unknown as Asked) as Record<string, string>).row, { message: `${view.name}, loaded` }).toMatch(/· Todo$/);
  }
  for (const [what, change] of [
    ["renamed", () => patch(elsewhere, { title: "Water the plants twice" })],
    ["commented on", () => post(`/api/issues/${elsewhere.id}/comments`, { body: "Done by noon." })],
    ["finished", () => patch(elsewhere, { status: "done" })],
  ] as const) {
    await settle(views);
    await changeHeardByAll(views, elsewhere.id, change);
    for (const view of views) expect.soft(view.reads, `${view.name}: read again when another task was ${what}`).toEqual([]);
  }
  // A cancelled tree names only its root, so a page cannot tell which of its tasks went with it. Written down, not judged.
  await settle(views);
  await changeHeardByAll(views, tree.id, () => post(`/api/issues/${tree.id}/tree-holds`, { mode: "cancel" }));
  fs.writeFileSync(info.outputPath("reads-after-another-tree-was-cancelled.json"),
    JSON.stringify(Object.fromEntries(views.map((view) => [view.name, view.reads])), null, 2));
  for (const view of views) await view.page.context().close();
  await flags({ enableRecords: false, enableStatusCards: false, enableResponsibilities: false });
});
// What changes away from a task reaches the views that show it, and what changes elsewhere leaves them alone.
for (const [device, viewport] of [["desktop", { width: 1440, height: 1500 }], ["phone", { width: 393, height: 1900 }]] as const) {
  test(`open views follow a linked approval and an answer, and ignore other tasks (${device})`, async ({ browser, request, baseURL, storageState }, info) => {
    test.setTimeout(600_000);
    const flags = (data: object) => request.patch("/api/instance/settings/experimental", { data }).then(json);
    await flags({ enableResponsibilities: true, enableStatusCards: true, enableRecords: true });
    const post = async (url: string, data: object) => json(await request.post(url, { data }));
    const company = await post("/api/companies", { name: `Live ${Date.now()}` });
    const prefix = company.issuePrefix;
    const patch = async (task: { id: string }, data: object) => json(await request.fetch(`/api/issues/${task.id}`, { method: "PATCH", data }));
    const create = (data: object) => post(`/api/companies/${company.id}/issues`, { status: "todo", ...data });
    const agent = await post(`/api/companies/${company.id}/agents`, {
      name: "Worker", adapterType: "process", adapterConfig: { command: process.execPath },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, maxConcurrentRuns: 1 } },
    });
    // The unrelated task is older than the profile's newest eight, and no view here lists it.
    const elsewhere = await create({ title: "Water the plants" });
    for (let n = 1; n <= 8; n++) await create({ title: `Fold the chairs ${n}` });
    const tasks = {} as Asked;
    for (const title of ["Pick the day", "Send the offer", "Pay the deposit"] as const) tasks[title] = await create({ title });
    const question = await post(`/api/issues/${tasks["Pick the day"].id}/interactions`, QUESTION);
    await patch(tasks["Pick the day"], { status: "blocked" });
    await patch(tasks["Send the offer"], { status: "blocked", unblockDescriptor: { owner: { userId: "local-board" }, action: SEND } });
    // It waits on a task that nobody has started: blue until an approval is asked for.
    await patch(tasks["Pay the deposit"], { status: "blocked", blockedByIssueIds: [(await create({ title: "Count the takings" })).id] });

    const context = () => browser.newContext({ baseURL, storageState, viewport });
    const fresh = async () => (await context()).newPage();
    const row = (scope: Locator, title: Ask) => signs(scope, { [title]: tasks[title] } as unknown as Asked).then((read) => read[title]!);
    const shows = (scope: Locator, title: Ask, value: string, message: string) =>
      expect.soft.poll(() => row(scope, title), { message, timeout: 30_000 }).toBe(value);

    // Work outside every responsibility follows its answer.
    const loose = await fresh();
    await openLive(loose, `/${prefix}/responsibilities?view=full`);
    const section = loose.locator('section[aria-labelledby="loose-work-heading"]');
    await section.getByRole("button", { name: /^show all/i }).last().click({ timeout: 60_000 });
    const responsibility = await post(`/api/companies/${company.id}/responsibilities`, { title: "The fair" });
    await shows(section, "Send the offer", `red · Person: ${SEND}`, "loose work, asked");
    await loose.evaluate(() => { (window as any).__notReloaded = true; });
    await patch(tasks["Send the offer"], { status: "todo", unblockDescriptor: null });
    await expect.soft.poll(async () => (await row(section, "Send the offer")).split(" · ")[0], { message: "loose work, answered", timeout: 30_000 })
      .not.toMatch(/^(red|no sign)$/);
    expect.soft(await loose.evaluate(() => (window as any).__notReloaded), "loose work was not reloaded").toBe(true);
    await loose.context().close();

    const card = { id: randomUUID() };
    const stalls = await post(`/api/companies/${company.id}/record-databases`, { path: "fair/stalls", name: "Stalls" });
    const record = await post(`/api/companies/${company.id}/record-databases/${stalls.id}/records`, { title: "Cake stall" });
    for (const title of ["Pick the day", "Pay the deposit"] as const) {
      await post(`/api/companies/${company.id}/records/${record.id}/issues`, { issueId: tasks[title].id });
      await post(`/api/responsibilities/${responsibility.id}/links`, { issueId: tasks[title].id });
    }
    const run = randomUUID();
    const sql = await database();
    try {
      await sql`insert into status_cards (id, company_id, created_by_user_id, title, interest_prompt, refresh_policy, state, mentioned_issue_ids)
        values (${card.id}, ${company.id}, 'local-board', 'The fair', 'The fair', ${sql.json({ mode: "manual", triggers: {
          statusTransitions: false, membershipChanges: false, humanComments: false, assigneeChanges: false, anyUpdate: false } })},
          'active', ${sql.json([tasks["Pick the day"].id, tasks["Pay the deposit"].id])})`;
      // A finished run that worked on both tasks.
      await sql`insert into heartbeat_runs (id, company_id, agent_id, scope_kind, issue_id, status, context_snapshot, started_at, finished_at)
        values (${run}, ${company.id}, ${agent.id}, 'issue', ${tasks["Pick the day"].id}, 'succeeded',
          ${sql.json({ issueId: tasks["Pick the day"].id })}, now() - interval '2 minutes', now() - interval '1 minute')`;
      await sql`insert into activity_log (company_id, actor_type, actor_id, action, entity_type, entity_id, agent_id, run_id)
        values (${company.id}, 'agent', ${agent.id}, 'issue.updated', 'issue', ${tasks["Pay the deposit"].id}, ${agent.id}, ${run})`;
    } finally {
      await sql.end();
    }

    // Each view on a live page of its own, with a count of the reads it makes.
    const views = await openFive(fresh, [
      ["record", `/${prefix}/records/item/${record.id}`],
      ["profile", `/${prefix}/u/local-board`],
      ["responsibility", `/${prefix}/responsibilities/${responsibility.id}`],
      ["status card", `/${prefix}/status/${card.id}`],
      ["tasks touched", `/${prefix}/agents/${agent.id}/runs/${run}`],
    ]);
    const [recordView, profileView, responsibilityView, cardView, runView] = views as [Five, Five, Five, Five, Five];
    const load = async (view: (typeof views)[number]) => {
      view.socket = await openLive(view.page, view.url);
      const scope = await view.scope();
      await shows(scope, "Pick the day", RED_ANSWER, `${view.name}, loaded`);
      await view.page.evaluate(() => { (window as any).__notReloaded = true; });
      return scope;
    };
    const scopes = new Map<string, Locator>();
    for (const view of views) scopes.set(view.name, await load(view));

    // Another task is edited or commented on. Each page hears of it; none reads any of these again.
    for (const [what, change] of [
      ["renamed", () => patch(elsewhere, { title: "Water the plants twice" })],
      ["described", () => patch(elsewhere, { description: "The ones by the door." })],
      ["given a priority", () => patch(elsewhere, { priority: "high" })],
      ["commented on", () => post(`/api/issues/${elsewhere.id}/comments`, { body: "Done by noon." })],
    ] as const) {
      await settle(views);
      await changeHeardByAll(views, elsewhere.id, change);
      for (const view of views) expect.soft(view.reads, `${view.name}: read again when another task was ${what}`).toEqual([]);
    }
    // A change of its status may reach these views: each shows a blocked task, which might wait on it.
    await settle(views);
    await changeHeardByAll(views, elsewhere.id, () => patch(elsewhere, { status: "done" }));
    fs.writeFileSync(info.outputPath(`${device}-reads-after-status-change.json`),
      JSON.stringify(Object.fromEntries(views.map((view) => [view.name, view.reads])), null, 2));

    // A run's tasks lose the red with the answer.
    const touched = scopes.get("tasks touched")!;
    await picture(runView.page, info, `${device}-touched-asked`);
    await runView.page.bringToFront();
    await post(`/api/issues/${tasks["Pick the day"].id}/interactions/${question.id}/respond`, { answers: [{ questionId: "day", optionIds: ["mon"] }] });
    await shows(touched, "Pick the day", BLUE, "tasks touched, answered");
    expect.soft(await runView.page.evaluate(() => (window as any).__notReloaded), "the run page was not reloaded").toBe(true);
    await picture(runView.page, info, `${device}-touched-answered`);

    // An open record follows its task when an approval is created for it, unlinked and linked. Each step starts
    // from a fresh load, so that each is proven on its own.
    const approvals = `/api/issues/${tasks["Pay the deposit"].id}/approvals`;
    let approval = { id: "" };
    const steps = [
      ["created", BLUE, RED_APPROVAL, async () => {
        approval = await post(`/api/companies/${company.id}/approvals`,
          { type: "request_board_approval", payload: { title: "Pay the deposit" }, issueIds: [tasks["Pay the deposit"].id] });
      }],
      ["unlinked", RED_APPROVAL, BLUE, async () => { await json(await request.delete(`${approvals}/${approval.id}`)); }],
      ["linked", BLUE, RED_APPROVAL, async () => { await post(approvals, { approvalId: approval.id }); }],
    ] as const;
    for (const [step, before, after, change] of steps) {
      await recordView.page.bringToFront();
      recordView.socket = await openLive(recordView.page, recordView.url);
      const linked = await recordView.scope();
      await shows(linked, "Pay the deposit", before, `record, before the approval is ${step}`);
      await recordView.page.evaluate(() => { (window as any).__notReloaded = true; });
      await change();
      await shows(linked, "Pay the deposit", after, `record, approval ${step}`);
      expect.soft(await recordView.page.evaluate(() => (window as any).__notReloaded), "the record was not reloaded").toBe(true);
      await picture(recordView.page, info, `${device}-record-approval-${step}`);
    }

    for (const view of [recordView, profileView, responsibilityView, cardView, runView]) await view.page.context().close();
    await flags({ enableRecords: false, enableStatusCards: false, enableResponsibilities: false });
  });
}

// Red only where somebody has to act now. A column's count, a filter and a past status are grey. The Blocked tab
// leaves out a chain only where something in it really runs and nobody in it has to act.
const inNewLook = (page: Page) => page.addInitScript(() => window.localStorage.setItem("paperclip.legacy-ui", "false"));

/** One task of each kind, each made-up wait beside a second blocker that stands still, so the server calls it stalled. */
async function seedQuiet(request: APIRequestContext) {
  const company = await json(await request.post("/api/companies", { data: { name: `Quiet ${Date.now()}` } }));
  const project = await json(await request.post(`/api/companies/${company.id}/projects`, { data: { name: "Autumn fair" } }));
  const agent = async (name: string) => json(await request.post(`/api/companies/${company.id}/agents`, {
    data: { name, adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", "setInterval(() => {}, 1000)"], graceSec: 1 },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: name !== "Resting one", maxConcurrentRuns: 1 } } },
  }));
  const [builder, leaving, idle] = [await agent("Builder"), await agent("Leaving one"), await agent("Resting one")];
  const create = async (title: string, data: object = {}) => json(await request.post(`/api/companies/${company.id}/issues`, {
    data: { title, status: "todo", projectId: project.id, ...data },
  }));
  const patch = async (task: { id: string }, data: object) => json(await request.fetch(`/api/issues/${task.id}`, { method: "PATCH", data }));
  const card = async (task: { id: string }, data: object) => json(await request.post(`/api/issues/${task.id}/interactions`, { data }));
  const runsOf = async (task: { id: string }) => json(await request.get(`/api/issues/${task.id}/live-runs`));
  const running = async (task: { id: string }) => expect.poll(async () => (await runsOf(task)).map((run: { status: string }) => run.status),
    { timeout: 60_000 }).toContain("running");

  const worked = await create("Build the stalls");
  await patch(worked, { assigneeAgentId: builder.id });
  await running(worked);
  // The builder is busy, so this task's run waits in the queue.
  const queued = await create("Paint the signs");
  await patch(queued, { assigneeAgentId: builder.id });
  const ending = await create("Count the chairs");
  await patch(ending, { assigneeAgentId: leaving.id, status: "in_progress" });
  await running(ending);
  const stuck = await create("Order the tables");
  const checked = await create("Wait for the printer");
  const idling = await create("Draft the programme");
  const asked = await create("Choose the music");
  await card(asked, QUESTION);
  const owned = await create("Sign the permit");
  await patch(owned, { assigneeUserId: "local-board" });

  const waits = async (title: string, ...blockers: { id: string }[]) => {
    const task = await create(title);
    await patch(task, { status: "blocked", blockedByIssueIds: [...blockers, stuck].map((blocker) => blocker.id) });
    return task;
  };
  const rows = {
    running: await waits("Set up after a run", worked),
    queued: await waits("Set up after a queued run", queued),
    checked: await waits("Set up after a check", checked),
    ended: await waits("Set up after the chairs", ending),
    asked: await waits("Set up after a question", asked, worked),
    owned: await waits("Set up after a person", owned, worked),
    idle: await waits("Set up after nothing", idling),
    review: await waits("Open the gate", worked),
    started: await waits("Open the doors", worked),
  };
  const sub = async (title: string, parent: { id: string }) => {
    const task = await create(title, { parentId: parent.id });
    await card(task, QUESTION);
    return task;
  };
  const inReview = await sub("Which gate key?", rows.review);
  await patch(inReview, { status: "in_review" });
  const started = await sub("Which door key?", rows.started);

  const sql = await database();
  try {
    await sql`update issues set status = 'blocked', assignee_agent_id = ${idle.id} where company_id = ${company.id} and id = ${stuck.id}`;
    await sql`update issues set status = 'in_progress', assignee_agent_id = ${idle.id}, monitor_next_check_at = now() + interval '1 hour'
      where company_id = ${company.id} and id = ${checked.id}`;
    await sql`update issues set status = 'in_progress', assignee_agent_id = ${idle.id}
      where company_id = ${company.id} and id in ${sql([idling.id, started.id])}`;
  } finally {
    await sql.end();
  }
  return { company, project, create, patch, card, runsOf, idle, worked, ending, checked, asked, rows, inReview, started };
}

const inTab = (page: Page, task: { identifier: string }) => main(page).locator(`a[href$="/issues/${task.identifier}"]`);
const boardCount = (page: Page) => main(page).locator('div:has(> span:text-is("Blocked")) > .count-badge');

for (const [device, viewport] of [["desktop", { width: 1440, height: 1500 }], ["phone", { width: 393, height: 1900 }]] as const) {
  test(`the Blocked tab keeps only what stands still or needs a person, and takes a task back (${device})`, async ({ page, request }, info) => {
    test.setTimeout(600_000);
    await page.setViewportSize(viewport);
    await inNewLook(page);
    const { company, project, patch, runsOf, ending, checked, asked, rows, inReview, started } = await seedQuiet(request);
    const prefix = company.issuePrefix;

    await openLive(page, `/${prefix}/inbox/blocked`);
    await expect(inTab(page, rows.asked).first()).toBeVisible({ timeout: 60_000 });
    await picture(page, info, `${device}-tab`);
    const listed = async (name: keyof typeof rows) => (await inTab(page, rows[name]).count()) > 0;
    const seen: Record<string, boolean> = {};
    for (const name of Object.keys(rows) as (keyof typeof rows)[]) seen[name] = await listed(name);
    expect.soft(seen, "which of the made-up waits the tab lists").toEqual({
      running: false, queued: false, checked: false, ended: false, started: true, review: true, asked: true, owned: true, idle: true,
    });
    // A sub-task that needs a person has its own row, whether it is in review or in progress with nothing running.
    for (const task of [inReview, started]) {
      await expect.soft(inTab(page, task).first(), `${task.title} has its own row`).toBeVisible();
      expect.soft(await sign(rowSign(main(page), task)).catch(() => "no sign"), task.title).toBe(RED_ANSWER);
    }

    // The run ends, with no next check: the task is back in the open tab.
    await page.evaluate(() => { (window as any).__notReloaded = true; });
    for (const run of await runsOf(ending)) await json(await request.post(`/api/heartbeat-runs/${run.id}/cancel`, { data: {} }));
    await expect.soft(inTab(page, rows.ended).first(), "back after its run ended").toBeVisible({ timeout: 90_000 });
    // A check time passes with no event: the tab learns it by its next read.
    const sql = await database();
    try {
      await sql`update issues set monitor_next_check_at = null, status = 'in_progress' where company_id = ${company.id} and id = ${checked.id}`;
    } finally {
      await sql.end();
    }
    await expect.soft(inTab(page, rows.checked).first(), "back after its check is gone").toBeVisible({ timeout: 90_000 });
    expect.soft(await page.evaluate(() => (window as any).__notReloaded), "the tab was not reloaded").toBe(true);
    await picture(page, info, `${device}-tab-back`);

    // The tasks the tab leaves out still stand on the Tasks page under Blocked, and its count is grey.
    await openLive(page, `/${prefix}/projects/${project.urlKey}/issues`);
    await page.getByRole("button", { name: "Board view" }).first().click();
    // A column shows ten cards first: open the whole Blocked column.
    await expect(boardCount(page).first()).toBeAttached({ timeout: 60_000 });
    const more = main(page).getByRole("button", { name: /show \d+ more/i });
    while (await more.count()) await more.first().click();
    for (const task of [rows.running, rows.queued]) await expect.soft(inTab(page, task).first()).toBeAttached();
    await boardCount(page).first().scrollIntoViewIfNeeded();
    await expect.soft(boardCount(page).first(), "nobody has to act on a blocked task").not.toHaveClass(/chip-red/);
    await picture(page, info, `${device}-board-count-waiting`);
    // The board owns the next step and no blocking task is open any more.
    await patch(rows.idle, { blockedByIssueIds: [], unblockDescriptor: { owner: "board", action: VENUE } });
    await expect.soft(boardCount(page).first(), "somebody has to act on a blocked task").toHaveClass(/chip-red/, { timeout: 30_000 });
    await picture(page, info, `${device}-board-count-needs-person`);
    // That task is still red on the board, the project list, its own page and in Recents.
    const red = `red · Person: ${VENUE}`;
    const drawnIn = (scope: Locator) => sign(rowSign(scope, rows.idle)).catch(() => "no sign");
    await expect.soft.poll(() => drawnIn(main(page)), { message: "board", timeout: 30_000 }).toBe(red);
    await page.getByRole("button", { name: "List view" }).first().click();
    await expect.soft.poll(() => drawnIn(main(page)), { message: "project list", timeout: 30_000 }).toBe(red);
    await inTab(page, rows.idle).first().scrollIntoViewIfNeeded();
    await picture(page, info, `${device}-list-needs-person`);
    await page.goto(`/${prefix}/issues/${rows.idle.identifier}`);
    await expect.soft.poll(() => pageSign(page).catch(() => "no sign"), { message: "task page", timeout: 30_000 }).toBe(red);
    await picture(page, info, `${device}-page-needs-person`);
    await openRecents(page, device === "phone");
    expect.soft(await drawnIn(recents(page)), "Recents").toBe(red);
    await picture(page, info, `${device}-recents-needs-person`);
    if (device === "phone") await page.keyboard.press("Escape");
    await page.goto(`/${prefix}/issues/${asked.identifier}`);
    await expect.soft(page.getByText("Which day?").first()).toBeVisible({ timeout: 30_000 });
  });

  test(`a past or filtered blocked status is grey, and the task itself stays red (${device})`, async ({ page, request }, info) => {
    test.setTimeout(600_000);
    await page.setViewportSize(viewport);
    await inNewLook(page);
    const flags = (data: object) => request.patch("/api/instance/settings/experimental", { data }).then(json);
    await flags({ enableStatusCards: true, enableConferenceRoomChat: true });
    const { company, project, create, patch, idle, worked } = await seedQuiet(request);
    const prefix = company.issuePrefix;
    const parent = await create("Run the fair");
    const waiting = await create("Hang the banners", { parentId: parent.id });
    const needs = await create("Book the band", { parentId: parent.id });
    await patch(waiting, { status: "blocked", blockedByIssueIds: [worked.id] });
    await patch(needs, { status: "blocked", unblockDescriptor: { owner: "board", action: VENUE } });

    const [statusCard, update, run] = [randomUUID(), randomUUID(), randomUUID()];
    const sql = await database();
    try {
      // More tasks than one page of the task list holds, all ahead of these two.
      await sql`insert into issues (company_id, title, status, priority, issue_number, identifier, updated_at)
        select ${company.id}, 'Filler ' || n, 'todo', 'critical', 1000 + n, ${prefix} || '-' || (1000 + n), now() - interval '1 day'
        from generate_series(1, 520) n`;
      await sql`insert into status_cards (id, company_id, created_by_user_id, title, interest_prompt, refresh_policy, state, mentioned_issue_ids)
        values (${statusCard}, ${company.id}, 'local-board', 'The fair', 'The fair', ${sql.json({ mode: "manual", triggers: {
          statusTransitions: false, membershipChanges: false, humanComments: false, assigneeChanges: false, anyUpdate: false } })},
          'active', ${sql.json([needs.id, waiting.id])})`;
      await sql`insert into status_card_updates (id, card_id, kind, trigger, status, changes, finished_at)
        values (${update}, ${statusCard}, 'incremental', 'manual', 'ok', ${sql.json([waiting, needs].map((task) => (
          { issueId: task.id, identifier: task.identifier, from: "in_progress", to: "blocked", changeKind: "status" })))}, now())`;
      // A finished run that reported "blocked".
      const at = new Date(Date.now() - 60_000);
      await sql`insert into heartbeat_runs (id, company_id, agent_id, scope_kind, issue_id, status, context_snapshot, started_at, finished_at)
        values (${run}, ${company.id}, ${idle.id}, 'issue', ${needs.id}, 'succeeded', ${sql.json({ issueId: needs.id })}, ${at}, ${at})`;
      await sql`insert into heartbeat_run_events (company_id, agent_id, run_id, seq, event_type, created_at, payload)
        values (${company.id}, ${idle.id}, ${run}, 1, 'run.result.accepted', ${at}, ${sql.json({ prpEvent: {
          schema: "paperclip.prp.event.v1", schemaVersion: 1, eventType: "run.result.accepted", runId: run, emittedAt: at.toISOString(),
          payload: { result: { reportedWorkDisposition: "blocked", summary: "The band needs a date before it can be booked." } } } })})`;
      await sql`insert into activity_log (company_id, actor_type, actor_id, action, entity_type, entity_id, agent_id, run_id)
        values (${company.id}, 'agent', ${idle.id}, 'issue.comment_added', 'issue', ${needs.id}, ${idle.id}, ${run})`;
    } finally {
      await sql.end();
    }

    // The activity feed: a move to blocked is red only for the task that needs somebody now.
    await openLive(page, `/${prefix}/board-chat`);
    if (device === "phone") await page.getByRole("button", { name: "Open agent feed" }).click();
    const feed = page.locator("aside").filter({ has: page.getByText("Agent Feed", { exact: true }) }).last();
    await page.getByRole("button", { name: "filter by" }).last().click();
    await page.getByRole("menuitemcheckbox", { name: "Show all activity" }).click();
    await page.keyboard.press("Escape").catch(() => undefined);
    if (device === "phone" && !(await feed.isVisible())) await page.getByRole("button", { name: "Open agent feed" }).click();
    // The feed folds a task's events that follow each other: open every fold before reading a ring.
    const ring = async (task: { id: string; identifier: string }) => {
      const folded = feed.locator("button:has(svg.lucide-chevron-right)");
      await expect(feed.locator('[data-fc="card"]').first()).toBeVisible({ timeout: 30_000 });
      while (await folded.count()) await folded.first().click();
      return feed.locator(`a[href$="/issues/${task.id}"], a[href$="/issues/${task.identifier}"]`)
        .filter({ hasText: "moved to blocked" }).first().locator("span.rounded-full.border-2");
    };
    const ringIs = async (task: { id: string; identifier: string }, colour: "red" | "grey", why: string) => expect.soft.poll(
      async () => (await (await ring(task)).getAttribute("class", { timeout: 5_000 }).catch(() => "no ring"))!
        .replace(/.*(status-task-icon-blocked|border-muted-foreground).*/, (_, found) => found.startsWith("status") ? "red" : "grey"),
      { message: why, timeout: 30_000 }).toBe(colour);
    await ringIs(needs, "red", "needs somebody");
    await ringIs(waiting, "grey", "only waits");
    await (await ring(needs)).scrollIntoViewIfNeeded();
    await picture(page, info, `${device}-feed`);
    await patch(needs, { unblockDescriptor: null, blockedByIssueIds: [worked.id] });
    await ringIs(needs, "grey", "nobody has to act any more");
    await patch(needs, { blockedByIssueIds: [], unblockDescriptor: { owner: "board", action: VENUE } });
    await ringIs(needs, "red", "needs somebody again");

    // A status card's changes are past statuses; its watched task is red on the same page.
    await page.goto(`/${prefix}/status/${statusCard}`);
    const change = main(page).page().locator("div.rounded-md.border").filter({ hasText: "→" }).filter({ hasText: needs.identifier }).first();
    await expect(change).toBeVisible({ timeout: 60_000 });
    await expect.soft(change.locator(".status-chip").last()).toHaveText("Blocked");
    await expect.soft(change.locator(".status-chip").last()).toHaveAttribute("style", /--muted-foreground/);
    await change.scrollIntoViewIfNeeded();
    await picture(page, info, `${device}-status-card-changes`);
    await page.getByRole("tab", { name: /watched/i }).click();
    const watched = page.getByRole("tabpanel").locator(".status-chip").filter({ hasText: `Person: ${VENUE}` });
    await expect.soft(watched, "the watched task is red").toHaveClass(/chip-red/);
    await picture(page, info, `${device}-status-card-watched`);

    // The status filter of the side panel.
    await page.goto(`/${prefix}/issues/${parent.identifier}`);
    await expect(page.getByText("Run the fair").first()).toBeVisible({ timeout: 60_000 });
    const chip = page.getByRole("button", { name: /^Blocked, \d+ tasks?$/ });
    const all = page.getByRole("button", { name: /^All tasks/ });
    if (!(await all.first().isVisible())) {
      await page.getByRole("button", { name: /show properties|^properties$/i }).first().click();
      await page.getByRole("option", { name: /^tasks/i }).or(page.getByRole("tab", { name: /^tasks/i })).first().click();
    }
    if (!(await chip.first().isVisible())) await all.first().click();
    await expect(chip.first()).toBeVisible({ timeout: 30_000 });
    await expect.soft(chip.first().locator('svg[role="img"]')).toHaveAttribute("style", /--muted-foreground/);
    await picture(page, info, `${device}-side-panel-filter`);

    // The run's result card is not red for "blocked"; the task is red on the run page and on its own page.
    await page.goto(`/${prefix}/agents/${idle.id}/runs/${run}`);
    const touched = page.locator("div.space-y-2").filter({ has: page.getByText(/^Tasks Touched/) }).last();
    await expect(touched).toBeVisible({ timeout: 60_000 });
    await expect.soft(touched.locator(".status-chip").first()).toHaveText(`Person: ${VENUE}`);
    await touched.scrollIntoViewIfNeeded();
    await picture(page, info, `${device}-run-tasks-touched`);
    await page.getByRole("button", { name: "Inspect run" }).first().click();
    const result = page.getByTestId("task-chat-run-result").first();
    await expect(result).toBeVisible({ timeout: 60_000 });
    await expect.soft(result).toContainText(/blocked/i);
    await expect.soft(result.locator(".text-destructive"), "red parts of the result card").toHaveCount(0);
    await result.scrollIntoViewIfNeeded();
    await picture(page, info, `${device}-run-result-card`);
    await page.goto(`/${prefix}/issues/${needs.identifier}`);
    await expect.soft.poll(() => pageSign(page).catch(() => "no sign"), { timeout: 30_000 }).toBe(`red · Person: ${VENUE}`);
    await picture(page, info, `${device}-task-header`);
    await page.goto(`/${prefix}/projects/${project.urlKey}/issues`);
    await flags({ enableStatusCards: false, enableConferenceRoomChat: false });
  });
}

// Whenever in doubt the row stays, and a sign loses its red only on the server's word.

/** A company where nothing runs: one task stands still, one is in progress with nobody on it and one has a check set. */
async function seedStill(request: APIRequestContext) {
  const company = await json(await request.post("/api/companies", { data: { name: `Still ${Date.now()}` } }));
  const project = await json(await request.post(`/api/companies/${company.id}/projects`, { data: { name: "Winter fair" } }));
  const idle = await json(await request.post(`/api/companies/${company.id}/agents`, {
    data: { name: "Resting one", adapterType: "process", adapterConfig: { command: process.execPath },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } } },
  }));
  const create = async (title: string) => json(await request.post(`/api/companies/${company.id}/issues`, {
    data: { title, status: "todo", projectId: project.id },
  }));
  const patch = async (task: { id: string }, data: object) => json(await request.fetch(`/api/issues/${task.id}`, { method: "PATCH", data }));
  const waits = async (title: string, ...blockers: { id: string }[]) => {
    const task = await create(title);
    await patch(task, { status: "blocked", blockedByIssueIds: blockers.map((blocker) => blocker.id) });
    return task;
  };
  const stuck = await create("Order the tables");
  const idling = await create("Draft the programme");
  const checked = await create("Wait for the printer");
  const sql = await database();
  try {
    await sql`update issues set status = 'blocked', assignee_agent_id = ${idle.id} where company_id = ${company.id} and id = ${stuck.id}`;
    await sql`update issues set status = 'in_progress', assignee_agent_id = ${idle.id} where company_id = ${company.id} and id = ${idling.id}`;
    await sql`update issues set status = 'in_progress', assignee_agent_id = ${idle.id}, monitor_next_check_at = now() + interval '1 hour'
      where company_id = ${company.id} and id = ${checked.id}`;
  } finally {
    await sql.end();
  }
  return { company, project, idle, create, patch, waits, stuck, idling, checked };
}

for (const [device, viewport] of [["desktop", { width: 1440, height: 1500 }], ["phone", { width: 393, height: 1900 }]] as const) {
  test(`the Blocked tab keeps a wait when in doubt, and counts what it lists (${device})`, async ({ page, request }, info) => {
    test.setTimeout(600_000);
    await page.setViewportSize(viewport);
    const { company, idle, create, patch, waits, stuck, idling, checked } = await seedStill(request);
    const held = await create("Print the tickets");
    const paused = await create("Hire the lights");
    const saving = await create("Save the floor plan");
    const rows = {
      "a parked message": await waits("Set up after a parked message", idling, held),
      "a check on a task nobody works on": await waits("Set up after a paused check", idling, paused),
      "a done blocker still being saved": await waits("Set up after the floor plan", checked, saving),
      "an external wait far down": await waits("Set up after the venue", checked, stuck),
      "a check that is set": await waits("Set up after a check", checked, stuck),
    };
    await patch(rows["an external wait far down"], {
      description: `${"Notes on the fair. ".repeat(70)}\n\nExternal owner: venue\nExternal action: confirm date\n`,
    });
    const [workspace] = [randomUUID()];
    const sql = await database();
    try {
      await sql`update issues set status = 'blocked', assignee_agent_id = ${idle.id} where company_id = ${company.id} and id = ${held.id}`;
      // A message that waits until the task is unblocked: it is not queued work.
      await sql`insert into agent_wakeup_requests (company_id, agent_id, source, status, payload)
        values (${company.id}, ${idle.id}, 'automation', 'deferred_issue_execution', ${sql.json({ issueId: held.id })})`;
      await sql`update issues set status = 'blocked', assignee_agent_id = ${idle.id}, monitor_next_check_at = now() + interval '1 hour'
        where company_id = ${company.id} and id = ${paused.id}`;
      // Done, but its workspace has work that is not saved yet.
      await sql`insert into execution_workspaces (id, company_id, project_id, mode, strategy_type, name)
        select ${workspace!}, ${company.id}, project_id, 'isolated_workspace', 'git_worktree', 'floor plan' from issues where company_id = ${company.id} and id = ${saving.id}`;
      await sql`update issues set status = 'done', execution_workspace_id = ${workspace!} where company_id = ${company.id} and id = ${saving.id}`;
      await sql`insert into workspace_operations (company_id, execution_workspace_id, issue_id, phase, status, started_at, finished_at)
        values (${company.id}, ${workspace!}, ${saving.id}, 'workspace_provision', 'succeeded', now(), now())`;
    } finally {
      await sql.end();
    }

    const prefix = company.issuePrefix;
    await openLive(page, `/${prefix}/inbox/blocked`);
    await expect(inTab(page, rows["a parked message"]).or(inTab(page, stuck)).first()).toBeVisible({ timeout: 60_000 });
    await picture(page, info, `${device}-tab-in-doubt`);
    const listed = await json(await request.get(`/api/companies/${company.id}/issues?attention=blocked&includeBlockedInboxAttention=true&includeRoutineExecutions=true&limit=200`));
    const reason = (task: { id: string }) => listed.find((row: { id: string }) => row.id === task.id)?.blockedInboxAttention.reason ?? "not listed";
    expect.soft(Object.fromEntries(Object.entries(rows).map(([name, task]) => [name, reason(task)]))).toEqual({
      "a parked message": "blocked_chain_stalled",
      "a check on a task nobody works on": "blocked_chain_stalled",
      "a done blocker still being saved": "blocked_chain_stalled",
      "an external wait far down": "external_owner_action",
      "a check that is set": "not listed",
    });
    const { count } = await json(await request.get(`/api/companies/${company.id}/issues/count?attention=blocked&includeRoutineExecutions=true`));
    expect.soft(count, "the count and the list agree").toBe(listed.length);
    expect.soft(JSON.stringify(listed), "the external owner's words stay redacted").not.toContain("confirm date");
  });

  test(`a task comes back on the Blocked tab's second page without a reload (${device})`, async ({ page, request }, info) => {
    test.setTimeout(600_000);
    await page.setViewportSize(viewport);
    const { company, waits, stuck, idling, checked } = await seedStill(request);
    const prefix = company.issuePrefix;
    // Task activity reads every list again, and only the timed read is on trial: leave Paperclip nothing to continue.
    // It leaves a blocked task alone that names another agent to unblock it, and that asks nothing of a person.
    const other = await json(await request.post(`/api/companies/${company.id}/agents`, {
      data: { name: "Other one", adapterType: "process", adapterConfig: { command: process.execPath } },
    }));
    const waitsForOther = { owner: { agentId: other.id }, action: "Order them" };
    let sql = await database();
    try {
      await sql`update issues set unblock_descriptor = ${sql.json(waitsForOther)} where company_id = ${company.id} and id = ${stuck.id}`;
      await sql`update issues set status = 'done' where company_id = ${company.id} and id = ${idling.id}`;
      // More stalled waits than one page holds, all older than the one that comes back, so it sorts last.
      await sql`with made as (insert into issues (company_id, title, status, issue_number, identifier, updated_at)
          select ${company.id}, 'Old wait ' || n, 'blocked', 1000 + n, ${prefix} || '-' || (1000 + n), now() - interval '1 day'
          from generate_series(1, 210) n returning id)
        insert into issue_relations (company_id, issue_id, related_issue_id, type)
        select ${company.id}, ${stuck.id}, made.id, 'blocks' from made`;
    } finally {
      await sql.end();
    }
    const late = await waits("Set up after a late check", checked, stuck);
    const activity: string[] = [];
    page.on("websocket", (socket) => socket.on("framereceived", (frame) => {
      if (String(frame.payload).includes('"activity.logged"')) activity.push(String(frame.payload));
    }));
    await openLive(page, `/${prefix}/inbox/blocked`);
    const rows = main(page).locator(`a[href*="/issues/${prefix}-"]`);
    await expect.poll(async () => {
      await rows.last().scrollIntoViewIfNeeded().catch(() => undefined);
      return rows.count();
    }, { message: "the second page is loaded", timeout: 90_000 }).toBeGreaterThan(210);
    await expect(inTab(page, late)).toHaveCount(0);
    await page.evaluate(() => { (window as any).__notReloaded = true; });
    sql = await database();
    try {
      await sql`update issues set status = 'blocked', monitor_next_check_at = null, unblock_descriptor = ${sql.json(waitsForOther)}
        where company_id = ${company.id} and id = ${checked.id}`;
    } finally {
      await sql.end();
    }
    await expect.soft(inTab(page, late).first(), "back on the second page").toBeVisible({ timeout: 90_000 });
    expect.soft(await page.evaluate(() => (window as any).__notReloaded), "the tab was not reloaded").toBe(true);
    expect.soft(activity, "no task activity told the tab to read again").toEqual([]);
    if (await inTab(page, late).count()) await inTab(page, late).first().scrollIntoViewIfNeeded();
    await picture(page, info, `${device}-tab-second-page`);
  });

  test(`the feed greys a ring only on the server's word, and asks only for what it shows (${device})`, async ({ page, request }, info) => {
    test.setTimeout(600_000);
    await page.setViewportSize(viewport);
    await inNewLook(page);
    const flags = (data: object) => request.patch("/api/instance/settings/experimental", { data }).then(json);
    await flags({ enableConferenceRoomChat: true });
    const { company, create, patch, waits, stuck } = await seedStill(request);
    const waiting = await waits("Hang the banners", stuck);
    const plugin = await create("Fetch the price list");
    const sql = await database();
    try {
      // A plugin's own task: the task list leaves it out, so no answer of it holds this task.
      await sql`update issues set origin_kind = 'plugin:probe:operation' where company_id = ${company.id} and id = ${plugin.id}`;
    } finally {
      await sql.end();
    }
    await patch(plugin, { status: "blocked", blockedByIssueIds: [stuck.id] });

    const byId = (url: URL) => url.pathname === `/api/companies/${company.id}/issues` && url.searchParams.has("ids");
    const feed = page.locator("aside").filter({ has: page.getByText("Agent Feed", { exact: true }) }).last();
    const openFeed = async () => {
      await openLive(page, `/${company.issuePrefix}/board-chat`);
      if (device === "phone") await page.getByRole("button", { name: "Open agent feed" }).click();
      await page.getByRole("button", { name: "filter by" }).last().click();
      await page.getByRole("menuitemcheckbox", { name: "Show all activity" }).click();
      await page.keyboard.press("Escape").catch(() => undefined);
      if (device === "phone" && !(await feed.isVisible())) await page.getByRole("button", { name: "Open agent feed" }).click();
      await expect(feed.locator('[data-fc="card"]').first()).toBeVisible({ timeout: 30_000 });
      const folded = feed.locator("button:has(svg.lucide-chevron-right)");
      while (await folded.count()) await folded.first().click();
    };
    const ring = (task: { id: string; identifier: string }) => feed
      .locator(`a[href$="/issues/${task.id}"], a[href$="/issues/${task.identifier}"]`)
      .filter({ hasText: "moved to blocked" }).first().locator("span.rounded-full.border-2");

    // The failed read is made in the browser, which blocks this one request: a lost connection does not reach it.
    await page.route(byId, (route) => route.abort());
    const failed = page.waitForEvent("requestfailed", { predicate: (sent) => byId(new URL(sent.url())), timeout: 60_000 });
    await openFeed();
    await failed;
    await expect.soft(ring(waiting), "red while the read has failed").toHaveClass(/status-task-icon-blocked/, { timeout: 15_000 });
    await picture(page, info, `${device}-feed-read-failed`);
    await page.unroute(byId);

    await openFeed();
    await expect.soft(ring(waiting), "grey on the server's word").toHaveClass(/border-muted-foreground/, { timeout: 30_000 });
    await expect.soft(ring(plugin), "red for a task the answer does not hold").toHaveClass(/status-task-icon-blocked/);
    await picture(page, info, `${device}-feed-plugin-task`);

    await page.getByRole("button", { name: "filter by" }).last().click();
    await page.getByRole("menuitemradio", { name: "Done" }).click();
    await page.keyboard.press("Escape").catch(() => undefined);
    const asked = page.waitForRequest((sent) => byId(new URL(sent.url())), { timeout: 8_000 }).catch(() => null);
    await patch(waiting, { title: "Hang the new banners" });
    expect.soft((await asked)?.url() ?? null, "no read while no move to blocked is on display").toBeNull();
    await flags({ enableConferenceRoomChat: false });
  });

  test(`a blocked plan step keeps its cross (${device})`, async ({ page, request }, info) => {
    test.setTimeout(600_000);
    await page.setViewportSize(viewport);
    const { company, idle, create } = await seedStill(request);
    const task = await create("Book the band");
    const run = randomUUID();
    const sql = await database();
    try {
      const at = new Date(Date.now() - 60_000);
      await sql`insert into heartbeat_runs (id, company_id, agent_id, scope_kind, issue_id, status, context_snapshot, started_at, finished_at)
        values (${run}, ${company.id}, ${idle.id}, 'issue', ${task.id}, 'succeeded', ${sql.json({ issueId: task.id })}, ${at}, ${at})`;
      await sql`insert into heartbeat_run_events (company_id, agent_id, run_id, seq, event_type, created_at, payload)
        values (${company.id}, ${idle.id}, ${run}, 1, 'plan.updated', ${at}, ${sql.json({ prpEvent: {
          schema: "paperclip.prp.event.v1", schemaVersion: 1, eventType: "plan.updated", runId: run, emittedAt: at.toISOString(),
          payload: { complete: true, steps: [{ stepId: "venue", body: "Book venue", status: "blocked" }] } } })})`;
    } finally {
      await sql.end();
    }
    await page.goto(`/${company.issuePrefix}/agents/${idle.id}/runs/${run}`);
    await page.getByRole("button", { name: "Inspect run" }).first().click();
    const card = page.locator('[data-testid^="task-chat-"]').filter({ hasText: "Plan" }).first();
    await expect(card).toBeVisible({ timeout: 60_000 });
    if (!(await card.getByText("Book venue").isVisible())) await card.getByRole("button").first().click();
    const step = card.locator("li, div").filter({ has: page.locator("svg") }).filter({ hasText: /^Book venue$/ }).last();
    await expect(step).toBeVisible({ timeout: 15_000 });
    await expect.soft(step.locator("svg.lucide-x"), "the blocked step's cross").toHaveCount(1);
    await step.scrollIntoViewIfNeeded();
    await picture(page, info, `${device}-plan-step`);
  });
}

// The card's words and picture come from the record the server keeps for a sent link; only the colour of its dot is new.
test("the card of a task that needs somebody has a red dot in review too", async ({ request, baseURL }, info) => {
  // It loads the server's card maker into the test as well, which takes more than the default limit on a busy computer.
  test.setTimeout(300_000);
  const { company, idle, create, patch } = await seedStill(request);
  const [application, connection, endpoint] = [randomUUID(), randomUUID(), randomUUID()];
  const secret = Buffer.from(randomUUID().replaceAll("-", ""), "hex").toString("base64url");
  const token = `${Buffer.from(endpoint.replaceAll("-", ""), "hex").toString("base64url")}.${secret}`;
  const sql = await database();
  try {
    await sql`insert into tool_applications (id, company_id, name, type) values (${application}, ${company.id}, 'Cards', 'mcp_http')`;
    await sql`insert into tool_connections (id, company_id, application_id, name, transport, uid)
      values (${connection}, ${company.id}, ${application}, 'Cards', 'mcp_remote', ${connection})`;
    await sql`insert into chat_endpoints (id, company_id, connection_id, provider, public_id, assigned_agent_id)
      values (${endpoint}, ${company.id}, ${connection}, 'imessage-photon', ${randomUUID()}, ${idle.id})`;
    await sql`insert into chat_sdk_state (company_id, endpoint_id, state_key, version, value)
      values (${company.id}, ${endpoint}, ${`link-preview:${secret}`}, 1, ${sql.json({ schema: 1, kind: "issue", eyebrow: "FAIR-1",
        title: "Which gate key?", subtitle: "Paperclip task", status: "In Review", actionRequired: true,
        destinationPath: "/issues/FAIR-1", previewExpiresAt: new Date(Date.now() + 600_000).toISOString() })})`;
  } finally {
    await sql.end();
  }
  const png = await (await request.get(`/p/${token}/card.png`)).body();
  fs.writeFileSync(info.outputPath("card-in-review-needs-person.png"), png);
  const sharp = createRequire(path.resolve("server/package.json"))("sharp");
  const { data, info: size } = await sharp(png).raw().toBuffer({ resolveWithObject: true });
  // The pill says "In Review", nine letters: its dot sits here.
  const at = (120 * size.width + 946) * size.channels;
  expect(`#${[data[at], data[at + 1], data[at + 2]].map((v: number) => v.toString(16).padStart(2, "0")).join("")}`).toBe("#ef4444");
  expect(await (await request.get(`/p/${token}`)).text()).toContain('<meta property="og:description" content="In Review · Paperclip task" />');

  // The cards the server makes follow the sign the app shows, through a question and its answer.
  const { createDb } = await import("../../packages/db/src/client.js");
  const { mintPhotonLinkPreviewUrl } = await import("../../server/src/services/photon/link-preview-cards.js");
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const db = createDb(config.database.connectionString);
  const asked = await create("Choose the flowers");
  const question = await json(await request.post(`/api/issues/${asked.id}/interactions`, { data: QUESTION }));
  const dot = async (pill: string) => {
    const link = await mintPhotonLinkPreviewUrl(db, { companyId: company.id, endpointId: endpoint, assignedAgentId: idle.id,
      baseUrl: baseURL, url: `${baseURL}/issues/${asked.identifier}` });
    const card = new URL(link).pathname;
    expect.soft(await (await request.get(card)).text(), `the words of the ${pill} card`).toContain(`content="${pill} ·`);
    const image = await (await request.get(`${card}/card.png`)).body();
    fs.writeFileSync(info.outputPath(`card-made-${pill.replace(" ", "-")}.png`), image);
    const pixels = await sharp(image).raw().toBuffer({ resolveWithObject: true });
    // The pill is as wide as its words need, and ends at the same place; its dot sits 30 points in.
    const x = 1116 - Math.max(150, pill.length * 14 + 74) + 30;
    const offset = (120 * pixels.info.width + x) * pixels.info.channels;
    return `#${[0, 1, 2].map((n) => pixels.data[offset + n]!.toString(16).padStart(2, "0")).join("")}`;
  };
  expect.soft(await dot("Todo"), "a to-do task with a question").toBe("#eab308");
  await patch(asked, { status: "in_review" });
  expect.soft(await dot("In Review"), "a task in review with a question").toBe("#ef4444");
  // Stored as in progress with no run at work: the app shows it in review, waiting for the answer.
  const seeded = await database();
  try {
    await seeded`update issues set status = 'in_progress', assignee_agent_id = ${idle.id}
      where company_id = ${company.id} and id = ${asked.id}`;
  } finally {
    await seeded.end();
  }
  expect((await json(await request.get(`/api/issues/${asked.id}`))).displayStatus).toBe("in_review");
  expect.soft(await dot("In Review"), "a task shown in review for its question").toBe("#ef4444");
  await json(await request.post(`/api/issues/${asked.id}/interactions/${question.id}/respond`,
    { data: { answers: [{ questionId: "day", optionIds: ["mon"] }] } }));
  expect.soft(await dot("In Progress"), "the same task once the question is answered").toBe("#3b82f6");
});
