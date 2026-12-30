import { execFileSync } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test, type APIRequestContext, type Locator, type Page, type TestInfo } from "@playwright/test";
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
    .then((socket) => socket.waitForEvent("framereceived", { predicate: (frame) => String(frame.payload).includes("live.subscribed"), timeout: 60_000 }));
  await page.goto(url);
  await subscribed;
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
    const work = await create("An asker's own task", { projectId: null });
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

  await card(of("19"), QUESTION);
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
