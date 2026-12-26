import { randomUUID } from "node:crypto";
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
      const chip = node.classList.contains("status-chip");
      const colour = /--status-task-(?:icon-)?([a-z_]+)/.exec(node.getAttribute("style") ?? "")?.[1] ?? "";
      const label = (chip ? node.textContent : node.getAttribute("aria-label")) ?? "";
      // A chip paints a covered wait in the running hue.
      return { colour: chip && label.startsWith("Blocked · ") ? "in_queue" : colour, label };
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

    // A task that names the five (Related tasks), and a sub-task of each (the parent pill and the ancestors).
    const hub = await create({ title: "Run the fair", description: all.map((task) => task.identifier).join(" and ") });
    const children = {} as Record<Ask, Task>;
    for (const title of Object.keys(ASKS) as Ask[]) children[title] = await create({ title: `Note for: ${title}`, parentId: tasks[title].id });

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
      const [attachedRow] = await sql`select id from record_requirements where record_id = ${record.id}`;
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
    // Before the tasks are filed under a responsibility, they are its loose work.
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

    // One sub-task's page for each task: its parent pill.
    for (const title of Object.keys(ASKS) as Ask[]) {
      const page = await (await context()).newPage();
      await openLive(page, `/${prefix}/issues/${children[title].identifier}`);
      await openProperties(page);
      const row = page.locator("[data-property-row]").filter({ hasText: /^Parent/ }).first();
      const read = async () => signs(row, { [title]: tasks[title] } as unknown as Asked);
      (seen["parent pill"] ??= {})[title] = (await read())[title]!;
      await page.evaluate(() => { (window as any).__notReloaded = true; });
      if (title === "Pick the day") await picture(page, info, `${device}-parent-pill-asked`);
      open.push({ name: `parent pill: ${title}`, page, read });
    }
    expect.soft(seen["parent pill"], `parent pill, ${device}`).toEqual(expected);

    // One level further down, the Tasks panel lists the task among the ancestors.
    for (const title of Object.keys(ASKS) as Ask[]) {
      const step = await create({ title: `Step for: ${title}`, parentId: children[title].id });
      const page = await (await context()).newPage();
      await openLive(page, `/${prefix}/issues/${step.identifier}`);
      await openProperties(page);
      await page.getByRole("button", { name: "Open a new tab" }).first().click();
      await page.getByRole("option", { name: /^Tasks/ }).or(page.getByRole("menuitem", { name: /^Tasks/ })).first().click();
      const list = page.getByRole("list", { name: "Ancestor tasks, root to parent" });
      await expect(list).toBeVisible({ timeout: 30_000 });
      const read = async () => signs(list, { [title]: tasks[title] } as unknown as Asked);
      (seen.ancestors ??= {})[title] = (await read())[title]!;
      await page.evaluate(() => { (window as any).__notReloaded = true; });
      if (title === "Pick the day") await picture(page, info, `${device}-ancestors-asked`);
      open.push({ name: `ancestors: ${title}`, page, read });
    }
    expect.soft(seen.ancestors, `ancestors, ${device}`).toEqual(expected);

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
    note("ancestors", await Promise.all(Object.values(children).map(async (child) => (await get(`/api/issues/${child.id}`)).ancestors[0])));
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

    // The person answers all four, with every view still open. None of them is reloaded.
    await post(`/api/issues/${tasks["Pick the day"].id}/interactions/${question.id}/respond`, { answers: [{ questionId: "day", optionIds: ["mon"] }] });
    await patch(tasks["Send the offer"], { status: "todo", unblockDescriptor: null });
    await post(`/api/approvals/${approval.id}/approve`, {});
    await patch(tasks["Check the draft"], { status: "done" });
    const answered: Record<string, Record<string, string>> = {};
    for (const { name, page, read } of open) {
      await page.bringToFront();
      const red = async () => Object.entries(await read()).filter(([, value]) => value.startsWith("red")).map(([title]) => title);
      await expect.soft.poll(red, { message: `${name}: still red after the answers`, timeout: 30_000 }).toEqual([]);
      answered[name] = await read();
      // "No red" must not pass because the rows are gone. A finished task leaves some lists, and the profile is cut short.
      const rows = Object.values(answered[name]!);
      const shown = rows.filter((value) => value !== "no sign").length;
      expect.soft(shown, `${name}: the rows are still there`).toBeGreaterThanOrEqual(name === "profile" ? 3 : Math.ceil(rows.length * 0.8));
      const running = answered[name]!["Print the menus"];
      if (running !== undefined && (name !== "profile" || running !== "no sign")) expect.soft(running, `${name}: running work stays blue`).toBe(BLUE);
      expect.soft(await page.evaluate(() => (window as any).__notReloaded), `${name} was not reloaded`).toBe(true);
      await picture(page, info, `${device}-${name.replace(/[^a-z-]+/gi, "-")}-answered`);
      await page.context().close();
    }
    fs.writeFileSync(info.outputPath(`${device}-lists-answered.json`), JSON.stringify(answered, null, 2));

    await patch(worked, { status: "cancelled" });
    await flags({ enableRecords: false, enableStatusCards: false, enableResponsibilities: false });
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
