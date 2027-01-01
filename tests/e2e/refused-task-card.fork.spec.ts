import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import http from "node:http";
import type { AddressInfo } from "node:net";
import { expect, test, type APIResponse, type Locator, type Page, type Route } from "@playwright/test";
import {
  agents, closeRegisteredClients, companies, companyMemberships, completionContracts, createDb,
  heartbeatRuns, issues, nativeRunResults, statusDecisions, workAssessments,
} from "../../packages/db/src/index.ts";

type Db = ReturnType<typeof createDb>;
const userId = "local-board";

async function withDb(seed: (db: Db) => Promise<void>) {
  const config = JSON.parse(await readFile(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const db = createDb(config.database.connectionString);
  try {
    await seed(db);
  } finally {
    await closeRegisteredClients(config.database.connectionString, { scope: "database" });
  }
}

async function seedCompany(db: Db, companyId: string, issuePrefix: string) {
  await db.insert(companies).values({ id: companyId, name: "Refusal " + issuePrefix, issuePrefix, defaultDecisionOwnerUserId: userId });
  await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner", status: "active" });
}

// Seed a completed turn, including the real decision → assessment → result
// links. Only the decision clock is backdated; the open page gets no mutation.
async function seedRefusal(db: Db, companyId: string, issuePrefix: string, due: number) {
  const agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
  const contractId = randomUUID(), resultId = randomUUID(), assessmentId = randomUUID();
  const appliedAt = new Date(due - 60 * 60_000);
  const unblockDescriptor = { owner: "board" as const, action: "The AI provider refused this work. Write on the task what to change, or choose another model and then write. The task goes on from there." };
  await db.insert(agents).values({ companyId, id: agentId, name: "Report writer", role: "engineer", status: "idle", adapterType: "process" });
  await db.insert(issues).values({ companyId, id: issueId, title: "Prepare the weekly report", identifier: issuePrefix + "-1",
    status: "blocked", createdByAgentId: agentId, assigneeAgentId: agentId, responsibleUserId: userId,
    blockedTransitionAt: appliedAt, unblockDescriptor });
  await db.insert(completionContracts).values({ companyId, issueId, id: contractId, revision: 1, schemaVersion: "1", policyVersion: "1",
    risk: "low", completionAuthority: "agent", incompleteCriteriaPolicy: "block", contractJson: {}, canonicalSha256: contractId,
    createdByActorType: "agent", createdByActorId: agentId });
  await db.insert(heartbeatRuns).values({ companyId, agentId, id: runId, nativeIssueId: issueId, runtimeMode: "native",
    completionContractId: contractId, status: "failed", finishedAt: appliedAt });
  await db.insert(nativeRunResults).values({ companyId, issueId, runId, id: resultId, completionContractId: contractId,
    serverFingerprint: resultId, schemaStatus: "accepted", resultJson: {}, canonicalSha256: resultId });
  await db.insert(workAssessments).values({ companyId, issueId, runId, id: assessmentId, contractId, resultId, triggerKind: "run",
    triggerActorCompanyId: companyId, priorIssueStatus: "in_progress", priorStatusVersion: 1, policyVersion: "1",
    assessmentJson: {}, inputDigest: assessmentId });
  await db.insert(statusDecisions).values({ companyId, issueId, runId, assessmentId, decisionVersion: 1, policyVersion: "1",
    fromStatus: "in_progress", toStatus: "blocked", reasonCode: "provider_policy_refusal", decisionJson: { unblockDescriptor },
    decisionDigest: randomUUID(), applicationState: "applied", createdAt: appliedAt, appliedAt });
}

const COMPANIES = process.env.PAPERCLIP_E2E_REFUSAL_COMPANIES!.split(",");
const MINUTE_MS = 60_000;
/** How long after the hour an open page may take, on a busy test machine too. */
const PROMPT_MS = 8_000;

// Only the real server can expire a snooze or the refusal hour. Move the
// browser clock instead for long delays in transit and unanswered reads.
const until = (time: number) => new Promise<void>((resolve) => {
  setTimeout(resolve, Math.max(0, time - Date.now())); // test-budget:allow-sleep: bracket the real server's expiry, not a browser timer.
});

/** One open page. Every time here is by the server's clock. */
interface Flow {
  page: Page;
  badge: Locator;
  companyId: string;
  /** When the refused task's hour ends. */
  due: number;
  /** Whether the page reads the Inbox or its number. */
  isRead: (url: URL) => boolean;
  /** When it read. */
  reads: number[];
  /** The person puts something else away in another window, so this page reads again. */
  readAgain: () => Promise<void>;
  /** Let the page read that the card comes at `at`. Returns the check that it has the card then, without a reload. */
  hears: (at?: number) => Promise<(from?: number) => Promise<void>>;
}

interface FlowOptions { clockAheadMs?: number; dueInMs?: number; path?: "decisions" | "issues" | "issues?view=needs_attention"; endsInInbox?: boolean; movableClock?: boolean }

async function openPage(page: Page, url: string, clockAheadMs: number, movableClock: boolean) {
  if (movableClock) await page.clock.install();
  else await page.addInitScript((aheadMs) => {
    const RealDate = Date;
    // Only the clock is wrong. The page's stopwatch, performance.now(), runs as on a real computer.
    window.Date = class extends RealDate {
      constructor(...args: unknown[]) { super(...(args.length ? args : [RealDate.now() + aheadMs]) as [number]); }
      static override now() { return RealDate.now() + aheadMs; }
    } as DateConstructor;
  }, clockAheadMs);
  await page.goto(url);
}

async function runFlow(page: Page, width: number, companyId: string, due: number, onInbox: boolean, run: (flow: Flow) => Promise<void>) {
  const badge = page.getByRole("navigation", { name: width === 393 ? "Mobile navigation" : "Workspace navigation" })
    .getByRole("link", { name: /^Inbox\b/ }).locator('[data-slot="badge"], [data-slot="mobile-nav-badge"]');
  const card = page.locator("[data-attention-card]").filter({ hasText: "Prepare the weekly report" });
  const attention = `/api/companies/${companyId}/attention`;
  const isRead = (url: URL) => url.pathname === attention || ["/summary", "/tasks"].some((part) => url.pathname === attention + part);
  const reads: number[] = [];
  page.on("request", (request) => { if (isRead(new URL(request.url()))) reads.push(Date.now()); });
  const readAgain = async () => {
    const put = await page.request.post(`/api/companies/${companyId}/inbox-dismissals`, { data: { itemKey: `attention:${randomUUID()}` } });
    expect(put.ok()).toBe(true);
  };
  const hears: Flow["hears"] = async (at = due) => {
    const timeOrigin = await page.evaluate(() => performance.timeOrigin);
    let told = false;
    const answer = page.waitForResponse(async (response) => isRead(new URL(response.url())) && response.ok()
      && (await response.json()).nextSnoozeAt === new Date(at).toISOString(), { timeout: Math.max(1, at - Date.now()) }).then(() => { told = true; });
    // A page that has just opened may not hear the first event yet.
    while (!told) {
      await readAgain();
      await Promise.race([answer, until(Date.now() + 1_000)]);
    }
    await expect(card).toHaveCount(0);
    await expect(badge).toBeHidden();
    expect(Date.now(), "told before the hour").toBeLessThan(at);
    return async (from = at) => {
      const seen: Record<string, number> = {};
      const expected: Record<string, Locator> = onInbox ? { card, number: badge } : { number: badge };
      for (const [what, locator] of Object.entries(expected)) {
        await expect(locator, what).toBeVisible({ timeout: Math.max(1, from + PROMPT_MS - Date.now()) });
        seen[what] = Date.now() - at;
        expect(seen[what], `${what} not before its time`).toBeGreaterThanOrEqual(0);
      }
      await expect(badge).toHaveText("1");
      expect(await page.evaluate(() => performance.timeOrigin), "no reload").toBe(timeOrigin);
      test.info().annotations.push({ type: `ms after the hour, ${width}px`,
        description: JSON.stringify({ ...seen, reads: reads.map((time) => time - at) }) });
    };
  };
  await run({ page, badge, companyId, due, isRead, reads, readAgain, hears });
}

/** More failed runs than the History shows at once. */
async function seedOlderRuns(companyId: string) {
  await withDb(async (db) => {
    const task = (await db.select().from(issues)).find((issue) => issue.companyId === companyId && issue.title === "Prepare the weekly report");
    await db.insert(heartbeatRuns).values(Array.from({ length: 105 }, (_, index) => ({ companyId, agentId: task!.createdByAgentId!, status: "failed",
      scopeKind: "issue", issueId: task!.id, contextSnapshot: { issueId: task!.id }, finishedAt: new Date(Date.now() - (index + 1) * MINUTE_MS) })));
  });
}

/** A way to the real server that keeps its replies to some GETs back. They hold a connection of the browser, as a slow
 * server's do. A reply that Playwright holds doesn't. */
async function holdReplies(server: string, held: (url: URL) => boolean) {
  let count = 0;
  const way = http.createServer((request, response) => {
    const url = new URL(request.url!, server);
    if (held(url)) { count += 1; return; }
    request.pipe(http.request(url, { method: request.method, headers: request.headers }, (reply) => {
      response.writeHead(reply.statusCode!, reply.headers);
      reply.pipe(response);
    }).on("error", () => response.destroy()));
  });
  await new Promise<void>((resolve) => { way.listen(0, "127.0.0.1", resolve); });
  return { origin: `http://127.0.0.1:${(way.address() as AddressInfo).port}`, count: () => count,
    close: () => { way.closeAllConnections(); way.close(); } };
}

let companiesTaken = 0;
/** An agent's task is refused while its person has a page open: on a computer and on a phone at once, each in its own company. */
function flow(name: string, { clockAheadMs = 0, dueInMs = 8_000, path = "decisions", endsInInbox = path === "decisions", movableClock = false }: FlowOptions, run: (flow: Flow) => Promise<void>) {
  const firstCompany = companiesTaken;
  companiesTaken += 2;
  test(name, async ({ browser }) => {
    const windows = await Promise.all([1280, 393].map(async (width, index) => ({ width, companyId: COMPANIES[firstCompany + index]!,
      prefix: `R${"FG"[Math.floor((firstCompany + index) / 26)]}${String.fromCharCode(65 + (firstCompany + index) % 26)}`, page: await browser.newPage({ viewport: { width, height: 844 } }) })));
    await withDb(async (db) => { for (const { companyId, prefix } of windows) await seedCompany(db, companyId, prefix); });
    await Promise.all(windows.map(async ({ page, prefix }) => {
      await openPage(page, `/${prefix}/${path}`, clockAheadMs, movableClock);
      await expect(page.getByRole("link", { name: /^Inbox\b/ }).first()).toBeVisible({ timeout: 25_000 });
      if (path === "decisions") await expect(page.getByText(/^You[’']re caught up\./)).toBeVisible({ timeout: 25_000 });
    }));
    const due = Date.now() + dueInMs;
    await withDb(async (db) => { for (const { companyId, prefix } of windows) await seedRefusal(db, companyId, prefix, due); });
    const results = await Promise.allSettled(windows.map(({ width, page, companyId }) => runFlow(page, width, companyId, due, endsInInbox, run)
      .catch((error: Error) => { throw new Error(`${width}px: ${error.message}`, { cause: error }); })));
    await Promise.all(windows.map(({ page }) => page.close()));
    const failed = results.flatMap((result) => result.status === "rejected" ? [(result.reason as Error).message] : []);
    expect(failed.join("\n\n")).toBe("");
  });
}

flow("the open Inbox and its number receive a still refused task at the hour", {}, async ({ hears }) => {
  const arrives = await hears();
  await arrives();
});

for (const [clock, clockAheadMs] of [["0.3 seconds ahead", 300], ["10 minutes ahead", 10 * MINUTE_MS], ["10 minutes behind", -10 * MINUTE_MS]] as const) {
  flow(`they receive it at the hour on a computer whose clock is ${clock}`, { clockAheadMs }, async ({ hears }) => {
    const arrives = await hears();
    await arrives();
  });
}

flow("they don't read again before the hour on a clock an hour ahead", { clockAheadMs: 60 * MINUTE_MS, dueInMs: 20_000 }, async ({ due, reads, hears }) => {
  const arrives = await hears();
  await until(due - 500);
  // A page that has just opened may read twice. After that it's quiet.
  expect(reads.filter((at) => at > due - 12_000).length, "reads in the last seconds before the hour").toBe(0);
  await arrives();
});

flow("they receive it when a read is under way as the hour ends", {}, async ({ page, due, isRead, readAgain, hears }) => {
  let hold = false, held = 0;
  await page.route(isRead, async (route) => {
    const holds = hold && Date.now() < due;
    const response = await route.fetch();
    if (holds) { held += 1; await until(due + 3_000); }
    await route.fulfill({ response });
  });
  const arrives = await hears();
  await until(due - 1_500);
  hold = true;
  await readAgain();
  await arrives();
  expect(held, "reads under way").toBeGreaterThan(0);
});

flow("another page receives the number when it was told two seconds before the hour, on a clock 0.3 seconds ahead", { clockAheadMs: 300, path: "issues" }, async ({ due, hears }) => {
  await until(due - 2_000);
  const arrives = await hears();
  await arrives();
});

flow("another page receives the number when the first answer after the hour is still the saved one from before", { path: "issues" }, async ({ page, due, isRead, hears }) => {
  let saved: string | null = null, handedOutAgain = false;
  await page.route(isRead, async (route) => {
    if (saved && !handedOutAgain && Date.now() >= due - 1_000) {
      handedOutAgain = true;
      return route.fulfill({ contentType: "application/json", body: saved });
    }
    const response = await route.fetch();
    saved = await response.text();
    await route.fulfill({ response });
  });
  const arrives = await hears();
  await arrives();
  expect(handedOutAgain).toBe(true);
});

flow("another page receives the number when it was told by an answer twelve seconds old, on a clock 10 minutes behind", { clockAheadMs: -10 * MINUTE_MS, dueInMs: 20_000, path: "issues" }, async ({ page, companyId, due, isRead, readAgain, hears }) => {
  // The server hands a saved number out for up to a minute. The page can't see its age in it.
  let saved = "";
  await page.route(isRead, async (route) => {
    if (Date.now() >= due) return route.continue();
    await until(due - 8_000);
    await route.fulfill({ response: await route.fetch(), body: saved });
  });
  await readAgain();
  saved = await (await page.request.get(`/api/companies/${companyId}/attention/summary`)).text();
  const arrives = await hears();
  await arrives();
});

flow("they receive it when the read at the hour fails and the server is back 10 seconds later", {}, async ({ page, due, isRead, reads, hears }) => {
  const back = due + 10_000;
  const down = (time: number) => time >= due - 1_000 && time < back;
  await page.route(isRead, async (route) => {
    // After this error the client itself tries only twice more. Without any answer at all it tries for 30 seconds.
    if (down(Date.now())) return route.fulfill({ status: 500, contentType: "application/json", body: '{"error":"Internal server error"}' });
    await route.continue();
  });
  const arrives = await hears();
  await arrives(back);
  expect(reads.filter(down).length, "reads while the server is down").toBeLessThanOrEqual(8);
});

for (const [who, path] of [["they receive it", "decisions"], ["the tasks that need attention receive the number", "issues?view=needs_attention"]] as const) {
  flow(`${who} when the read at the hour gets no answer at all`, { path, movableClock: true }, async ({ page, due, isRead, hears }) => {
    let lost = false;
    await page.route(isRead, async (route) => {
      if (!lost && Date.now() >= due - 1_000) { lost = true; return; }
      await route.continue();
    });
    const arrives = await hears();
    await expect.poll(() => lost).toBe(true);
    await until(due);
    await page.clock.runFor(17_000);
    await arrives(Date.now());
  });
}

flow("the Inbox receives it when it was opened just before the hour and its very first read gets no answer at all", { path: "issues", endsInInbox: true, movableClock: true }, async ({ page, companyId, due, hears }) => {
  // The page knows the hour from another one's number. The Inbox itself has never had an answer.
  let lost = 0;
  await page.route((url) => url.pathname === `/api/companies/${companyId}/attention`, async (route) => {
    if (lost === 0) { lost += 1; return; }
    await route.continue();
  });
  const arrives = await hears();
  await until(due - 2_000);
  await page.getByRole("link", { name: /^Inbox\b/ }).filter({ visible: true }).first().click();
  await expect.poll(() => lost).toBe(1);
  await until(due);
  await page.clock.runFor(17_000);
  await arrives(Date.now());
});

flow("the Inbox receives it when its number never gets an answer again and its own first read is lost", { path: "issues", endsInInbox: true, movableClock: true }, async ({ page, companyId, due, hears, readAgain }) => {
  const path = `/api/companies/${companyId}/attention`;
  const arrives = await hears();
  let numbers = 0, lists = 0;
  await page.route((url) => url.pathname === path + "/summary", () => { numbers += 1; });
  await readAgain();
  await expect.poll(() => numbers).toBe(1);
  await page.route((url) => url.pathname === path, async (route) => {
    lists += 1;
    if (lists > 1) await route.continue();
  });
  // The number's spare read is already on its way when the list needs one.
  await page.clock.runFor(18_000);
  await expect.poll(() => numbers).toBe(2);
  await page.getByRole("link", { name: /^Inbox\b/ }).filter({ visible: true }).first().click();
  await expect.poll(() => lists).toBe(1);
  await until(due);
  await page.clock.runFor(19_000);
  await arrives(Date.now());
});

// Keep the two replies in transit independently. The count starts on Tasks;
// after navigation the Inbox must make progress on its own list.
for (const beforeHour of [false, true]) {
  flow(beforeHour ? "a list from before the hour arrives after the new number"
    : "the first healthy list is only five seconds old when the number is seventeen seconds late",
  { path: "issues", endsInInbox: true, movableClock: true, dueInMs: beforeHour ? 15_000 : 8_000 }, async ({ page, companyId, due, hears, readAgain, badge }) => {
    const arrives = await hears();
    const path = `/api/companies/${companyId}/attention`;
    let number: Route | undefined;
    await page.route((url) => url.pathname === path + "/summary", async (route) => {
      if (!beforeHour && Date.now() < due) return route.continue();
      number ??= route;
    });
    if (beforeHour) await readAgain();
    await expect.poll(() => !!number, { intervals: [100] }).toBe(true);
    const held = beforeHour ? undefined : await number!.fetch();
    if (!beforeHour) await page.clock.runFor(12_000);

    let lists = 0;
    let first: { route: Route; response: APIResponse } | undefined;
    await page.route((url) => url.pathname === path, async (route) => {
      lists += 1;
      if (lists === 1) first = { route, response: await route.fetch() };
      else if (beforeHour || lists > 2) await route.continue(); // Lose only a premature replacement.
    });
    await page.getByRole("link", { name: /^Inbox\b/ }).filter({ visible: true }).first().click();
    await expect.poll(() => !!first).toBe(true);
    const list = await first!.response.json();
    expect(list.deskBadgeCount).toBe(beforeHour ? 0 : 1);
    if (beforeHour) {
      expect(list.nextSnoozeAt).toBe(new Date(due).toISOString());
      await until(due); // test-budget:allow-sleep: the live server must cross the hour between the two reads.
    } else {
      await page.clock.runFor(6_000);
    }
    const summary = held ?? await number!.fetch();
    expect((await summary.json()).deskBadgeCount).toBe(1);
    await number!.fulfill({ response: summary });
    await expect(badge).toHaveText("1");
    await first!.route.fulfill({ response: first!.response });
    await arrives(Date.now());
    if (beforeHour) expect(lists).toBeGreaterThan(1);
    else expect(lists).toBe(1);
  });
}

flow("the Inbox receives it when each of its reads takes longer than three minutes", { path: "issues", endsInInbox: true, movableClock: true }, async ({ page, companyId, due, hears }) => {
  const pending: Route[] = [];
  await page.route((url) => url.pathname === `/api/companies/${companyId}/attention`, (route) => { pending.push(route); });
  const arrives = await hears();
  await until(due - 2_000);
  await page.getByRole("link", { name: /^Inbox\b/ }).filter({ visible: true }).first().click();
  await expect.poll(() => pending.length).toBe(1);
  await until(due);
  const first = await pending[0]!.fetch();
  await page.clock.runFor(190_000);
  await expect.poll(() => pending.length).toBeGreaterThanOrEqual(3);
  // Only the original answer has arrived. No replacement can rescue it.
  await pending[0]!.fulfill({ response: first });
  await arrives(Date.now());
});

flow("older runs arrive while the Inbox and its number have had no answer for a minute", { path: "issues", endsInInbox: false, movableClock: true }, async ({ page, companyId, isRead }) => {
  await seedOlderRuns(companyId);
  const { origin, pathname } = new URL(page.url());
  const way = await holdReplies(origin, isRead);
  try {
    await page.goto(way.origin + pathname);
    await page.getByRole("link", { name: /^Inbox\b/ }).filter({ visible: true }).first().click();
    await expect.poll(way.count).toBe(2);
    await page.locator('a[href*="folder=history"]').filter({ visible: true }).first().click();
    const rows = page.locator(".inbox-run-table tbody tr");
    const older = page.getByRole("button", { name: "Show older runs" });
    await expect(older).toBeVisible();
    const shown = await rows.count();
    for (const pause of [18_000, 35_000, 35_000]) {
      await page.clock.runFor(pause);
      await expect.poll(way.count, "another try").toBeGreaterThan(2);
    }
    await older.click();
    await expect.poll(() => rows.count()).toBeGreaterThan(shown);
  } finally {
    way.close();
  }
});

flow("older runs that the person asks for stay when another read joins a lost one", { dueInMs: 15_000, endsInInbox: false, movableClock: true }, async ({ page, companyId, due, isRead, hears }) => {
  await seedOlderRuns(companyId);
  await page.goto(`${page.url()}?folder=history`);
  const rows = page.locator(".inbox-run-table tbody tr");
  const older = page.getByRole("button", { name: "Show older runs" });
  await expect(older).toBeVisible();
  const shown = await rows.count();
  let olderRead: Route | undefined;
  await page.route((url) => url.pathname.endsWith("/attention/run-history") && url.searchParams.has("at"), (route) => {
    olderRead = route;
  });
  let lost = false;
  await page.route(isRead, async (route) => {
    if (!lost && Date.now() >= due) { lost = true; return; }
    await route.continue();
  });
  const arrives = await hears();
  await until(due);
  await expect.poll(() => lost).toBe(true);
  await page.clock.runFor(15_500);
  await older.click();
  await expect.poll(() => !!olderRead).toBe(true);
  await page.clock.runFor(3_000);
  await arrives(Date.now());
  await olderRead!.continue();
  await expect.poll(() => rows.count()).toBeGreaterThan(shown);
  await expect(older).toBeHidden();
});

flow("a card that the person put off comes back at its time", { dueInMs: -MINUTE_MS }, async ({ page, companyId, hears }) => {
  const feed = await (await page.request.get(`/api/companies/${companyId}/attention?view=mine&all=true`)).json();
  const item = feed.items.find((entry: { sourceKind: string }) => entry.sourceKind === "blocker_attention");
  const back = Date.now() + 8_000;
  const closed = await page.request.post(`/api/companies/${companyId}/attention/blocker_attention/${item.subject.id}/close`, {
    data: { mode: "snooze", until: new Date(back).toISOString(), fingerprint: item.changeFingerprint } });
  expect(closed.ok()).toBe(true);
  const arrives = await hears(back);
  await arrives();
});
