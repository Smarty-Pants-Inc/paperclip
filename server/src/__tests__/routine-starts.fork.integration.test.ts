import { randomUUID } from "node:crypto";
import { rmSync, writeFileSync } from "node:fs";
import path from "node:path";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { authUsers, companyMemberships, issues, projectAccessMembers, projects, routineRuns, routineTriggers, userCompanyPreferences } from "@paperclipai/db";
import type { RoutineStart, RoutineStartActivity, RoutineStartList } from "@paperclipai/shared";
import { boardAuthService } from "../services/board-auth.js";
import { ensureHumanRoleDefaultGrants } from "../services/principal-access-compatibility.js";
import { getEmbeddedPostgresTestSupport } from "./helpers/embedded-postgres.js";
import { processAgent, startServer, until, type Json, type Server } from "./helpers/moved-task-server.js";

// The list of what starts by itself, on the real server as its own process. Events come in over HTTP with a webhook's
// key, and the server's own scheduler starts the times. People read the list with keys of their own. Written straight
// into the database: these people, a private project, and runs of earlier days, which no route can make.
const support = await getEmbeddedPostgresTestSupport();
const NOTHING = { new_task: 0, added: 0, skipped: 0, could_not_start: 0, rejected: 0 };
const HOUR = 3_600_000;

describe.skipIf(!support.supported)("the list of what starts by itself, on the running server", () => {
  let server: Server;
  let companyId: string;
  let projectId: string;
  let agentId: string;
  /** The agent works for as long as this file exists, so a task stays open while a case needs it. */
  let busy: string;
  const keys: Record<string, string> = {};

  async function person(name: string, membershipRole: string | null) {
    const userId = `${name}-${randomUUID()}`;
    const now = new Date();
    await server.db.insert(authUsers).values({ id: userId, name, email: `${userId}@example.test`, createdAt: now, updatedAt: now });
    if (membershipRole) {
      await server.db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole, status: "active" });
      await ensureHumanRoleDefaultGrants(server.db, { companyId, principalId: userId, membershipRole, grantedByUserId: null });
    }
    keys[name] = (await boardAuthService(server.db).createNamedBoardApiKey({ userId, name: "test" })).token;
    return userId;
  }

  beforeAll(async () => {
    server = await startServer();
    companyId = (await server.api<Json>("create company", "POST", "/companies", { name: "What starts by itself" })).id;
    projectId = (await server.api<Json>("create project", "POST", `/companies/${companyId}/projects`, { name: "Open" })).id;
    busy = path.join(server.agentDir, "busy");
    agentId = await processAgent(server, companyId, "Starter", `while [ -e '${busy}' ]; do sleep 0.1; done; echo worked`, 5);
  }, 600_000);
  afterAll(async () => { await server?.stop(); }, 120_000);

  async function send(method: string, url: string, body?: unknown, key?: string) {
    const response = await fetch(url.startsWith("http") ? url : `${server.base}/api${url}`, { method,
      headers: { "content-type": "application/json", ...(key ? { authorization: `Bearer ${key}` } : {}) }, body: body === undefined ? undefined : JSON.stringify(body) });
    const text = await response.text();
    return { status: response.status, body: (text ? JSON.parse(text) : null) as any };
  }
  async function list(name?: string, timeZone = "UTC") {
    const read = await send("GET", `/companies/${companyId}/routine-starts?timeZone=${encodeURIComponent(timeZone)}`, undefined, name && keys[name]);
    expect(read.status, JSON.stringify(read.body)).toBe(200);
    return read.body as RoutineStartList;
  }
  const rowOf = async (routineId: string, name?: string, timeZone?: string) => (await list(name, timeZone)).rows.find((row) => row.id === routineId)!;
  const activityUrl = (startId: string, query = "") => `/companies/${companyId}/routine-starts/${startId}/activity?timeZone=UTC${query}`;
  async function activity(startId: string, query?: string, name?: string) {
    const read = await send("GET", activityUrl(startId, query), undefined, name && keys[name]);
    expect(read.status, JSON.stringify(read.body)).toBe(200);
    return read.body as RoutineStartActivity;
  }

  async function routine(title: string, more: Json = {}) {
    return (await server.api<Json>("create routine", "POST", `/companies/${companyId}/routines`, { title, description: "Look at it.", projectId, assigneeAgentId: agentId, ...more })).id as string;
  }
  async function webhook(routineId: string, body: Json = {}) {
    const { trigger, secretMaterial } = await server.api<Json>("add webhook", "POST", `/routines/${routineId}/triggers`, { kind: "webhook", signingMode: "app_webhook", ...body });
    return { id: trigger.id as string, event: (value: Json, key = secretMaterial.webhookSecret) => send("POST", secretMaterial.webhookUrl, value, key) };
  }
  /** Runs of an earlier moment, as the server would have left them. */
  const past = (routineId: string, triggerId: string, at: Date, values: Json = {}) =>
    ({ companyId, routineId, triggerId, source: "webhook", status: "skipped", failureReason: "paused", triggeredAt: at, createdAt: at, ...values });
  const setUpAt = (triggerId: string, at: Date) => server.db.update(routineTriggers).set({ createdAt: at }).where(eq(routineTriggers.id, triggerId));
  const today = (start: RoutineStart) => start.days.at(-1)!.counts;

  it("shows a webhook's events with what became of each, and who sent them", async () => {
    writeFileSync(busy, "");
    const routineId = await routine("Orders");
    const shop = await webhook(routineId, { label: "Online shop" });
    expect((await shop.event({ order: 1 })).status).toBe(202);
    expect((await shop.event({ order: 1 })).status).toBe(202);
    expect((await shop.event({ order: 1 }, "wrong key")).status).toBe(401);
    expect((await shop.event({ order: 1 }, "wrong key")).status).toBe(401);
    const skipping = await routine("One at a time", { concurrencyPolicy: "skip_if_active" });
    const second = await webhook(skipping);
    expect((await second.event({ order: 2 })).status).toBe(202);
    expect((await second.event({ order: 2 })).status).toBe(202);
    await server.db.insert(routineRuns).values(past(skipping, second.id, new Date(), { status: "failed", failureReason: "No agent could take it" }));

    const row = await rowOf(routineId);
    expect(row).toMatchObject({ kind: "routine", title: "Orders", status: "active", agent: { id: agentId, name: "Starter" }, canChange: true });
    expect(row.starts).toEqual([expect.objectContaining({ id: shop.id, kind: "event", sender: "Online shop", enabled: true, setupPending: false, schedule: null, canChange: true,
      last: { at: expect.any(String), result: "rejected" } })]);
    expect(today(row.starts[0]!)).toEqual({ ...NOTHING, new_task: 1, added: 1, rejected: 2 });
    expect(row.starts[0]!.days.slice(0, 6).map((day) => day.counts)).toEqual([null, null, null, null, null, null]);
    expect(today((await rowOf(skipping)).starts[0]!)).toEqual({ ...NOTHING, new_task: 1, skipped: 1, could_not_start: 1 });

    const seen = await activity(shop.id);
    expect(seen.items.map((item) => [item.result, item.reason, item.task?.title])).toEqual([["added", null, "Orders"], ["new_task", null, "Orders"]]);
    expect(seen.items[0]!.task!.id).toBe(seen.items[1]!.task!.id);
    expect(seen.rejected).toMatchObject({ count: 2 });
    expect((await activity(second.id)).items.map((item) => [item.result, item.reason, item.task !== null]).sort()).toEqual([
      ["could_not_start", "No agent could take it", false], ["new_task", null, true], ["skipped", "already_running", true]]);

    // An event that gets through after the rejected ones is the last result again.
    expect((await shop.event({ order: 3 })).status).toBe(202);
    expect((await rowOf(routineId)).starts[0]!.last!.result).toBe("new_task");
    rmSync(busy);
  }, 120_000);

  it("shows a time that the server's scheduler started, beside the same routine's event", async () => {
    const routineId = await routine("Numbers of the day");
    const { trigger } = await server.api<Json>("add schedule", "POST", `/routines/${routineId}/triggers`, { kind: "schedule", cronExpression: "0 6 1 1 *", timezone: "America/New_York" });
    await server.db.update(routineTriggers).set({ nextRunAt: new Date(Date.now() - 1000) }).where(eq(routineTriggers.id, trigger.id));
    // Adding a trigger makes the scheduler look at its times again.
    const hook = await webhook(routineId, { enabled: false });
    const row = await until("the schedule's run", async () => { const now = await rowOf(routineId); return now.starts[0]!.last ? now : null; }, 90_000);
    expect(row.starts).toEqual([
      expect.objectContaining({ id: trigger.id, kind: "time", sender: null, enabled: true, last: { at: expect.any(String), result: "new_task" },
        schedule: { cronExpression: "0 6 1 1 *", timezone: "America/New_York", nextRunAt: expect.any(String) } }),
      expect.objectContaining({ id: hook.id, kind: "event", sender: null, enabled: false, last: null }),
    ]);
    expect(today(row.starts[0]!)).toEqual({ ...NOTHING, new_task: 1 });
    expect(today(row.starts[1]!)).toEqual(NOTHING);
    expect((await activity(trigger.id)).items).toEqual([expect.objectContaining({ result: "new_task", task: expect.objectContaining({ title: "Numbers of the day" }) })]);
  }, 120_000);

  it("holds every routine in use, with only what starts by itself", async () => {
    const byHand = await routine("By hand only");
    await server.api("add api trigger", "POST", `/routines/${byHand}/triggers`, { kind: "api" });
    const removed = await routine("Webhook removed");
    const gone = await webhook(removed);
    await server.api("remove webhook", "PATCH", `/routine-triggers/${gone.id}`, { archived: true });
    const archived = await routine("Archived");
    const old = await webhook(archived);
    await server.api("archive", "PATCH", `/routines/${archived}`, { status: "archived" });
    const paused = await routine("Paused", { status: "paused" });
    const { rows } = await list();
    expect(rows.find((row) => row.id === byHand)).toMatchObject({ starts: [] });
    expect(rows.find((row) => row.id === removed)).toMatchObject({ starts: [] });
    expect(rows.find((row) => row.id === archived)).toBeUndefined();
    expect(rows.find((row) => row.id === paused)).toMatchObject({ status: "paused" });
    for (const id of [gone.id, old.id, randomUUID()]) expect((await send("GET", activityUrl(id))).status).toBe(404);
  }, 60_000);

  it("counts by the reader's own calendar day, and leaves days before the set-up blank", async () => {
    const routineId = await routine("Calendar");
    const hook = await webhook(routineId);
    const now = Date.now();
    await setUpAt(hook.id, new Date(now - 72 * HOUR));
    const at = new Date(now - 30 * HOUR);
    await server.db.insert(routineRuns).values([past(routineId, hook.id, at), past(routineId, hook.id, new Date(now - 200 * HOUR))]);
    // Twenty-five hours lie between these two, so the same moment falls on two different days.
    for (const timeZone of ["Pacific/Kiritimati", "Pacific/Pago_Pago", "America/New_York"]) {
      const local = (moment: number) => new Date(moment).toLocaleDateString("en-CA", { timeZone });
      const read = await list(undefined, timeZone);
      const [start] = read.rows.find((row) => row.id === routineId)!.starts;
      expect(read.days).toHaveLength(7);
      expect(read.days.at(-1)).toBe(local(now));
      for (const { day, counts } of start!.days) {
        expect(counts, `${timeZone} ${day}`).toEqual(day < local(now - 72 * HOUR) ? null : { ...NOTHING, skipped: day === local(at.getTime()) ? 1 : 0 });
      }
    }
    expect((await send("GET", `/companies/${companyId}/routine-starts?timeZone=Mars/Base`)).status).toBe(422);
    expect((await send("GET", activityUrl(hook.id, "&day=2020-01-01"))).status).toBe(400);
  }, 60_000);

  it("counts a busy day in full, and pages through all of it once", async () => {
    const routineId = await routine("Busy");
    const hook = await webhook(routineId);
    const { days } = await list();
    const noon = Date.parse(`${days[4]}T12:00:00Z`);
    await setUpAt(hook.id, new Date(noon - 12 * HOUR));
    // Several share a moment, so a page can end between two of the same time.
    await server.db.insert(routineRuns).values(Array.from({ length: 450 }, (_, n) => past(routineId, hook.id, new Date(noon + Math.floor(n / 7) * 1000))));
    const [start] = (await rowOf(routineId)).starts;
    expect(start!.days[4]!.counts).toEqual({ ...NOTHING, skipped: 450 });
    const seen: string[] = [];
    let cursor: string | null = "";
    for (let pages = 0; cursor !== null && pages < 5; pages++) {
      const page: RoutineStartActivity = await activity(hook.id, `&day=${days[4]}&limit=200${cursor ? `&cursor=${encodeURIComponent(cursor)}` : ""}`);
      seen.push(...page.items.map((item) => item.id));
      cursor = page.nextCursor;
    }
    expect(seen).toHaveLength(450);
    expect(new Set(seen).size).toBe(450);
  }, 60_000);

  it("shows nothing of a task to somebody who can't open it, and lets nobody in from outside", async () => {
    const member = await person("member", "owner");
    await person("colleague", "operator");
    await person("outsider", null);
    const [hidden] = await server.db.insert(projects).values({ companyId, name: "Hidden", status: "in_progress", visibility: "private" }).returning();
    await server.db.insert(projectAccessMembers).values({ companyId, projectId: hidden!.id, subjectType: "user", subjectId: member });
    const routineId = await routine("Applications", { projectId: hidden!.id, concurrencyPolicy: "always_enqueue" });
    const hook = await webhook(routineId, { label: "Jobs" });
    const taskId = (await hook.event({ from: "somebody" })).body.linkedIssueId as string;
    const deleted = (await hook.event({ from: "somebody else" })).body.linkedIssueId as string;

    expect((await send("GET", `/issues/${taskId}`, undefined, keys.colleague)).status).not.toBe(200);
    const [forMember, forColleague] = [await rowOf(routineId, "member"), await rowOf(routineId, "colleague")];
    expect(today(forMember.starts[0]!)).toEqual({ ...NOTHING, new_task: 2 });
    expect(forMember.starts[0]!.last!.result).toBe("new_task");
    expect((await activity(hook.id, "", "member")).items.map((item) => item.task!.id).sort()).toEqual([taskId, deleted].sort());
    // The routine itself is on the page as it is today; nothing says that anything came in.
    expect(forColleague.starts[0]).toMatchObject({ sender: "Jobs", last: null });
    expect(today(forColleague.starts[0]!)).toEqual(NOTHING);
    expect(await activity(hook.id, "", "colleague")).toMatchObject({ items: [], rejected: null, nextCursor: null });

    // A deleted task can't be asked any more who could open it, so its event shows to nobody.
    await server.db.update(routineRuns).set({ linkedIssueId: null, status: "issue_created" }).where(eq(routineRuns.linkedIssueId, deleted));
    expect(today((await rowOf(routineId, "colleague")).starts[0]!)).toEqual(NOTHING);
    expect(today((await rowOf(routineId, "member")).starts[0]!)).toEqual({ ...NOTHING, new_task: 1 });
    await server.db.update(issues).set({ hiddenAt: new Date() }).where(eq(issues.id, taskId));
    expect(today((await rowOf(routineId, "member")).starts[0]!)).toEqual(NOTHING);

    const agentKey = (await server.api<Json>("create agent key", "POST", `/agents/${agentId}/keys`, { name: "test" })).token;
    for (const url of [`/companies/${companyId}/routine-starts`, activityUrl(hook.id)]) {
      expect((await send("GET", url, undefined, keys.outsider)).status).toBe(403);
      expect((await send("GET", url, undefined, agentKey)).status).toBe(403);
    }
    // Another company's start is not found, by somebody who may read this company.
    const other = (await server.api<Json>("create company", "POST", "/companies", { name: "Another" })).id as string;
    expect((await send("GET", `/companies/${other}/routine-starts/${hook.id}/activity`)).status).toBe(404);
  }, 90_000);

  it("says what each person may switch, as the route that switches it decides", async () => {
    await person("operator", "operator");
    await person("viewer", "viewer");
    const boss = await person("boss", "owner");
    const mainAgent = await processAgent(server, companyId, "Boss's own", "echo worked");
    await server.db.insert(userCompanyPreferences).values({ userId: boss, companyId, primaryAgentId: mainAgent });
    // The company's first agent is the local operator's main agent, so this one is nobody's.
    const anyones = await processAgent(server, companyId, "Anyone's", "echo worked");
    const shared = await webhook(await routine("Shared", { assigneeAgentId: anyones }));
    const personal = await webhook(await routine("Personal", { assigneeAgentId: mainAgent }));
    for (const [name, wanted] of [["boss", [true, true]], ["operator", [true, false]], ["viewer", [false, false]]] as const) {
      const { rows } = await list(name);
      const starts = rows.flatMap((row) => row.starts.map((start) => ({ ...start, row: row.canChange })));
      for (const [index, hook] of [shared, personal].entries()) {
        const start = starts.find((item) => item.id === hook.id)!;
        const answer = await send("PATCH", `/routine-triggers/${hook.id}`, { enabled: true }, keys[name]);
        expect([name, start.canChange, start.row, answer.status], JSON.stringify(answer.body.error)).toEqual([name, wanted[index], wanted[index], wanted[index] ? 200 : 403]);
      }
    }
  }, 60_000);

  it("reads a week of a busy company without going through its history", async () => {
    const routineId = await routine("History");
    const hook = await webhook(routineId);
    await setUpAt(hook.id, new Date(Date.now() - 400 * 24 * HOUR));
    await server.db.execute(sql`insert into routine_runs (company_id, routine_id, trigger_id, source, status, failure_reason, triggered_at, created_at)
      select ${companyId}::uuid, ${routineId}::uuid, ${hook.id}::uuid, 'webhook', 'skipped', 'paused', at, at
      from generate_series(now() - interval '300 days', now() - interval '10 days', interval '5 minutes') at`);
    await server.db.execute(sql`analyze routine_runs`);
    const began = performance.now();
    const [start] = (await rowOf(routineId)).starts;
    expect(start!.days.map((day) => day.counts)).toEqual(Array(7).fill(NOTHING));
    expect(start!.last).toMatchObject({ result: "skipped" });
    process.stdout.write(`the list over 83,000 older runs: ${Math.round(performance.now() - began)} ms\n`);
  }, 60_000);
});
