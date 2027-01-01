// Fork: measure what signed-in board pages receive and what each delivery costs.
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { and, eq, sql } from "drizzle-orm";
import { WebSocket } from "ws";
import { afterAll, beforeAll, expect, it, onTestFinished } from "vitest";
import { agents, authUsers, companies, companyMemberships, databaseStatementCount,
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, instanceUserRoles, issues } from "@paperclipai/db";
import type { LiveEvent } from "@paperclipai/shared";
import { publishLiveEvent } from "../services/live-events.js";
import { idleWorkSnapshot, subscribeIdleWorkSettled } from "../services/task-admission.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
const companyId = randomUUID(), otherCompany = randomUUID();
const admin = randomUUID(), member = randomUUID();
const task = randomUUID(), hidden = randomUUID(), personal = randomUUID();
const privateRun = randomUUID(), run = randomUUID(), unbound = randomUUID(), companyRun = randomUUID(), foreign = randomUUID();
const agentId = randomUUID(), otherAgent = randomUUID();
const burstRuns = Array.from({ length: 5 }, () => ({ id: randomUUID(), issueId: randomUUID() }));
const previous = {
  BETTER_AUTH_SECRET: process.env.BETTER_AUTH_SECRET,
  PAPERCLIP_ISSUE_PRIVACY_MODE: process.env.PAPERCLIP_ISSUE_PRIVACY_MODE,
};

beforeAll(async () => {
  process.env.BETTER_AUTH_SECRET = randomUUID();
  process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = "enforce";
  server = await startRunnerApiTestServer({ humanSessions: true, liveEvents: true });
  const { db } = server;
  await db.insert(companies).values([companyId, otherCompany].map(id => ({
    id, name: "Board", issuePrefix: `BR${id.slice(0, 6)}`,
  })));
  await db.insert(authUsers).values([admin, member].map(id => ({
    id, name: "Reader", email: `${id}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date(),
  })));
  await db.insert(instanceUserRoles).values({ userId: admin, role: "instance_admin" });
  await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: member,
    status: "active", membershipRole: "viewer" });
  await db.insert(agents).values([
    { id: agentId, companyId, name: "Worker", adapterType: "process" },
    { id: otherAgent, companyId: otherCompany, name: "Other worker", adapterType: "process" },
  ]);
  await db.insert(issues).values([
    ...burstRuns.map(({ issueId }) => ({ id: issueId, companyId, title: "Streaming", responsibleUserId: admin })),
    { id: task, companyId, title: "Shared", responsibleUserId: admin },
    { id: hidden, companyId, title: "Private", responsibleUserId: admin, visibility: "private", privacyRootIssueId: hidden },
    { id: personal, companyId, title: "Personal", responsibleUserId: member, originKind: "responsibility_dashboard", originId: member },
  ]);
  await db.insert(heartbeatRuns).values([
    ...burstRuns.map(binding => ({ ...binding, companyId, agentId, scopeKind: "issue" as const, status: "running" })),
    { id: run, companyId, agentId, issueId: task, scopeKind: "issue", status: "running" },
    { id: privateRun, companyId, agentId, issueId: hidden, scopeKind: "issue", status: "running" },
    { id: unbound, companyId, agentId, scopeKind: "issue", status: "running" },
    { id: companyRun, companyId, agentId, scopeKind: "company", status: "running" },
    { id: foreign, companyId: otherCompany, agentId: otherAgent, scopeKind: "company", status: "running" },
  ]);
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

afterAll(async () => {
  await server?.close();
  for (const [key, value] of Object.entries(previous)) {
    if (value === undefined) delete process.env[key];
    else process.env[key] = value;
  }
});

async function page(userId: string) {
  const socket = new WebSocket(`${server.apiUrl.replace("http:", "ws:")}/api/companies/${companyId}/events/ws`, {
    headers: { origin: server.apiUrl, cookie: await server.humanSession(userId) },
  });
  onTestFinished(async () => {
    if (socket.readyState === WebSocket.CLOSED) return;
    const closed = once(socket, "close");
    socket.close();
    await closed;
  });
  await once(socket, "open");
  const subscribed = once(socket, "message");
  socket.send(JSON.stringify({ type: "live.interests", version: 1, revision: 1, runIds: [] }));
  expect(JSON.parse(String((await subscribed)[0])).type).toBe("live.subscribed");
  const events: LiveEvent[] = [];
  socket.on("message", data => events.push(JSON.parse(data.toString())));
  return { socket, events };
}

function progress(runId: string = run, issueId?: string) {
  return publishLiveEvent({ companyId, type: "heartbeat.run.progress", payload: {
    runId, agentId, ...(issueId ? { issueId } : {}),
  } });
}

// Publication starts delivery synchronously. After drain, a pong follows all
// queued frames, so a denial is observable without a timing assumption.
async function drain(...pages: Awaited<ReturnType<typeof page>>[]) {
  if (idleWorkSnapshot().active) await new Promise<void>(resolve => {
    const off = subscribeIdleWorkSettled(() => { off(); resolve(); });
  });
  await Promise.all(pages.map(async ({ socket }) => {
    const pong = once(socket, "pong");
    socket.ping();
    await pong;
  }));
}

it.each(["admin", "member"])("uses one statement for each %s event across two pages", async kind => {
  const user = kind === "admin" ? admin : member;
  const pages = [await page(user), await page(user)];
  const counts = [];
  for (const publish of [() => progress(), () => progress(run, task), () => progress()]) {
    const before = databaseStatementCount();
    const event = publish();
    await drain(...pages);
    counts.push(databaseStatementCount() - before);
    for (const p of pages) expect(p.events.splice(0)).toEqual([{ ...event, toastEligible: false }]);
  }
  const before = databaseStatementCount();
  const log = publishLiveEvent({ companyId, type: "heartbeat.run.log", payload: { runId: run, agentId, chunk: "output" } });
  await drain(...pages);
  counts.push(databaseStatementCount() - before);
  for (const p of pages) expect(p.events).toEqual([{ ...log, type: "heartbeat.run.activity",
    payload: { runId: run, agentId, lastOutputAt: log.createdAt } }]);
  expect(counts).toEqual([1, 1, 1, 1]);
}, 60_000);

it.each(["admin", "member"])("shares a %s read only within a queued set and binding", async kind => {
  const p = await page(kind === "admin" ? admin : member);
  const counts = [];
  for (const sameRun of [true, false]) {
    const before = databaseStatementCount();
    // A different person's navigation receipt starts the drain with no SQL
    // and no frame. All five events are queued before the next set opens.
    publishLiveEvent({ companyId, type: "activity.logged", payload: {
      action: "recent_tasks.recorded", entityType: "company", entityId: companyId,
      details: { userId: kind === "admin" ? member : admin },
    } });
    const events = burstRuns.map(({ id }) => progress(sameRun ? run : id));
    await drain(p);
    counts.push(databaseStatementCount() - before);
    expect(p.events.splice(0).map(e => e.id)).toEqual(events.map(e => e.id));
  }
  expect(counts).toEqual([1, 5]);
}, 60_000);

it("sees revocation before a queued set opens, even for events already waiting", async () => {
  const p = await page(member);
  const { db } = server;
  const first = progress();
  await drain(p);
  expect(p.events.splice(0).map(e => e.id)).toEqual([first.id]);

  // Hold the current delivery at the run lookup. Revoke in the same commit
  // that releases it, before the waiting events can open their own read set.
  const inFlight = await db.transaction(async tx => {
    await tx.execute(sql`lock table heartbeat_runs in access exclusive mode`);
    const current = progress();
    await expect.poll(async () => (await tx.execute(sql`select 1 from pg_locks
      where pid in (select pid from pg_stat_activity where datname = current_database()) and relation = 'heartbeat_runs'::regclass and not granted`)).length).toBeGreaterThan(0);
    for (let i = 0; i < 5; i++) progress();
    await tx.update(companyMemberships).set({ status: "suspended" })
      .where(and(eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalType, "user"),
        eq(companyMemberships.principalId, member)));
    return current;
  });
  await drain(p);
  expect(p.events.splice(0).filter(e => e.id !== inFlight.id)).toEqual([]);
  await db.update(companyMemberships).set({ status: "active" })
    .where(and(eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalType, "user"),
      eq(companyMemberships.principalId, member)));
  const restored = progress();
  await drain(p);
  expect(p.events.map(e => e.id)).toEqual([restored.id]);
}, 60_000);

it("keeps task-only notices private when a member loses admin rights", async () => {
  const p = await page(member);
  async function notice(issueId: string, allowed: boolean) {
    const event = publishLiveEvent({ companyId, type: "issue.queued_comments.updated", payload: { issueId } });
    await drain(p);
    expect(p.events.splice(0)).toEqual(allowed ? [{ ...event, toastEligible: false }] : []);
  }
  await notice(hidden, false);
  await server.db.insert(instanceUserRoles).values({ userId: member, role: "instance_admin" });
  await notice(hidden, true);
  await server.db.delete(instanceUserRoles).where(eq(instanceUserRoles.userId, member));
  await notice(hidden, false);
  await notice(task, true);
}, 60_000);

it("checks both tasks, company scope, personal visibility and revocation on existing sockets", async () => {
  const a = await page(admin), m = await page(member);
  const { db } = server;
  async function check(runId: string, issueId: string | undefined, forAdmin: boolean, forMember: boolean) {
    const event = progress(runId, issueId);
    await drain(a, m);
    const expected = [{ ...event, toastEligible: false }];
    expect(a.events.splice(0)).toEqual(forAdmin ? expected : []);
    expect(m.events.splice(0)).toEqual(forMember ? expected : []);
  }
  await check(run, undefined, true, true);
  await check(companyRun, undefined, true, true);
  await check(unbound, undefined, false, false);
  await check(foreign, task, false, false);
  await check(run, hidden, true, false);
  await check(run, personal, false, true);
  process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = "off";
  try {
    await check(privateRun, undefined, true, true);
    await check(run, personal, false, true);
  } finally {
    process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = "enforce";
  }
  await check(privateRun, task, true, false);
  await check(privateRun, undefined, true, false);
  await check(run, task, true, true);
  await db.update(companyMemberships).set({ status: "suspended" })
    .where(and(eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalType, "user"),
      eq(companyMemberships.principalId, member)));
  await check(run, task, true, false);
  await db.update(companyMemberships).set({ status: "active" })
    .where(and(eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalType, "user"),
      eq(companyMemberships.principalId, member)));
  await check(run, task, true, true);
  await db.delete(instanceUserRoles).where(eq(instanceUserRoles.userId, admin));
  await check(run, task, false, true);
  await db.insert(instanceUserRoles).values({ userId: admin, role: "instance_admin" });
  await check(run, task, true, true);
}, 60_000);
