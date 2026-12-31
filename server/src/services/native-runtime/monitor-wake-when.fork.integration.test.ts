import { randomUUID } from "node:crypto";
import { createServer } from "node:http";
import { readFile } from "node:fs/promises";
import express from "express";
import request from "supertest";
import { renderPaperclipWakePrompt } from "@paperclipai/adapter-utils/server-utils";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issues, issueTreeHolds,
  subscribeDatabaseWork, type Db,
} from "@paperclipai/db";
import { issueExecutionMonitorPolicySchema } from "@paperclipai/shared";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { actorMiddleware } from "../../middleware/auth.js";
import { errorHandler } from "../../middleware/error-handler.js";
import { headlessChannelsSchemasRoutes } from "../../routes/headless-channels-schemas.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { heartbeatService } from "../heartbeat.js";
import { buildPaperclipWakePayload } from "../heartbeat/run-preparation.js";
import { issueService } from "../issues.js";
import { readNativeMonitorDelivery, readNativeMonitorSource } from "./native-monitor-delivery.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";

describe("one-shot task events", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db, second: Db;
  // Have the real process worker finish its own disposable task before exiting.
  // Merely printing "done" leaves it open and causes a separate disposition-repair run.
  const finish = createServer(async (req, res) => {
    try {
      const runId = req.url!.slice(1);
      const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.id, runId),
        eq(heartbeatRuns.status, "running")));
      const issueId = run?.contextSnapshot?.issueId;
      if (req.method !== "POST" || !run || typeof issueId !== "string" || run.contextSnapshot?.wakeReason !== "issue_monitor_due")
        throw Error("Not an active monitor run");
      await issueService(db).update(issueId, { status: "done", actorAgentId: run.agentId, actorRunId: runId });
      res.end("done");
    } catch (error) {
      res.writeHead(400).end(String(error));
    }
  });
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("task-events-", { localOnly: true });
    db = createDb(database.connectionString);
    second = createDb(database.connectionString);
    await new Promise<void>(resolve => finish.listen(0, "127.0.0.1", resolve));
  });
  afterAll(async () => {
    try { if (db) await heartbeatService(db).drainActiveRunExecutions(); }
    finally { finish.close(); await database?.cleanup(); }
  }, 120_000);

  async function fixture(status: "in_progress" | "in_review" = "in_progress") {
    const companyId = randomUUID(), issueId: string = randomUUID(), agentId = randomUUID(), runId = randomUUID();
    const prefix = "T" + companyId.slice(0, 7).toUpperCase();
    const userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Tester", email: userId + "@example.test",
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Workshop", issuePrefix: prefix, defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner" });
    const address = finish.address();
    if (!address || typeof address === "string") throw Error("Expected a local port");
    const worker = `fetch("http://127.0.0.1:${address.port}/" + process.env.PAPERCLIP_RUN_ID, { method: "POST" })
      .then(async res => { if (!res.ok) throw Error(await res.text()); })`;
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", status: "active",
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
      adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", worker], cwd: process.cwd() } });
    await db.insert(issues).values({ companyId, id: issueId, title: "Check result", status, assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ companyId, id: runId, agentId, responsibleUserId: userId, nativeIssueId: issueId,
      runtimeMode: "native", status: "running", contextSnapshot: { issueId } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const authority = new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId, runId });
    const nextCheckAt = new Date(Date.now() + 86_400_000).toISOString();
    const call = (monitor: unknown, taskId = issueId, idempotencyKey = randomUUID()) =>
      authority.execute({ tool: "set_task_monitor", callId: randomUUID(), arguments: { taskId, idempotencyKey, monitor } });
    const book = (wakeWhen?: string[], notes = "Read the result.", taskId = issueId) =>
      call({ nextCheckAt, notes, ...(wakeWhen ? { wakeWhen } : {}) }, taskId);
    const add = async (number: number, fields: Partial<typeof issues.$inferInsert> = {}) => {
      const identifier = prefix + "-" + number;
      const [row] = await db.insert(issues).values({ companyId, title: "Work", status: "in_progress",
        identifier, issueNumber: number, ...fields }).returning();
      return { id: row!.id, name: identifier };
    };
    const read = async (id = issueId, conn = db) => (await conn.select().from(issues).where(eq(issues.id, id)))[0]!;
    const release = async () => {
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, issueId));
    };
    const wakes = () => db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.reason, "issue_monitor_due")));
    return { companyId, userId, agentId, issueId, runId, authority, add, read, release, wakes, nextCheckAt, call, book, prefix };
  }
  const close = (id: string, status = "done", conn = db) => issueService(conn).update(id, { status });

  it("requires the date, bounds names and keeps unsupported events with a date-only notice", async () => {
    const f = await fixture();
    const names = ["widgets#3", "team/widgets#4", "widgets@0123456789abcdef:build Linux"];
    expect(f.authority.definitions().find(t => t.name === "set_task_monitor")?.inputSchema)
      .toMatchObject({ properties: { monitor: { properties: { wakeWhen: { maxItems: 10 } } } } });
    await expect(f.call({ notes: "Check", wakeWhen: names })).rejects.toThrow();
    await expect(f.book(Array(11).fill(names[0]))).rejects.toThrow();
    await expect(f.book(["not a reference"])).rejects.toThrow();
    expect((await f.read()).monitorNextCheckAt).toBeNull();
    expect(await f.book(names)).toMatchObject({ monitor: { wakeWhen: names, nextCheckAt: f.nextCheckAt },
      notices: [expect.stringMatching(/only the date/i)] });
    expect((await f.read()).executionPolicy?.monitor).toMatchObject({ wakeWhen: names });
  });

  it("refuses to distinguish missing, private and foreign tasks; suggests only readable open names", async () => {
    const f = await fixture(), other = await fixture();
    const secret = await f.add(1, { visibility: "private" }), foreign = await other.add(1);
    const open = await f.add(2), done = await f.add(3, { status: "done" });
    const unavailable = [secret.name.toLowerCase(), foreign.name, f.prefix.toLowerCase() + "-99"];
    const notices = unavailable.map(name => `${name}: there's no such task, or you may not read it.`);
    expect(await f.book(unavailable)).toMatchObject({ notices: [...notices, "Nothing was booked."] });
    expect((await f.read()).monitorNextCheckAt).toBeNull();
    expect(await f.book([open.name, ...unavailable])).toMatchObject({ monitor: { wakeWhen: [open.name] }, notices });
    expect(await f.book(undefined, [secret.name, foreign.name, done.name, open.name].join(" ")))
      .toMatchObject({ notices: [`You name ${open.name}. To be woken when it closes, call again with wakeWhen: ["${open.name}"].`] });
    await close(open.id);
    expect((await f.read()).monitorNextCheckAt?.toISOString()).toBe(f.nextCheckAt);
  });

  it("omits closed tasks under the lock, including a simultaneous close; an empty replacement clears", async () => {
    const f = await fixture(), a = await f.add(1), b = await f.add(2, { status: "cancelled" });
    expect(await f.book([a.name, b.name])).toMatchObject({
      monitor: { wakeWhen: [a.name] }, notices: [expect.stringContaining(b.name + " was cancelled")] });
    let booking!: Promise<unknown>;
    await second.transaction(async tx => {
      await tx.update(issues).set({ status: "done" }).where(eq(issues.id, a.id));
      booking = f.book([a.name]);
      await vi.waitFor(async () => {
        const blocked = await tx.execute(sql`select pid from pg_stat_activity
          where pg_backend_pid() = any(pg_blocking_pids(pid))`);
        expect(blocked.length).toBeGreaterThan(0);
      }, { timeout: 3000 });
    });
    expect(await booking).toMatchObject({ notices: [a.name + " is done.", "Nothing was booked."] });
    expect((await f.read()).monitorNextCheckAt).toBeNull();
  });

  it.each(["done", "cancelled"])("advances the timer on a headless PATCH to %s", async status => {
    const f = await fixture(), source = await f.add(1);
    const app = express();
    app.use(express.json());
    app.use(actorMiddleware(db, { deploymentMode: "authenticated", resolveSession: async () => ({
      session: { id: randomUUID(), userId: f.userId },
      user: { id: f.userId, name: "Tester", email: f.userId + "@example.test" },
    }) }));
    app.use("/api", headlessChannelsSchemasRoutes(db, { deploymentMode: "authenticated" }));
    app.use(errorHandler);
    const patch = (status: string) => request(app).patch("/api/issues/" + source.id)
      .send({ labels: { stage: "check" }, status }).expect(200);
    await f.book([source.name]);
    await patch("in_progress");
    expect((await f.read()).monitorNextCheckAt?.toISOString()).toBe(f.nextCheckAt);
    await patch(status);
    expect((await f.read(source.id)).status).toBe(status);
    const moved = await f.read();
    expect(moved.monitorNextCheckAt!.getTime()).toBeLessThanOrEqual(Date.now());
    await f.release();
    await heartbeatService(db).tickIssueMonitors();
    const message = status === "done" ? source.name + " is done." : source.name + " was cancelled, so nothing more will come from it.";
    expect(await f.wakes()).toMatchObject([{ payload: { monitorEvent: message } }]);
  });

  it("changes the existing timer and notifies its queue in the closing transaction, never on rollback", async () => {
    const f = await fixture(), a = await f.add(1);
    await f.book([a.name]);
    const events: string[] = [];
    const stop = subscribeDatabaseWork(db, DELIVERY_QUEUES.issueMonitors, event => { events.push(event); });
    try {
      await expect(db.transaction(async tx => {
        await close(a.id, "done", tx as unknown as Db);
        const moved = await f.read(f.issueId, tx as unknown as Db);
        expect(moved.monitorNextCheckAt!.getTime()).toBeLessThanOrEqual(Date.now());
        expect(moved.executionPolicy?.monitor).toMatchObject({ nextCheckAt: moved.monitorNextCheckAt!.toISOString() });
        expect(moved.executionState?.monitor).toMatchObject({ nextCheckAt: moved.monitorNextCheckAt!.toISOString() });
        expect((await f.read(f.issueId, second)).monitorNextCheckAt?.toISOString()).toBe(f.nextCheckAt);
        throw Error("undo close");
      })).rejects.toThrow("undo close");
      expect((await f.read()).monitorNextCheckAt?.toISOString()).toBe(f.nextCheckAt);
      events.length = 0;
      await close(a.id);
      expect(events).toContain("settled");
    } finally { stop(); }
  });

  it.each(["in_progress", "in_review"] as const)("two servers close different tasks and race the scheduler after release (%s)", async status => {
    const f = await fixture(status), a = await f.add(1), b = await f.add(2);
    await f.book([a.name, b.name]);
    await Promise.all([close(a.id), close(b.id, "cancelled", second)]);
    const servers = [heartbeatService(db), heartbeatService(second)];
    const tick = () => Promise.all(servers.map(server => server.tickIssueMonitors()));
    await tick();
    expect(await f.wakes()).toHaveLength(0);
    expect((await f.read()).monitorNextCheckAt!.getTime()).toBeLessThanOrEqual(Date.now());
    await f.release();
    await tick();
    await tick();
    const wakes = await f.wakes();
    expect(wakes).toHaveLength(1);
    expect(wakes[0]!.runId).toBeTruthy();
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, wakes[0]!.runId!));
    const payload = await buildPaperclipWakePayload({ db, companyId: f.companyId, contextSnapshot: run!.contextSnapshot! });
    const prompt = renderPaperclipWakePrompt(payload);
    expect([a.name + " is done.", b.name + " was cancelled, so nothing more will come from it."]
      .filter(message => prompt.includes(message))).toHaveLength(1);
    expect(await f.read()).toMatchObject({ monitorNextCheckAt: null, monitorAttemptCount: 1 });
    expect(await readNativeMonitorDelivery(db, f)).toEqual({ wakeId: wakes[0]!.id, successorRunId: run!.id });
    expect(await readNativeMonitorSource(db, { ...f, runId: run!.id })).toBe(f.runId);
    await servers[0]!.drainActiveRunExecutions();
    const attempts = await db.select({ reason: agentWakeupRequests.reason }).from(heartbeatRuns)
      .leftJoin(agentWakeupRequests, eq(heartbeatRuns.wakeupRequestId, agentWakeupRequests.id))
      .where(and(eq(heartbeatRuns.companyId, f.companyId), sql`${heartbeatRuns.id} <> ${f.runId}`));
    expect(attempts).toEqual([{ reason: "issue_monitor_due" }]);
    expect((await f.read()).status).toBe("done");
  });

  it("replaces and clears the list, and tells a cancelled task from success", async () => {
    const f = await fixture(), a = await f.add(1), b = await f.add(2), c = await f.add(3);
    await f.book([a.name]);
    await f.book([b.name]);
    await close(a.id);
    expect((await f.read()).monitorNextCheckAt?.toISOString()).toBe(f.nextCheckAt);
    await f.call(null);
    await close(b.id);
    expect((await f.read()).monitorNextCheckAt).toBeNull();
    await f.book([c.name, "widgets#2"]);
    await close(c.id, "cancelled");
    await f.release();
    await heartbeatService(db).tickIssueMonitors();
    expect(await f.wakes()).toMatchObject([{ payload: { monitorEvent: c.name + " was cancelled, so nothing more will come from it." } }]);
  });

  it("does not advance held, paused, reassigned, blocked, closed or no-longer-readable checks", async () => {
    const f = await fixture(), a = await f.add(1);
    const [other] = await db.insert(agents).values({ companyId: f.companyId, name: "Other", adapterType: "process" }).returning();
    const parent = await f.add(2);
    const waiting = [];
    for (const fields of [{ status: "blocked" }, { status: "done" }, { status: "cancelled" },
      { assigneeAgentId: other!.id }, { parentId: parent.id }]) {
      const target = await f.add(10 + waiting.length, { assigneeAgentId: f.agentId });
      await f.book([a.name], "Check", target.id);
      await db.update(issues).set(fields).where(eq(issues.id, target.id));
      waiting.push(target.id);
    }
    await db.insert(issueTreeHolds).values({ companyId: f.companyId, mode: "pause", rootIssueId: parent.id });
    await close(a.id);
    for (const id of waiting) expect((await f.read(id)).monitorNextCheckAt?.toISOString()).toBe(f.nextCheckAt);
    const lateChange = await f.add(5), moved = await f.add(6, { assigneeAgentId: f.agentId });
    await f.book([lateChange.name], "Check", moved.id);
    await close(lateChange.id);
    expect((await f.read(moved.id)).monitorNextCheckAt!.getTime()).toBeLessThanOrEqual(Date.now());
    await db.update(issues).set({ assigneeAgentId: other!.id }).where(eq(issues.id, moved.id));
    await heartbeatService(db).tickIssueMonitors();
    expect(await f.wakes()).toHaveLength(0);
    const privateNow = await f.add(3), paused = await f.add(4);
    await f.book([privateNow.name, paused.name]);
    await db.update(issues).set({ visibility: "private" }).where(eq(issues.id, privateNow.id));
    await close(privateNow.id);
    expect((await f.read()).monitorNextCheckAt?.toISOString()).toBe(f.nextCheckAt);
    await db.update(agents).set({ status: "paused" }).where(eq(agents.id, f.agentId));
    await close(paused.id);
    expect((await f.read()).monitorNextCheckAt?.toISOString()).toBe(f.nextCheckAt);
  });

  it("a pre-event policy write loses the names but keeps the date as a working fallback", async () => {
    const f = await fixture(), a = await f.add(1);
    await f.book([a.name]);
    const prior = issueExecutionMonitorPolicySchema.pick({ nextCheckAt: true, notes: true, scheduledBy: true,
      kind: true, serviceName: true, externalRef: true, timeoutAt: true, maxAttempts: true, recoveryPolicy: true });
    const monitor = prior.parse((await f.read()).executionPolicy?.monitor);
    expect(monitor).not.toHaveProperty("wakeWhen");
    await db.update(issues).set({ executionPolicy: { monitor } }).where(eq(issues.id, f.issueId));
    await close(a.id);
    expect((await f.read()).monitorNextCheckAt?.toISOString()).toBe(f.nextCheckAt);
    await f.release();
    await heartbeatService(db).tickIssueMonitors(new Date(f.nextCheckAt));
    expect(await f.wakes()).toHaveLength(1);
  });

  // Optional private replay. Only service calls and synthetic rows reach the disposable database.
  const replayFile = process.env.MONITOR_REPLAY_TSV;
  if (replayFile) it("replays bookings and closures in last-turn order through two schedulers", async () => {
    const f = await fixture();
    const rows = (await readFile(replayFile, "utf8")).trim().split(/\r?\n/).slice(2).map(line => {
      const [, , , booked, tasks, , pulls, events, at] = line.split("\t");
      const closed = Array.from(events!.matchAll(/([A-Z]+-\d+) (done|cancelled)/g), m => m[1]!);
      const names = [...new Set([tasks!, pulls!].flatMap(field => field.split(" ")).filter(n => n !== "-")
        .concat(events!.match(/[\w.-]+#\d+/g) ?? []))];
      return { booked: Date.parse(booked!), names, closed, at: Date.parse(at!), target: randomUUID() };
    });
    const names = new Map<string, string>(), ends = new Map<string, number>();
    for (const row of rows) {
      for (const name of row.names) if (!name.includes("#")) names.set(name, randomUUID());
      // A row may give the last time among several events. Use the earliest known bound for each.
      for (const name of row.closed) ends.set(name, Math.min(ends.get(name) ?? Infinity, row.at));
    }
    await db.insert(issues).values([...names].map(([identifier, id]) => ({
      companyId: f.companyId, id, identifier, status: "in_progress", title: "Input",
    })));
    const held = randomUUID();
    await db.insert(issues).values([...rows.map(r => r.target), held].map(id => ({
      companyId: f.companyId, id, status: "in_progress", assigneeAgentId: f.agentId, title: "Check",
    })));
    await db.insert(issueTreeHolds).values({ companyId: f.companyId, rootIssueId: held, mode: "pause" });
    await f.book([[...ends.keys()][0]!], "Held", held);
    const timeline = [
      ...rows.map(row => ({ at: row.booked, act: () => f.book(row.names.length ? row.names : undefined, "Review", row.target) })),
      ...[...ends].map(([name, at], i) => ({ at, act: () => close(names.get(name)!, "done", i % 2 ? second : db) })),
    ].sort((a, b) => a.at - b.at);
    for (const event of timeline) await event.act();
    const expected = rows.filter(row => row.closed.length).map(row => row.target).sort();
    const due = await db.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, f.companyId),
      sql`${issues.monitorNextCheckAt} <= now()`));
    expect(due.map(row => row.id).sort()).toEqual(expected);
    await f.release();
    const servers = [heartbeatService(db), heartbeatService(second)];
    for (let page = 0; page <= Math.ceil(expected.length / 50); page++) {
      await Promise.all(servers.map(server => server.tickIssueMonitors()));
    }
    const wakes = await f.wakes();
    expect(wakes.map(w => w.payload?.issueId).sort()).toEqual(expected);
    const runIds = wakes.flatMap(w => w.runId ? [w.runId] : []);
    expect(new Set(runIds).size).toBe(expected.length);
    await servers[0]!.drainActiveRunExecutions();
    const runs = await db.select({ id: heartbeatRuns.id, started: heartbeatRuns.startedAt }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, f.companyId), sql`${heartbeatRuns.id} <> ${f.runId}`));
    expect(runs.map(run => run.id).sort()).toEqual(runIds.sort());
    expect(runs.filter(run => run.started)).toHaveLength(expected.length);
    const finished = await db.select({ id: issues.id }).from(issues)
      .where(and(eq(issues.companyId, f.companyId), eq(issues.assigneeAgentId, f.agentId), eq(issues.status, "done")));
    expect(finished.map(row => row.id).sort()).toEqual(expected);
    console.info({ bookings: rows.length, taskEvents: ends.size, expected: expected.length, wakes: wakes.length, started: runs.length });
  }, 600_000);
});
