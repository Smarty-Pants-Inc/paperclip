import { fork, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { agents, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { asc, eq, inArray, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";

// Two servers, each a process of its own, share one line of waiting runs (PAPERCLIP_SERVER_RUNS_WAIT_IN_LINE=true) and three places.
// Then one of them ends, at once or in order. Real queue, claim, delivery worker, lease, PostgreSQL and agent processes.
const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("the line of waiting runs with two servers", () => {
  const PLACES = 3;
  let pg: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined, db: Db, dir: string;
  const servers: ChildProcess[] = [];
  beforeAll(async () => {
    pg = await startEmbeddedPostgresTestDatabase("paperclip-line-two-servers");
    db = createDb(pg.connectionString, { maxConnections: 4 });
    await db.insert(authUsers).values({ id: "person", name: "Person", email: "person@example.invalid", createdAt: new Date(), updatedAt: new Date() });
    dir = mkdtempSync(join(tmpdir(), "line-"));
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterEach(async () => {
    await Promise.all(servers.splice(0).map(async server => { if (server.exitCode === null && server.signalCode === null) { const gone = once(server, "exit"); server.kill("SIGKILL"); await gone; } }));
    await db.execute(sql`truncate table companies restart identity cascade`);
  }, 30_000);
  afterAll(async () => { await db?.$client.end(); await pg?.cleanup(); if (dir) rmSync(dir, { recursive: true, force: true }); });

  async function server(places = PLACES) {
    const child = fork(fileURLToPath(new URL("../../__tests__/fixtures/line-server.fork.ts", import.meta.url)), [], {
      execArgv: ["--import", fileURLToPath(new URL("../../../node_modules/tsx/dist/loader.mjs", import.meta.url))], stdio: ["ignore", "ignore", "inherit", "ipc"],
      env: { ...process.env, LINE_SERVER_DATABASE_URL: pg!.connectionString, PAPERCLIP_CROSS_PROCESS_WORK: "true", PAPERCLIP_SERVER_ROLE: "controller", HEARTBEAT_SCHEDULER_ENABLED: "true",
        PAPERCLIP_SERVER_MAX_RUNNING_RUNS: String(places), PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS: String(places), PAPERCLIP_SERVER_RUNS_WAIT_IN_LINE: "true",
        PAPERCLIP_CONTROLLER_LEASE_TTL_MS: "6000" } });
    servers.push(child);
    const [{ bootId }] = await Promise.race([once(child, "message"), once(child, "exit").then(() => { throw new Error("the server ended before it was ready"); })]) as [{ bootId: string }];
    return { child, bootId };
  }

  it.each(["is killed", "ends in order"])("keeps the order, the places and every run when one server %s", async how => {
    const log = join(dir, how.replaceAll(" ", "-"));
    const [company] = await db.insert(companies).values({ name: "Team", issuePrefix: how === "is killed" ? "LK" : "LO", defaultResponsibleUserId: "person" }).returning();
    await db.insert(companyMemberships).values({ companyId: company!.id, principalType: "user", principalId: "person", status: "active", membershipRole: "owner" });
    // Every agent takes one run at a time, writes down which one, and works for a moment.
    const agent = async (name: string) => (await db.insert(agents).values({ companyId: company!.id, name, role: "engineer", status: "idle", adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", `require("fs").appendFileSync(${JSON.stringify(log)},process.env.PAPERCLIP_RUN_ID+"\\n");setTimeout(()=>{},700)`], cwd: process.cwd() },
      runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } }).returning())[0]!;
    const start = Date.now() - 3_600_000, line: string[] = [], critical: string[] = [];
    const put = async (agentId: string, at: number, priority: string) => {
      const [task] = await db.insert(issues).values({ companyId: company!.id, title: "Task", status: "todo", priority, assigneeAgentId: agentId, responsibleUserId: "person" }).returning();
      return (await db.insert(heartbeatRuns).values({ companyId: company!.id, agentId, status: "queued", issueId: task!.id, responsibleUserId: "person", createdAt: new Date(start + at * 1_000),
        invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId: task!.id, taskId: task!.id, wakeReason: "issue_assigned" } }).returning())[0]!.id;
    };
    const workers = await Promise.all(Array.from({ length: 6 }, (_, n) => agent(`Worker ${n}`))), urgent = await Promise.all(Array.from({ length: 6 }, (_, n) => agent(`Urgent ${n}`)));
    for (let n = 0; n < 24; n++) line.push(await put(workers[n % 6]!.id, n, "medium"));
    for (let n = 0; n < 12; n++) critical.push(await put(urgent[n % 6]!.id, 100 + n, "critical"));
    const all = [...line, ...critical];
    const rows = () => db.select().from(heartbeatRuns).where(inArray(heartbeatRuns.id, all)).orderBy(asc(heartbeatRuns.startedAt));

    const [stays, ends] = await Promise.all([server(), server()]);
    const ended = once(ends.child, "exit");
    // Both have work, and the one that will end holds a run whose agent works already.
    await expect.poll(async () => { const begun = (await rows()).filter(run => run.startedAt); return begun.length >= 12 && [stays, ends].every(one => begun.some(run => run.status === "running" && run.controllerBootId === one.bootId && run.processPid !== null)); },
      { timeout: 90_000, interval: 20 }).toBe(true);
    if (how === "is killed") ends.child.kill("SIGKILL"); else ends.child.send("stop");
    await ended;
    // What it worked on: only that may break off. (Whether it is repeated is not the matter of the line.) The other server takes over once the lease is over.
    const held = (await rows()).filter(run => run.status === "running" && run.controllerBootId === ends.bootId);
    const before = (await rows()).filter(run => run.startedAt).length;
    expect(before).toBeLessThan(all.length);
    await expect.poll(async () => (await rows()).filter(run => ["queued", "running"].includes(run.status)).length, { timeout: 180_000, interval: 250 }).toBe(0);

    const done = await rows(), kind = (id: string) => line.includes(id) ? "line" : "critical";
    const everyRun = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, company!.id));
    const most = Math.max(...everyRun.filter(run => run.startedAt).map(at => everyRun.filter(run => run.startedAt && run.startedAt <= at.startedAt! && (!run.finishedAt || run.finishedAt > at.startedAt!)).length));
    const lost = done.filter(run => run.status !== "succeeded"), order = done.map(run => run.id);
    process.stdout.write(`LINE ${JSON.stringify({ how, before, by: [stays, ends].map(one => done.filter(run => run.controllerBootId === one.bootId).length), most, lost: lost.slice(0, 4).map(run => [run.status, run.errorCode, run.error?.slice(0, 200)]), lostCount: lost.length, held: held.map(run => run.processPid !== null),
      kinds: order.map(id => kind(id) === "line" ? "L" : "c").join(""), line: order.filter(id => kind(id) === "line").map(id => line.indexOf(id)), critical: order.filter(id => kind(id) === "critical").map(id => critical.indexOf(id)),
      others: everyRun.length - all.length })}\n`);
    // No place too many, none started twice, and only what the killed server worked on broke off.
    expect(most).toBeLessThanOrEqual(PLACES);
    expect(readFileSync(log, "utf8").trim().split("\n").filter((id, at, ids) => ids.indexOf(id) !== at)).toEqual([]);
    expect(lost.map(run => run.id).filter(id => !held.some(run => run.id === id))).toEqual([]);
    // By age within each kind. Two servers ask at the same moment, so a run can be passed by as many as there are places.
    for (const ids of [line, critical]) order.filter(id => ids.includes(id)).forEach((id, at) => expect(Math.abs(ids.indexOf(id) - at)).toBeLessThanOrEqual(PLACES));
    // Neither kind waits for the other to end.
    const half = order.slice(0, 2 * critical.length).filter(id => kind(id) === "critical").length;
    expect(half).toBeGreaterThanOrEqual(critical.length / 2);
    expect(half).toBeLessThan(critical.length + 1);
    expect(order.slice(0, 12).filter(id => kind(id) === "line").length).toBeGreaterThanOrEqual(4);
  }, 360_000);

  // Each server reads the line for itself. What the other one has started since then counts all the same.
  it("an agent with a long line gets no second place from the other server while an agent with nothing at work waits", async () => {
    const [company] = await db.insert(companies).values({ name: "Team", issuePrefix: "LL", defaultResponsibleUserId: "person" }).returning(), start = Date.now() - 3_600_000;
    await db.insert(companyMemberships).values({ companyId: company!.id, principalType: "user", principalId: "person", status: "active", membershipRole: "owner" });
    const crew = await db.insert(agents).values(Array.from({ length: 22 }, (_, n) => ({ companyId: company!.id, name: n === 0 ? "Long" : `Agent ${n}`, role: "engineer", status: "idle", adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", "setTimeout(()=>{},700)"], cwd: process.cwd() }, runtimeConfig: { heartbeat: { maxConcurrentRuns: 20 } } }))).returning();
    const put = async (agentId: string, at: number) => {
      const [task] = await db.insert(issues).values({ companyId: company!.id, title: "Task", status: "todo", assigneeAgentId: agentId, responsibleUserId: "person" }).returning();
      await db.insert(heartbeatRuns).values({ companyId: company!.id, agentId, status: "queued", issueId: task!.id, responsibleUserId: "person", createdAt: new Date(start + at * 1_000),
        invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId: task!.id, taskId: task!.id, wakeReason: "issue_assigned" } });
    };
    for (let n = 0; n < 24; n++) await put(crew[0]!.id, n);
    for (let n = 0; n < 42; n++) await put(crew[1 + n % 21]!.id, 100 + n);
    await Promise.all([server(6), server(6)]);
    const rows = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, company!.id)).orderBy(asc(heartbeatRuns.startedAt));
    // The task of a run that is at work is done with it, so nothing carries it on.
    const finish = async (active: Awaited<ReturnType<typeof rows>>) => {
      const tasks = active.flatMap(run => run.status === "running" && run.issueId ? [run.issueId] : []);
      if (tasks.length) await db.update(issues).set({ status: "done", completedAt: new Date() }).where(inArray(issues.id, tasks));
      return active.length;
    };
    await expect.poll(async () => finish((await rows()).filter(run => ["queued", "running"].includes(run.status))), { timeout: 240_000, interval: 100 }).toBe(0);
    const done = (await rows()).filter(run => run.startedAt), name = (id: string) => crew.find(agent => agent.id === id)!.name, at = (run: typeof done[number]) => run.startedAt!.getTime();
    // A second between two moments is no order: a start is written down a little before it is certain.
    const works = (agentId: string, moment: number, margin: number) => done.some(run => run.agentId === agentId && at(run) < moment + margin && run.finishedAt!.getTime() > moment - margin);
    const second = done.filter(run => done.some(own => own.id !== run.id && own.agentId === run.agentId && at(own) <= at(run) && own.finishedAt!.getTime() > at(run) + 100)
      && crew.some(agent => agent.id !== run.agentId && !works(agent.id, at(run), 1_000) && done.some(waits => waits.agentId === agent.id && at(waits) > at(run) + 1_000)));
    process.stdout.write(`LONG LINE ${JSON.stringify({ servers: [...new Set(done.map(run => run.controllerBootId))].map(id => done.filter(run => run.controllerBootId === id).length), first: done.slice(0, 12).map(run => name(run.agentId)), second: second.map(run => `${name(run.agentId)} +${at(run) - at(done[0]!)}, its others ${done.filter(own => own.id !== run.id && own.agentId === run.agentId && at(own) <= at(run) && own.finishedAt!.getTime() > at(run)).map(own => `+${at(own) - at(done[0]!)} to +${own.finishedAt!.getTime() - at(done[0]!)}`)}`) })}\n`);
    expect(new Set(done.map(run => run.controllerBootId)).size, "both servers have started some").toBe(2);
    expect(new Set(done.slice(0, 6).map(run => run.agentId)).size, "the first places go to as many agents").toBe(6);
    // The two can still meet: a run is written down as started a little before its place is certain. That is one now and then; without the
    // count at the agent's turn it is nearly one for every other agent.
    expect(second.length, second.map(run => name(run.agentId)).join()).toBeLessThanOrEqual(3);
  }, 360_000);
});
