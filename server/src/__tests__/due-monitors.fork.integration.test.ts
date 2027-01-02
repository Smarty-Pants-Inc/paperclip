import { createServer } from "node:http";
import express from "express";
import request from "supertest";
import { renderPaperclipWakePrompt } from "@paperclipai/adapter-utils/server-utils";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { startTaskDrain, stopTaskDrain } from "../services/task-admission.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueService } from "../services/issues.js";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { agentQueuedRunLine } from "../services/heartbeat/queued-run-line.js";
import { buildPaperclipWakePayload } from "../services/heartbeat/run-preparation.js";
import { randomUUID } from "node:crypto";
import { eq, inArray, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns,
  chatActions, chatEndpoints, toolApplications, toolConnections, issueComments, issues, type Db } from "@paperclipai/db";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

describe("due task monitors", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db;
  let second: Db, worker: string;
  // Only the external process waits. Each controller runs its normal dispatch,
  // execution and cleanup paths, with its own connection pool.
  function deferred<T>() {
    let resolve!: (value: T) => void;
    const promise = new Promise<T>(done => { resolve = done; });
    return { resolve, promise };
  }
  const gates = new Map<string, ReturnType<typeof deferred<boolean>>>();
  const openings = new Map<string, () => void>();
  const starts: string[] = [];
  const host = createServer(async (req, res) => {
    const id = req.url!.slice(1);
    starts.push(id);
    openings.get(id)?.();
    try {
      const fail = await gates.get(id)?.promise;
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id));
      if (!fail && run?.issueId) await issueService(db).update(run.issueId, {
        status: "done", actorAgentId: run.agentId, actorRunId: id,
      });
      res.writeHead(fail ? 500 : 200).end();
    } catch (error) {
      res.writeHead(500).end(String(error));
    }
  });
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("due-tasks-");
    db = createDb(database.connectionString);
    second = createDb(database.connectionString);
    await new Promise<void>(resolve => host.listen(0, "127.0.0.1", resolve));
    const address = host.address();
    if (!address || typeof address === "string") throw Error("Missing test port");
    worker = `fetch("http://127.0.0.1:${address.port}/" + process.env.PAPERCLIP_RUN_ID)
      .then(res => { if (!res.ok) process.exitCode = 1; })`;
  }, 120_000);
  afterAll(async () => {
    host.close();
    await second?.$client.end();
    await db?.$client.end();
    await database?.cleanup();
  });

  async function setup(count: number, slots = 1) {
    const companyId = randomUUID(), agentId = randomUUID(), userId = randomUUID();
    const prefix = "T" + companyId.slice(0, 7).toUpperCase();
    await db.insert(authUsers).values({ id: userId, name: "Tester", email: userId + "@example.test",
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Workshop", issuePrefix: prefix, defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", status: "idle", role: "engineer",
      runtimeConfig: { heartbeat: { maxConcurrentRuns: slots, wakeOnDemand: true } },
      adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", worker], cwd: process.cwd() } });
    const entries = Array.from({ length: count }, (_, n) => ({
      id: randomUUID(), issueId: randomUUID(), wakeId: randomUUID(), identifier: prefix + "-" + (n + 1),
      createdAt: new Date(Date.now() - (count - n) * 1000),
    }));
    await db.insert(issues).values(entries.map(({ issueId, identifier }, n) => ({
      id: issueId, companyId, identifier, issueNumber: n + 1, title: "Check " + identifier, status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: userId,
    })));
    const reason = "issue_monitor_due";
    await db.insert(agentWakeupRequests).values(entries.map(({ issueId, wakeId }) => ({
      id: wakeId, companyId, agentId, source: "automation", reason, status: "queued",
      requestedByActorType: "system", requestedByActorId: "heartbeat_scheduler", payload: { issueId },
    })));
    await db.insert(heartbeatRuns).values(entries.map(({ issueId, id, wakeId, createdAt }) => ({
      id, issueId, companyId, agentId, createdAt, wakeupRequestId: wakeId, status: "queued", invocationSource: "automation",
      triggerDetail: "system", responsibleUserId: userId,
      contextSnapshot: { issueId, taskId: issueId, source: "issue.monitor", wakeReason: reason, nextCheckAt: createdAt.toISOString(),
        monitorNotes: "See " + entries[0]!.identifier, monitorEvent: "Build finished." },
    })));
    await db.execute(sql`update agent_wakeup_requests w set run_id = r.id from heartbeat_runs r
      where r.company_id = ${companyId} and r.wakeup_request_id = w.id`);
    await db.execute(sql`update issues t set execution_run_id = r.id, execution_locked_at = now() from heartbeat_runs r
      where r.company_id = ${companyId} and r.issue_id = t.id`);
    const rows = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId)).orderBy(heartbeatRuns.createdAt);
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "agent", source: "agent_jwt", agentId, companyId, runId: entries[0]!.id } as Express.Request["actor"];
      next();
    });
    app.use("/api", issueRoutes(db, {} as never));
    app.use(errorHandler);
    const patch = (n: number, body: object) => request(app).patch("/api/issues/" + entries[n]!.issueId).send(body);
    const note = (n: number) => request(app).post("/api/issues/" + entries[n]!.issueId + "/comments").send({ body: "No action required." });
    const line = async (pool = db) => {
      const [agent] = await pool.select().from(agents).where(eq(agents.id, agentId));
      return agentQueuedRunLine(pool, issueService(pool), agent!, new Date(), { cutoff: null });
    };
    const prompt = async (run: typeof heartbeatRuns.$inferSelect) =>
      renderPaperclipWakePrompt(await buildPaperclipWakePayload({ db, companyId, agentId, runId: run.id, contextSnapshot: run.contextSnapshot! }));
    return { entries, companyId, userId, agentId, rows, patch, note, prompt, line };
  }

  type Fixture = Awaited<ReturnType<typeof setup>>;
  async function during(f: Fixture, check: (running: (typeof heartbeatRuns.$inferSelect)[]) => Promise<void>,
    options: { fail?: boolean } = {}) {
    const servers = [heartbeatService(db)];
    const gate = deferred<boolean>();
    const opened = deferred<void>();
    for (const entry of f.entries) gates.set(entry.id, gate);
    openings.set(f.entries[0]!.id, opened.resolve);
    try {
      await Promise.all(servers.map(s => s.resumeQueuedRunsForAgent(f.companyId, f.agentId)));
      if (options.fail) await opened.promise;
      await check((await f.rows()).filter(row => row.status === "running"));
    } finally {
      openings.delete(f.entries[0]!.id);
      f.entries.forEach(e => gates.delete(e.id));
      gate.resolve(options.fail === true);
      await Promise.all(servers.map(s => s.drainActiveRunExecutions()));
    }
  }
  const started = (f: Fixture) => starts.filter(id => f.entries.some(e => e.id === id));

  // Other companies and finished work share these tables. Without them the
  // planner has only one sensible way to read a task's history.
  async function history(f: Fixture, runs = 10, apart = true) {
    await db.execute(sql`with past as (
        insert into heartbeat_runs (company_id, agent_id, issue_id, status, invocation_source, created_at, started_at, finished_at, updated_at, context_snapshot)
        select company_id, assignee_agent_id, id, 'succeeded', 'automation', at, at, at + interval '1 hour', at,
          jsonb_build_object('issueId', id, 'taskId', id, 'wakeReason', 'issue_monitor_due')
        from issues cross join generate_series(1, ${runs}::int) n
        cross join lateral (select now() - interval '1 day' - case when ${apart}
          then n * interval '1 hour' + issue_number * interval '1 second' else interval '0' end as at) history
        where company_id = ${f.companyId} returning *)
      insert into agent_wakeup_requests (company_id, agent_id, source, reason, status, run_id, payload, requested_at, created_at)
      select company_id, agent_id, 'automation', 'issue_monitor_due', 'completed', id, jsonb_build_object('issueId', issue_id), created_at, created_at from past`);
  }
  /** Rows that one real dispatch reads, from the database's own counters, and its time. */
  async function dispatch(f: Fixture) {
    await db.execute(sql`analyze heartbeat_runs`);
    await db.execute(sql`analyze issues`);
    await db.execute(sql`analyze agent_wakeup_requests`);
    const rowsRead = async () => {
      const [row] = await db.execute<{ n: string }>(sql`select sum(coalesce(seq_tup_read, 0) + coalesce(idx_tup_fetch, 0)) as n
        from pg_stat_user_tables where relname in ('heartbeat_runs', 'agent_wakeup_requests', 'issue_comments')`);
      return Number(row!.n);
    };
    const pool = createDb(database.connectionString);
    let entered: string | undefined, elapsed = 0;
    await db.execute(sql`select pg_stat_force_next_flush()`);
    const before = await rowsRead();
    try {
      const server = heartbeatService(pool, { beforeRunAttempt: async id => {
        entered = id;
        throw Error("Test controller stopped before execution");
      } });
      const start = performance.now();
      await server.resumeQueuedRunsForAgent(f.companyId, f.agentId);
      await server.drainActiveRunExecutions();
      elapsed = Math.round(performance.now() - start);
    } finally { await pool.$client.end(); } // A closing connection reports its counters.
    await expect.poll(rowsRead).toBeGreaterThan(before);
    expect(entered).toBe(f.entries[0]!.id);
    return { elapsed, read: await rowsRead() - before };
  }

  // First in this file: the plan that read the whole company for every task came
  // up in a fresh database.
  it.each([true, false])("claims promptly with nine hundred waiting timers beside another company and older runs (apart: %s)", async apart => {
    for (const company of ["first", "second"]) {
      const f = await setup(900);
      await history(f, 10, apart);
      const { elapsed, read } = await dispatch(f);
      process.stdout.write(`Dispatch (${company} company, 900 waits, 9000 prior runs each, apart: ${apart}): ${elapsed} ms, ${read} rows read\n`);
      expect(await f.line()).toHaveLength(874);
      // Includes queue ranking, the claim and executor entry, not just the line read.
      expect.soft(elapsed).toBeLessThan(3000);
      // Choosing the next place reads about 30,000. Every row once per offered task would be 250,000.
      expect.soft(read).toBeLessThan(100_000);
    }
  }, 120_000);

  it("offers four, accepts a dependency, completion and a note and runs only the untouched start", async () => {
    const f = await setup(5);
    const ids = f.entries.map(e => e.id);
    // A freshly enqueued check need not have acquired its execution lock.
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, f.entries[2]!.issueId));
    await during(f, async running => {
      expect(running.map(r => r.id)).toEqual(ids.slice(0, 1));
      const prompt = await f.prompt(running[0]!);
      expect(prompt).toContain("Build finished.");
      for (const e of f.entries.slice(1)) {
        expect(prompt).toContain("Check " + e.identifier);
        expect(prompt).toContain(e.createdAt.toISOString());
      }
      expect(prompt).toContain("See " + f.entries[0]!.identifier);
      expect(prompt).toContain(JSON.stringify({ [f.entries[0]!.identifier]: "in_progress" }));
      expect(prompt).toContain("their own conversation or files");
      expect(await f.line()).toEqual([]);
      const [dependency] = await db.insert(issues).values({ companyId: f.companyId, title: "Approval", status: "todo" }).returning();
      const block = await f.patch(1, { status: "blocked", blockedByIssueIds: [dependency!.id] });
      expect(block.status, JSON.stringify(block.body.details)).toBe(200);
      expect((await f.patch(2, { status: "done" })).status).toBe(200);
      expect((await f.note(3)).status).toBe(201);
      expect((await f.rows()).map(r => r.status)).toEqual(["running", "cancelled", "cancelled", "cancelled", "queued"]);
    });
    expect(started(f)).toEqual([ids[0], ids[4]]);
    expect((await f.rows())[4]?.createdAt).toEqual(f.entries[4]!.createdAt);
  }, 60_000);

  it("a failed process releases the untouched checks in their original order", async () => {
    const f = await setup(4);
    await during(f, async running => {
      expect(await f.line()).toEqual([]);
      expect((await f.note(1)).status).toBe(201);
      expect(await f.prompt(running[0]!)).toContain(f.entries[2]!.identifier);
    }, { fail: true });
    expect((await f.rows())[0]?.status).toBe("failed");
    expect(started(f)).toEqual([f.entries[0]!.id, f.entries[2]!.id, f.entries[3]!.id]);
  }, 60_000);

  it.each(["user", "agent"] as const)("a newly committed %s message releases its own start and prevents a stale block", async sender => {
    const f = await setup(2);
    await during(f, async () => {
      expect(await f.line()).toEqual([]);
      const other = f.entries[1]!;
      const peer = randomUUID();
      if (sender === "agent") await second.insert(agents).values({ companyId: f.companyId, id: peer, name: "Peer", role: "engineer" });
      await second.insert(issueComments).values({ companyId: f.companyId, issueId: other.issueId, authorType: sender,
        ...(sender === "user" ? { authorUserId: f.userId } : { authorAgentId: peer }), body: "Change of plan." });
      expect(await f.line(second)).toEqual([other.id]);
      expect((await f.patch(1, { status: "blocked", blockedByIssueIds: [f.entries[0]!.issueId] })).status).toBe(409);
    });
    expect(started(f)).toEqual(f.entries.map(e => e.id));
  }, 60_000);

  it("keeps private, failed and still-saving work out of an open offer", async () => {
    const f = await setup(5);
    await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: f.entries[4]!.issueId,
      status: "succeeded", invocationSource: "automation", createdAt: new Date(Date.now() - 30_000), finishedAt: new Date(),
      runnerProfileJson: { nativeWorkspaceFinalizationOwner: "saving" } });
    await db.update(issues).set({ visibility: "private", privacyRootIssueId: f.entries[1]!.issueId })
      .where(eq(issues.id, f.entries[1]!.issueId));
    await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: f.entries[2]!.issueId,
      status: "failed", invocationSource: "automation", createdAt: new Date(Date.now() - 30_000), finishedAt: new Date() });
    await during(f, async running => {
      const prompt = await f.prompt(running[0]!);
      expect(prompt).not.toContain(f.entries[1]!.identifier);
      expect(prompt).not.toContain(f.entries[2]!.identifier);
      expect(prompt).toContain(f.entries[3]!.identifier);
      expect(prompt).not.toContain(f.entries[4]!.identifier);
      expect(await f.line()).toEqual([f.entries[1]!.id, f.entries[2]!.id, f.entries[4]!.id]);
    });
  }, 60_000);

  it("offers only the oldest eligible checks and never crosses private trees", async () => {
    const f = await setup(30);
    const [holder, sibling, other, unread] = f.entries;
    await db.update(issues).set({ visibility: "private", privacyRootIssueId: holder!.issueId })
      .where(inArray(issues.id, [holder!.issueId, sibling!.issueId]));
    await db.update(issues).set({ visibility: "private", privacyRootIssueId: other!.issueId })
      .where(eq(issues.id, other!.issueId));
    await db.insert(issueComments).values({ companyId: f.companyId, issueId: unread!.issueId,
      authorUserId: f.userId, authorType: "user", body: "Wait." });
    const server = heartbeatService(db, {
      beforeRunAttempt: async () => { throw Error("Test controller stopped before execution"); },
    });
    await server.resumeQueuedRunsForAgent(f.companyId, f.agentId);
    await server.drainActiveRunExecutions();
    const [owner] = await f.rows();
    const prompt = await f.prompt(owner!);
    const expected = [sibling!, ...f.entries.slice(4, 28)];
    const positions = expected.map(e => prompt.indexOf("Check " + e.identifier + '"'));
    expect(positions.every((p, i) => p >= 0 && (!i || p > positions[i - 1]!))).toBe(true);
    for (const e of [other!, unread!, ...f.entries.slice(28)]) expect(prompt).not.toContain("Check " + e.identifier + '"');
    expect(await f.line()).toEqual([other!.id, unread!.id, ...f.entries.slice(28).map(e => e.id)]);
    expect((await f.patch(2, { status: "blocked", blockedByIssueIds: [sibling!.issueId] })).status).not.toBe(200);
  }, 60_000);

  it("two controllers race for two slots without double offers or lost work", async () => {
    for (let round = 0; round < 50; round++) {
      const f = await setup(4, 2);
      // Stop at executor entry, after the real claim commits. No provider
      // processes are needed to race the two dispatch transactions.
      const servers = [db, second].map(pool => heartbeatService(pool, {
        beforeRunAttempt: async () => { throw Error("Test controller stopped before execution"); },
      }));
      await Promise.all(servers.map(s => s.resumeQueuedRunsForAgent(f.companyId, f.agentId)));
      await Promise.all(servers.map(s => s.drainActiveRunExecutions()));
      const running = (await f.rows()).filter(r => r.status === "running");
      const prompts = await Promise.all(running.map(f.prompt));
      const offered = prompts.flatMap((p, i) => f.entries.filter(e => e.id !== running[i]!.id && p.includes("Check " + e.identifier)).map(e => e.id));
      expect(offered.length).toBeGreaterThan(0);
      expect([...running.map(r => r.id), ...offered].sort()).toEqual(f.entries.map(e => e.id).sort());
      await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() })
        .where(inArray(heartbeatRuns.id, running.map(r => r.id)));
      expect((await f.line()).sort()).toEqual(offered.sort());
    }
  }, 240_000);

  it("reclaims a drained timer without reviving undisplayed reservations", async () => {
    const f = await setup(32);
    const first = heartbeatService(db, { beforeRunAttempt: async () => { startTaskDrain(); } });
    try {
      await first.resumeQueuedRunsForAgent(f.companyId, f.agentId);
      await first.drainActiveRunExecutions();
    } finally { stopTaskDrain(); }
    expect(await f.line(second)).toEqual(f.entries.map(e => e.id));
    const next = heartbeatService(second, {
      beforeRunAttempt: async () => { throw Error("Test controller stopped before execution"); },
    });
    await next.resumeQueuedRunsForAgent(f.companyId, f.agentId);
    await next.drainActiveRunExecutions();
    const [holder] = await f.rows();
    expect(holder).toMatchObject({ status: "running", id: f.entries[0]!.id });
    const prompt = await f.prompt(holder!);
    const displayed = f.entries.slice(1).filter(e => prompt.includes("Check " + e.identifier + '"'));
    expect(displayed).toEqual(f.entries.slice(1, 26));
    expect(await f.line()).toEqual(f.entries.slice(26).map(e => e.id));
  }, 60_000);

  it("releases guest chat input before a wake attaches", async () => {
    const f = await setup(2);
    const { companyId, agentId } = f;
    const endpointId = randomUUID(), applicationId = randomUUID(), connectionId = randomUUID();
    await db.insert(toolApplications).values({ id: applicationId, companyId, applicationKey: "chat:telegram:" + endpointId,
      name: "Chat", type: "chat", status: "active" });
    await db.insert(toolConnections).values({ id: connectionId, companyId, applicationId, name: "Channel",
      uid: "chat-" + endpointId, connectionPurpose: "channel", transport: "chat_sdk", status: "active", enabled: true });
    await db.insert(chatEndpoints).values({ id: endpointId, companyId, connectionId, provider: "telegram",
      publicId: randomUUID(), assignedAgentId: agentId, status: "active",
      capabilities: { threads: true, directMessages: true, nativeStreaming: false, messageEdits: true, messageDeletes: false,
        reactions: true, files: true, cards: true, actions: true, modals: false, slashCommands: true,
        ephemeralMessages: false, proactiveDirectMessages: true } });
    await during(f, async ([holder]) => {
      const other = f.entries[1]!;
      const commentId = randomUUID();
      expect(await f.prompt(holder!)).toContain(other.identifier);
      await second.insert(issueComments).values({ id: commentId, companyId, issueId: other.issueId, authorType: "system",
        body: "A new request." });
      expect(await f.line()).toEqual([]);
      await second.insert(chatActions).values({ companyId, endpointId, kind: "inbound_wakeup", providerActionId: randomUUID(),
        payload: { issueId: other.issueId, commentId } });
      expect((await f.patch(1, { status: "done" })).status).toBe(409);
      expect(await f.line()).toEqual([other.id]);
      expect(await f.prompt(holder!)).not.toContain(other.identifier);
    });
    expect(started(f)).toEqual(f.entries.map(e => e.id));
  }, 60_000);

  const asPerson = (f: Fixture) => {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: f.userId, companyIds: [f.companyId], isInstanceAdmin: false,
        memberships: [{ companyId: f.companyId, membershipRole: "owner", status: "active" }] } as unknown as Express.Request["actor"];
      next();
    });
    app.use("/api", issueRoutes(db, {} as never));
    app.use(errorHandler);
    return request(app);
  };
  /** The agent's question on a task; the returned call is the person's answer. */
  async function question(f: Fixture, n: number) {
    const issueId = f.entries[n]!.issueId;
    const card = await issueThreadInteractionService(db).create((await issueService(db).getById(issueId))!, {
      kind: "ask_user_questions", resolverPolicy: "anyone", continuationPolicy: "wake_assignee", payload: { version: 1, questions: [
        { id: "scope", prompt: "Which?", selectionMode: "single", required: true, options: [{ id: "one", label: "One" }, { id: "all", label: "All" }] }] },
    }, { agentId: f.agentId });
    return () => asPerson(f).post(`/api/issues/${issueId}/interactions/${card.id}/respond`)
      .send({ answers: [{ questionId: "scope", optionIds: ["one"] }] }).expect(200);
  }
  const press = (f: Fixture, n: number) => heartbeatService(db).wakeup(f.agentId, { source: "on_demand", triggerDetail: "manual",
    reason: "manual", manualUserWake: true, requestedByActorType: "user", requestedByActorId: f.userId, payload: { issueId: f.entries[n]!.issueId },
    contextSnapshot: { issueId: f.entries[n]!.issueId, triggeredBy: "board", actorId: f.userId } });
  const turns = async (f: Fixture, n: number) => (await f.rows()).filter(r => r.issueId === f.entries[n]!.issueId && r.startedAt);
  const answered = async (f: Fixture, n: number) => (await turns(f, n)).filter(r => r.contextSnapshot?.interactionId).length;
  /** One of the server's own rounds, for this company only: earlier cases leave work behind. */
  async function round(f: Fixture) {
    const server = heartbeatService(db);
    await server.resumeQueuedRunsForAgent(f.companyId, f.agentId);
    await server.reconcileStrandedAssignedIssues({ companyId: f.companyId });
    return server;
  }
  const rounds = (f: Fixture, count: () => Promise<number>) => expect.poll(async () => {
    await round(f);
    return count();
  }, { timeout: 20_000, interval: 1000 }).toBe(1);

  // No round of the server in between: the free place must not wait for one.
  const requests: Record<string, (f: Fixture) => Promise<() => Promise<unknown>>> = {
    "a person's message": async f => () => asPerson(f).post(`/api/issues/${f.entries[1]!.issueId}/comments`).send({ body: "Please look." }).expect(201),
    "a person's answer to a card": f => question(f, 1),
    "a person's press on Start": async f => () => press(f, 1),
    "another agent's message": async f => {
      const peer = randomUUID();
      await db.insert(agents).values({ companyId: f.companyId, id: peer, name: "Peer", role: "engineer" });
      return async () => {
        const comment = await issueService(db).addComment(f.entries[1]!.issueId, "Please look.", { agentId: peer });
        await heartbeatService(db).wakeup(f.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
          requestedByActorType: "agent", requestedByActorId: peer, payload: { issueId: f.entries[1]!.issueId, commentId: comment.id },
          contextSnapshot: { issueId: f.entries[1]!.issueId, wakeReason: "issue_commented", commentId: comment.id, wakeCommentId: comment.id, source: "issue.comment" } });
      };
    },
    "a finished subtask": async f => {
      const [part] = await db.insert(issues).values({ companyId: f.companyId, title: "Part", status: "in_progress",
        parentId: f.entries[1]!.issueId, assigneeUserId: f.userId, responsibleUserId: f.userId }).returning();
      return () => asPerson(f).patch("/api/issues/" + part!.id).send({ status: "done" }).expect(200);
    },
  };
  it.each(Object.keys(requests))("gives a held check the free place as soon as it gets %s", async kind => {
    const f = await setup(3, 2);
    const held = f.entries[1]!, still = f.entries[2]!;
    const ask = await requests[kind]!(f);
    await during(f, async ([holder]) => {
      expect(await f.line()).toEqual([]);
      await ask();
      await expect.poll(async () => (await turns(f, 1)).length, { timeout: 10_000 }).toBe(1);
      const prompt = await f.prompt(holder!);
      expect(prompt).not.toContain("Check " + held.identifier + '"');
      expect(prompt).toContain("Check " + still.identifier + '"');
      expect(await turns(f, 2)).toEqual([]);
    });
  }, 60_000);

  it("keeps a person's answer when the sharing turn leaves a note", async () => {
    const f = await setup(2);
    const answer = await question(f, 1);
    await during(f, async () => {
      await answer();
      expect((await f.note(1)).status).toBe(201);
      expect((await f.rows())[1]!.status).not.toBe("cancelled");
    });
    await rounds(f, () => answered(f, 1));
  }, 60_000);

  it.each([true, false])("keeps a person's answer when the check gets a new time (offered: %s)", async offered => {
    const f = await setup(2);
    const answer = await question(f, 1);
    const [owner, other] = f.entries;
    await db.update(heartbeatRuns).set({ status: "running", runtimeMode: "native", nativeIssueId: owner!.issueId, startedAt: new Date() })
      .where(eq(heartbeatRuns.id, owner!.id));
    if (offered) await db.update(heartbeatRuns).set({ resultJson: { monitorOfferBy: owner!.id } }).where(eq(heartbeatRuns.id, other!.id));
    await answer();
    const requests = () => db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId));
    await expect.poll(async () => (await requests()).some(w => w.payload?.interactionId)).toBe(true);
    const authority = new PaperclipRunnerToolAuthority(db, { companyId: f.companyId, agentId: f.agentId, issueId: owner!.issueId, runId: owner!.id });
    const monitor = { nextCheckAt: new Date(Date.now() + 86_400_000).toISOString(), notes: "Check tomorrow." };
    // The tool refuses at once while the answer still holds the task's lock. The agent asks again.
    await vi.waitFor(() => authority.execute({ tool: "set_task_monitor", callId: randomUUID(),
      arguments: { taskId: other!.issueId, idempotencyKey: randomUUID(), monitor } }), { timeout: 10_000, interval: 100 });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, owner!.id));
    await db.update(issues).set({ status: "done", executionRunId: null }).where(eq(issues.id, owner!.issueId));
    await rounds(f, () => answered(f, 1));
  }, 60_000);

  it("keeps a person's press on Start through a note and a dependency", async () => {
    const f = await setup(2);
    await during(f, async () => {
      expect(await f.line()).toEqual([]);
      await press(f, 1);
      expect(await f.line()).toEqual([f.entries[1]!.id]);
      expect((await f.note(1)).status).toBe(201);
      expect((await f.patch(1, { status: "blocked", blockedByIssueIds: [f.entries[0]!.issueId] })).status).toBe(409);
    });
    await expect.poll(async () => (await turns(f, 1)).length, { timeout: 20_000 }).toBeGreaterThan(0);
  }, 60_000);

  it("counts a request saved behind a check, but not another ring of it", async () => {
    const f = await setup(4);
    const peer = randomUUID();
    await db.insert(agents).values({ companyId: f.companyId, id: peer, name: "Peer", role: "engineer" });
    const save = (n: number, wakeReason: string, from: object) => db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId,
      source: "automation", reason: "issue_execution_deferred", status: "deferred_issue_execution", ...from,
      payload: { issueId: f.entries[n]!.issueId, _paperclipWakeContext: { issueId: f.entries[n]!.issueId, wakeReason } } });
    await save(1, "issue_monitor_due", { requestedByActorType: "system", requestedByActorId: "heartbeat_scheduler" });
    await save(2, "issue_status_changed", { requestedByActorType: "agent", requestedByActorId: peer });
    await save(3, "issue_blockers_resolved", { requestedByActorType: "system" });
    await dispatch(f);
    expect(await f.line()).toEqual([f.entries[2]!.id, f.entries[3]!.id]);
  }, 60_000);

  it.each([["a note", true], ["a note", false], ["a new time", true], ["a new time", false]] as const)(
    "gives a check settled with %s no turn in the server's later rounds (worked before: %s)", async (how, before) => {
      const f = await setup(2);
      const [owner, other] = f.entries;
      if (before) await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: other!.issueId,
        nativeIssueId: other!.issueId, runtimeMode: "native", status: "succeeded", invocationSource: "automation", responsibleUserId: f.userId,
        contextSnapshot: { issueId: other!.issueId, wakeReason: "issue_assigned" }, createdAt: new Date(Date.now() - 7_200_000),
        startedAt: new Date(Date.now() - 7_200_000), finishedAt: new Date(Date.now() - 7_000_000) });
      await during(f, async () => {
        if (how === "a note") return expect((await f.note(1)).status).toBe(201);
        // The tool belongs to native turns.
        await db.update(heartbeatRuns).set({ runtimeMode: "native", nativeIssueId: owner!.issueId }).where(eq(heartbeatRuns.id, owner!.id));
        await new PaperclipRunnerToolAuthority(db, { companyId: f.companyId, agentId: f.agentId, issueId: owner!.issueId, runId: owner!.id })
          .execute({ tool: "set_task_monitor", callId: randomUUID(), arguments: { taskId: other!.issueId, idempotencyKey: randomUUID(),
            monitor: { nextCheckAt: new Date(Date.now() + 86_400_000).toISOString(), notes: "Check tomorrow." } } });
        await db.update(heartbeatRuns).set({ runtimeMode: "legacy", nativeIssueId: null }).where(eq(heartbeatRuns.id, owner!.id));
      });
      for (let n = 0; n < 3; n++) await (await round(f)).drainActiveRunExecutions();
      const runs = (await f.rows()).filter(r => r.issueId === other!.issueId).map(r => r.errorCode ?? r.status);
      expect(runs).toEqual([...(before ? ["succeeded"] : []), "issue_monitor_settled"]);
    }, 60_000);

  it("starts a turn for a person's message after the check was settled", async () => {
    // Which of two rounds looks first differs, so once proves little.
    for (let round = 0; round < 8; round++) {
      const f = await setup(2);
      await during(f, async () => { expect((await f.note(1)).status).toBe(201); });
      expect((await f.rows())[1]).toMatchObject({ status: "cancelled", errorCode: "issue_monitor_settled" });
      await asPerson(f).post(`/api/issues/${f.entries[1]!.issueId}/comments`).send({ body: "Please go on." }).expect(201);
      await rounds(f, async () => (await turns(f, 1)).length);
    }
  }, 240_000);

  it("reads only the history of the tasks it offers", async () => {
    const f = await setup(60);
    await history(f, 400);
    const { elapsed, read } = await dispatch(f);
    process.stdout.write(`Dispatch (60 waits, 400 prior runs per task): ${elapsed} ms, ${read} rows read\n`);
    expect(await f.line()).toHaveLength(34);
    // Choosing the next place reads each task's 400 a few times. All 24,000 once per offered task would be 600,000.
    expect(read).toBeLessThan(200_000);
  }, 120_000);

  it("leaves chats out of shared checks in both directions", async () => {
    const f = await setup(4);
    const chat = (g: Fixture, n: number) => db.update(issues).set({ conversationAgentId: g.agentId, conversationUserId: g.userId,
      conversationState: "active" }).where(eq(issues.id, g.entries[n]!.issueId));
    await chat(f, 1);
    await dispatch(f);
    let [holder] = await f.rows();
    let prompt = await f.prompt(holder!);
    expect(prompt).not.toContain("Check " + f.entries[1]!.identifier);
    for (const e of f.entries.slice(2)) expect(prompt).toContain("Check " + e.identifier);
    expect(await f.line()).toEqual([f.entries[1]!.id]);

    const own = await setup(3);
    await chat(own, 0);
    await dispatch(own);
    [holder] = await own.rows();
    expect(holder!.status).toBe("running");
    prompt = await own.prompt(holder!);
    for (const e of own.entries.slice(1)) expect(prompt).not.toContain("Check " + e.identifier);
    expect(await own.line()).toEqual(own.entries.slice(1).map(e => e.id));
  }, 60_000);

  it("does not add per-wait reads to a line of nine hundred starts", async () => {
    const counts = [];
    for (const n of [30, 900]) {
      const f = await setup(n + 1);
      const holder = f.entries[0]!;
      await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(eq(heartbeatRuns.id, holder.id));
      await db.update(heartbeatRuns).set({ resultJson: { monitorOfferBy: holder.id } })
        .where(inArray(heartbeatRuns.id, f.entries.slice(1, 26).map(e => e.id)));
      const pool = createDb(database.connectionString);
      let count = 0;
      (pool as unknown as { session: { logger: object } }).session.logger = { logQuery: () => { count++; } };
      try {
        expect.soft(await f.line(pool)).toHaveLength(n - 25);
        counts.push(count);
      } finally { await pool.$client.end(); }
    }
    process.stdout.write("Queue statements (30, 900): " + counts.join(", ") + "\n");
    expect(counts[1]).toBe(counts[0]);
  }, 60_000);

  async function replace(unread = false, clear = false) {
    const f = await setup(2);
    const owner = f.entries[0]!, other = f.entries[1]!;
    await db.update(heartbeatRuns).set({ status: "running", runtimeMode: "native", nativeIssueId: owner.issueId,
      startedAt: new Date(), contextSnapshot: { issueId: owner.issueId } }).where(eq(heartbeatRuns.id, owner.id));
    if (unread) await db.insert(issueComments).values({ issueId: other.issueId, companyId: f.companyId, authorType: "user",
      authorUserId: f.userId, body: "Please review again" });
    const authority = new PaperclipRunnerToolAuthority(db, { companyId: f.companyId, agentId: f.agentId, issueId: owner.issueId, runId: owner.id });
    const nextCheckAt = new Date(Date.now() + 86_400_000).toISOString();
    await authority.execute({ tool: "set_task_monitor", callId: randomUUID(), arguments: { taskId: other.issueId,
      idempotencyKey: randomUUID(), monitor: clear ? null : { nextCheckAt, notes: "Check tomorrow." } } });
    const [task] = await db.select().from(issues).where(eq(issues.id, other.issueId));
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, other.wakeId));
    expect(task?.monitorNextCheckAt?.toISOString() ?? null).toBe(clear ? null : nextCheckAt);
    return { run: (await f.rows())[1], task, wake };
  }
  it.each([true, false])("retires an old wait without an offer (clear: %s)", async clear => {
    expect(await replace(false, clear)).toMatchObject({
      run: { status: "cancelled", startedAt: null }, task: { executionRunId: null }, wake: { status: "skipped" },
    });
  });
  it("preserves unread input even before the comment wake exists", async () => {
    expect(await replace(true)).toMatchObject({ run: { status: "queued" }, wake: { status: "queued" } });
  });
});
