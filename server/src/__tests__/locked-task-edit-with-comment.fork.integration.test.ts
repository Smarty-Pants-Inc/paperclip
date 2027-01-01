import { randomUUID } from "node:crypto";
import { createServer, request as httpRequest } from "node:http";
import { Writable } from "node:stream";
import express, { type ErrorRequestHandler } from "express";
import pino, { type Logger } from "pino";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";
import { activityLog, agents, companies, companyMemberships, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/index.js";
import { createHttpLogger } from "../middleware/logger.js";
import { issueApi } from "./helpers/authenticated-routes.fork.js";
import { describeEmbeddedPostgres, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

// An agent changes a task and comments on it in one request while another transaction holds the task or its
// company. It hears "saved" only when both are saved; if the database refuses, nothing is, and a caller that has
// gone away is recorded as an abort. Here one request is one act and spends one slot of the run's cap, which is
// why issue-update-lock-contention-postgres.test.ts, which waits for two, never reaches these checks.
describeEmbeddedPostgres("an agent's edit with a comment on a locked task", () => {
  const ctx = useEmbeddedPostgres("paperclip-locked-task-edit-");
  const previousSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
  beforeAll(() => { process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID(); });
  afterAll(() => {
    if (previousSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
    else process.env.PAPERCLIP_AGENT_JWT_SECRET = previousSecret;
  });

  const body = { status: "in_review", executionPolicy: { monitor: {
    nextCheckAt: "2099-12-01T12:00:00.000Z", notes: "Look again" } }, comment: "Check complete" };

  async function fixture(options: { httpLogger?: Logger; onError?: () => void } = {}) {
    const db = ctx.db;
    const companyId = randomUUID(), agentId = randomUUID(), runId = randomUUID();
    const sourceIssueId = randomUUID(), taskId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Locked task", issuePrefix: `L${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer",
      adapterType: "process", adapterConfig: {}, runtimeConfig: { heartbeat: { enabled: false } }, permissions: {} });
    await db.insert(companyMemberships).values({ companyId, principalType: "agent", principalId: agentId, status: "active", membershipRole: "member" });
    await db.insert(issues).values([
      { id: sourceIssueId, companyId, title: "Source task", status: "in_progress", assigneeAgentId: agentId },
      { id: taskId, companyId, title: "Target task", status: "blocked", assigneeAgentId: agentId },
    ]);
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", contextSnapshot: { issueId: sourceIssueId } });
    const app = express();
    if (options.httpLogger) app.use(createHttpLogger(options.httpLogger));
    app.use(express.json());
    app.use(actorMiddleware(db, { deploymentMode: "authenticated" }));
    app.use("/api", issueApi(db));
    if (options.onError) app.use(((error, _req, _res, next) => {
      options.onError?.();
      next(error);
    }) as ErrorRequestHandler);
    app.use(errorHandler);
    const server = createServer(app);
    await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
    const port = (server.address() as { port: number }).port;
    const headers = { "Content-Type": "application/json", Authorization: `Bearer ${createLocalAgentJwt(agentId, companyId, "process", runId)}` };
    return {
      companyId, taskId, port, headers, path: `/api/issues/${taskId}`,
      edit: async () => {
        const response = await fetch(`http://127.0.0.1:${port}/api/issues/${taskId}`, { method: "PATCH", headers, body: JSON.stringify(body) });
        return { status: response.status, text: await response.text() };
      },
      close: () => new Promise<void>((resolve, reject) => { server.closeAllConnections(); server.close(error => error ? reject(error) : resolve()); }),
      async saved() {
        const [task] = await db.select().from(issues).where(eq(issues.id, taskId));
        const comments = await db.select().from(issueComments).where(eq(issueComments.issueId, taskId));
        const log = async (action: string) => db.select().from(activityLog)
          .where(and(eq(activityLog.entityId, taskId), eq(activityLog.action, action)));
        return { status: task!.status, executionPolicy: task!.executionPolicy, comments: comments.map(comment => comment.body),
          updates: (await log("issue.updated")).length,
          slots: (await log("issue.cross_issue_influence_observed")).map(row => row.details) };
      },
    };
  }

  /** Another transaction holds the row until `release`. */
  async function hold(table: "issue" | "company", f: { companyId: string; taskId: string }) {
    const locked = Promise.withResolvers<number>(), opened = Promise.withResolvers<void>();
    const holder = ctx.db.transaction(async tx => {
      const [backend] = await tx.execute(sql`select pg_backend_pid() as pid`);
      if (table === "issue") await tx.select().from(issues).where(eq(issues.id, f.taskId)).for("no key update");
      else await tx.select().from(companies).where(eq(companies.id, f.companyId)).for("no key update");
      locked.resolve(Number(backend!.pid));
      await opened.promise;
    });
    holder.catch(locked.reject);
    const pid = await locked.promise;
    return {
      waiting: async () => {
        const [row] = await ctx.db.execute(sql`select count(*)::int as count from pg_stat_activity
          where datname = current_database() and ${pid} = any(pg_blocking_pids(pid))`);
        return Number(row!.count);
      },
      release: () => { opened.resolve(); return holder; },
    };
  }

  /** The database refuses every change of a task until the returned function runs. */
  async function refuseWrites() {
    await ctx.db.execute(sql`create function refuse_task_write() returns trigger language plpgsql as $$
      begin raise exception 'task write refused'; end $$`);
    await ctx.db.execute(sql`create trigger refuse_task_write before update on issues for each row execute function refuse_task_write()`);
    return async () => {
      await ctx.db.execute(sql`drop trigger refuse_task_write on issues`);
      await ctx.db.execute(sql`drop function refuse_task_write()`);
    };
  }

  const untouched = { status: "blocked", comments: [], updates: 0 };
  const oneSlot = [expect.objectContaining({ kind: "update", withComment: true, count: 1 })];

  it("answers only after a locked task is free, with the change and the comment both saved, once", async () => {
    const f = await fixture(), lock = await hold("issue", f);
    let answered = false;
    const edit = f.edit().finally(() => { answered = true; });
    try {
      await expect.poll(lock.waiting).toBeGreaterThan(0);
      expect(answered).toBe(false);
      expect(await f.saved()).toMatchObject({ ...untouched, slots: oneSlot });
    } finally { await lock.release(); }
    const answer = await edit;
    expect(answer.status, answer.text).toBe(200);
    expect(await f.saved()).toMatchObject({ status: "in_review", executionPolicy: body.executionPolicy, comments: [body.comment],
      updates: 1, slots: oneSlot });
    await f.close();
  });

  it("doesn't wait for a locked company", async () => {
    const f = await fixture(), lock = await hold("company", f);
    try {
      const answer = await f.edit();
      expect(answer.status, answer.text).toBe(200);
      expect(await f.saved()).toMatchObject({ status: "in_review", comments: [body.comment], updates: 1, slots: oneSlot });
    } finally { await lock.release(); }
    await f.close();
  });

  it("answers with an error and saves neither the change nor the comment when the database refuses", async () => {
    const f = await fixture(), allow = await refuseWrites();
    try { expect((await f.edit()).status).toBe(500); } finally { await allow(); }
    expect(await f.saved()).toMatchObject({ ...untouched, slots: oneSlot });
    await f.close();
  });

  it("records an abort, not a success, when the caller leaves while the task is locked and the change then fails", async () => {
    const logs: Array<Record<string, any>> = [];
    const stream = new Writable({ write(chunk, _encoding, callback) { logs.push(JSON.parse(chunk.toString())); callback(); } });
    let failed = false, answered = false;
    const f = await fixture({ httpLogger: pino(stream), onError: () => { failed = true; } });
    const allow = await refuseWrites(), lock = await hold("issue", f);
    const client = httpRequest({ hostname: "127.0.0.1", port: f.port, path: f.path, method: "PATCH", headers: f.headers }, response => {
      answered = true;
      response.resume();
    });
    client.on("error", () => undefined);
    try {
      client.end(JSON.stringify(body));
      await expect.poll(lock.waiting).toBeGreaterThan(0);
      client.destroy();
      await expect.poll(() => logs.length, { timeout: 3_000 }).toBe(1);
      expect(answered).toBe(false);
      expect(logs).toMatchObject([{ level: 40, msg: `PATCH /issues/${f.taskId} — request aborted before response`, res: { statusCode: null } }]);
      await lock.release();
      await expect.poll(() => failed).toBe(true);
      expect(await f.saved()).toMatchObject({ ...untouched, slots: oneSlot });
    } finally {
      client.destroy();
      await lock.release();
      await f.close();
      await allow();
    }
  });
});
