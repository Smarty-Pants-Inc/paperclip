import { randomUUID } from "node:crypto";
import request from "supertest";
import { and, eq, sql } from "drizzle-orm";
import { expect, it } from "vitest";
import { agentWakeupRequests, agents, heartbeatRuns, issueComments, issueRecoveryActions, issues } from "@paperclipai/db";
import { issueRoutes } from "../routes/issues.js";
import { describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

// A person's message to an idle native chat is admitted under the task's lock. Admission reads the task's recovery
// actions with one statement of about 33,000 characters (explicit-native-continuation.ts), which the client never
// prepares, so the server plans it for every message. A task with no recovery action at all gets nothing from it.
// This sends real messages through the issue routes and records the statements the send runs.
describeEmbeddedPostgres("a person's message to an idle native chat, and the task's recovery actions", () => {
  const ctx = useEmbeddedPostgres("paperclip-chat-send-recovery-read-");

  async function seed(action?: "settled" | "blocking") {
    const { companyId, userId, actor } = await seedCompanyWithBoardAccess(ctx.db, "Send");
    const [agent] = await ctx.db.insert(agents).values({ companyId, name: "Coordinator", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: { provider: "codex" }, runtimeConfig: {} }).returning();
    const issueId = randomUUID(), priorRunId = randomUUID();
    await ctx.db.insert(issues).values({ id: issueId, companyId, title: "Chat", status: "in_progress", assigneeAgentId: agent!.id,
      conversationAgentId: agent!.id, conversationUserId: userId, conversationState: "active" });
    // The chat's previous turn finished.
    await ctx.db.insert(heartbeatRuns).values({ id: priorRunId, companyId, agentId: agent!.id, status: "succeeded", runtimeMode: "native",
      invocationSource: "on_demand", startedAt: new Date(Date.now() - 120_000), finishedAt: new Date(Date.now() - 60_000),
      nativeIssueId: issueId, contextSnapshot: { issueId, taskId: issueId } });
    if (action === "settled") await ctx.db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId,
      kind: "active_run_watchdog", cause: "stalled_run", fingerprint: priorRunId, status: "resolved", outcome: "restored",
      nextAction: "Recovered.", evidence: { runId: priorRunId } });
    if (action === "blocking") await ctx.db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId,
      kind: "active_run_watchdog", cause: "uncertain_external_action", fingerprint: priorRunId, status: "resolved", outcome: "blocked",
      nextAction: "Automatic recovery stopped.", evidence: { runId: priorRunId, automaticRecovery: { replay: "blocked", actionOutcome: "unknown" } } });
    return { companyId, agentId: agent!.id, issueId, priorRunId, app: routeApp(ctx.db, actor, issueRoutes) };
  }

  /** Tries `lock` on the task's row from a connection of its own, without waiting: "55P03" when another transaction holds it. */
  async function tryRowLock(issueId: string, companyId: string, lock: "update" | "key share") {
    const connection = await ctx.db.$client.reserve();
    try {
      await connection.unsafe("begin");
      try {
        await connection.unsafe(`select id from issues where company_id = $1 and id = $2 for ${lock} nowait`, [companyId, issueId]);
        return "taken";
      } catch (error) {
        return String((error as { code?: string }).code);
      } finally {
        await connection.unsafe("rollback");
      }
    } finally { connection.release(); }
  }

  /** Sends one message and returns the response, the statements the send ran, and what it left for the agent. */
  async function send(f: Awaited<ReturnType<typeof seed>>, clientRequestId = randomUUID()) {
    const statements: string[] = [];
    const client = ctx.db.$client as unknown as { options: { debug?: unknown } };
    const previous = client.options.debug;
    client.options.debug = (_connection: unknown, query: string) => { statements.push(query); };
    let res;
    try {
      res = await request(f.app).post(`/api/issues/${f.issueId}/comments`).send({ body: "and one more thing", clientRequestId });
    } finally { client.options.debug = previous; }
    const actionReads = statements.filter(query => /from "issue_recovery_actions"/.test(query));
    const [wakes] = await ctx.db.select({ n: sql<number>`count(*)::int` }).from(agentWakeupRequests)
      .where(and(eq(agentWakeupRequests.companyId, f.companyId), sql`${agentWakeupRequests.payload}->>'issueId' = ${f.issueId}`));
    const [runs] = await ctx.db.select({ n: sql<number>`count(*)::int` }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, f.companyId), sql`${heartbeatRuns.id} <> ${f.priorRunId}`));
    const [comments] = await ctx.db.select({ n: sql<number>`count(*)::int` }).from(issueComments).where(eq(issueComments.issueId, f.issueId));
    const wakeStates = (await ctx.db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests)
      .where(and(eq(agentWakeupRequests.companyId, f.companyId), sql`${agentWakeupRequests.payload}->>'issueId' = ${f.issueId}`)))
      .map(row => row.status).sort();
    return {
      status: res.status,
      // The admission read of the task's recovery actions: the long statement that ends in FOR UPDATE.
      longActionReads: actionReads.filter(query => query.length > 10_000 && /for update\s*$/.test(query)).length,
      // Whether the task has any recovery action at all: one row of the task's own, by company and task only.
      presenceProbes: actionReads.filter(query => query === 'select "id" from "issue_recovery_actions" where'
        + ' ("issue_recovery_actions"."company_id" = $1 and "issue_recovery_actions"."source_issue_id" = $2) limit $3').length,
      actionReadChars: actionReads.map(query => query.length),
      wakes: wakes!.n, runs: runs!.n, comments: comments!.n, wakeStates,
    };
  }

  it("does not wait on the long read's tables while the task's lock is held", async () => {
    // The long read joins workspace_operations even when it matches nothing. Hold that table, send, and see whether the
    // send waits on it under the task's lock.
    const f = await seed();
    let release!: () => void, held!: (pid: number) => void;
    const released = new Promise<void>(resolve => { release = resolve; });
    const holding = new Promise<number>(resolve => { held = resolve; });
    const gate = ctx.db.transaction(async tx => {
      await tx.execute(sql`lock table workspace_operations in access exclusive mode`);
      const [row] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`);
      held(Number(row!.pid));
      await released;
    });
    const gatePid = await holding;
    // Other work (an earlier run's background setup) may also wait on the held table; only the action read counts. Of the
    // send's reads of the task's recovery actions, only the long one joins workspace_operations. pg_stat_activity shows
    // only the start of a long statement, so it is matched by its start.
    let waited: string | null = null;
    let sentWhileHeld = false, completedWhileHeld = false;
    let sending: ReturnType<typeof send> | undefined;
    try {
      sending = send(f);
      void sending.then(() => { sentWhileHeld = true; }, () => { sentWhileHeld = true; });
      for (const deadline = performance.now() + 15_000; !sentWhileHeld && performance.now() < deadline;) {
        const [blocked] = await ctx.db.execute<{ query: string }>(sql`select query from pg_stat_activity
          where ${gatePid}::int = any(pg_blocking_pids(pid)) and query like 'select "id", "company_id", "source_issue_id", "recovery_issue_id"%'`);
        if (blocked) { waited = blocked.query; break; }
        await new Promise(resolve => setTimeout(resolve, 20));
      }
      completedWhileHeld = sentWhileHeld;
    } finally {
      release();
      await gate;
    }
    const sent = await sending!;
    expect(waited === null ? null : "the send waited on the held table in the long recovery-action read").toBeNull();
    expect(completedWhileHeld).toBe(true);
    expect(sent).toMatchObject({ status: 201, longActionReads: 0, wakes: 1, runs: 1 });
  }, 60_000);

  it("sends a message to a chat with no recovery action without the long action read, and replays it once", async () => {
    const f = await seed();
    const clientRequestId = randomUUID();
    const first = await send(f, clientRequestId);
    expect(first).toMatchObject({ status: 201, wakes: 1, runs: 1, comments: 1 });
    expect(first.longActionReads).toBe(0);
    // It still asked whether the task has any recovery action; it did not skip the question.
    expect(first.presenceProbes).toBe(1);
    const replay = await send(f, clientRequestId);
    expect(replay).toMatchObject({ status: 201, longActionReads: 0, wakes: 1, runs: 1, comments: 1 });
  }, 60_000);

  it("still makes the full read when the task has any recovery action, and keeps a blocking one holding the message", async () => {
    const settled = await send(await seed("settled"));
    expect(settled).toMatchObject({ status: 201, longActionReads: 1, wakes: 1, runs: 1, comments: 1 });
    const blocking = await send(await seed("blocking"));
    expect(blocking).toMatchObject({ status: 201, longActionReads: 1, wakes: 1, runs: 0, comments: 1,
      wakeStates: ["deferred_issue_execution"] });
  }, 60_000);

  it("makes the full read for a task with an action while it holds the task's lock", async () => {
    // Hold the table the long read joins, send to a task with a settled action, and while the send waits there,
    // try to take the task's row from another session without waiting.
    const f = await seed("settled");
    let release!: () => void, held!: (pid: number) => void;
    const released = new Promise<void>(resolve => { release = resolve; });
    const holding = new Promise<number>(resolve => { held = resolve; });
    const gate = ctx.db.transaction(async tx => {
      await tx.execute(sql`lock table workspace_operations in access exclusive mode`);
      const [row] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`);
      held(Number(row!.pid));
      await released;
    });
    const gatePid = await holding;
    let waitedInRead = false;
    let lockCode: string | null = null;
    let sending: ReturnType<typeof send> | undefined;
    try {
      sending = send(f);
      for (const deadline = performance.now() + 15_000; !waitedInRead && performance.now() < deadline;) {
        const [blocked] = await ctx.db.execute<{ query: string }>(sql`select query from pg_stat_activity
          where ${gatePid}::int = any(pg_blocking_pids(pid)) and query like 'select "id", "company_id", "source_issue_id", "recovery_issue_id"%'`);
        if (blocked) waitedInRead = true;
        else await new Promise(resolve => setTimeout(resolve, 20));
      }
      if (waitedInRead) {
        lockCode = await tryRowLock(f.issueId, f.companyId, "update");
      }
    } finally {
      release();
      await gate;
    }
    const sent = await sending!;
    expect(waitedInRead).toBe(true);
    expect(lockCode).toBe("55P03");
    expect(sent).toMatchObject({ status: 201, longActionReads: 1, wakes: 1, runs: 1, comments: 1 });
  }, 60_000);

  it("admits a message to a task with no action while it still holds the task's lock", async () => {
    // Reads of agent_wakeup_requests go on under a SHARE lock, but inserts wait. Hold it, send to a task with no
    // action, and when the send's new wake waits there, check from another session that the task's row is still held
    // against the key-share lock a new recovery action's foreign key would need.
    const f = await seed();
    let release!: () => void, held!: (pid: number) => void;
    const released = new Promise<void>(resolve => { release = resolve; });
    const holding = new Promise<number>(resolve => { held = resolve; });
    const gate = ctx.db.transaction(async tx => {
      await tx.execute(sql`lock table agent_wakeup_requests in share mode`);
      const [row] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`);
      held(Number(row!.pid));
      await released;
    });
    const gatePid = await holding;
    let waitedOn: string | null = null;
    let lockCode: string | null = null;
    let sending: ReturnType<typeof send> | undefined;
    try {
      sending = send(f);
      for (const deadline = performance.now() + 15_000; !waitedOn && performance.now() < deadline;) {
        const [blocked] = await ctx.db.execute<{ query: string }>(sql`select query from pg_stat_activity
          where ${gatePid}::int = any(pg_blocking_pids(pid))`);
        if (blocked) waitedOn = blocked.query;
        else await new Promise(resolve => setTimeout(resolve, 20));
      }
      if (waitedOn?.startsWith('insert into "agent_wakeup_requests"')) {
        lockCode = await tryRowLock(f.issueId, f.companyId, "key share");
      }
    } finally {
      release();
      await gate;
    }
    const sent = await sending!;
    expect(waitedOn?.slice(0, 35)).toBe('insert into "agent_wakeup_requests"');
    expect(lockCode).toBe("55P03");
    expect(sent).toMatchObject({ status: 201, longActionReads: 0, wakes: 1, runs: 1, comments: 1 });
  }, 60_000);
});
