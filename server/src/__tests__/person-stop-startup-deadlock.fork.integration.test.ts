// test-budget:allow-standalone-db: fork-only cases for a person's Stop of a starting run that PostgreSQL ends as a deadlock's victim.
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, companies, createDb, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { agentRoutes } from "../routes/agents.js";
import { errorHandler } from "../middleware/error-handler.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

// The real route and PostgreSQL; nothing is mocked. A Stop before the first turn takes the task, the run and then the message that the run
// brings. Another writer, the run's start for one, can hold that message and want the run. PostgreSQL then ends one of the two.
suite.each([["one server", false], ["servers that share their work", true]] as const)("a person's Stop of a starting run that is a deadlock's victim (%s)", (_name, shared) => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let db!: ReturnType<typeof createDb>, stopDb!: ReturnType<typeof createDb>, writerDb!: ReturnType<typeof createDb>;
  const before = process.env.PAPERCLIP_CROSS_PROCESS_WORK;

  beforeAll(async () => {
    process.env.PAPERCLIP_CROSS_PROCESS_WORK = String(shared);
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-stop-startup-deadlock-");
    db = createDb(temporary.connectionString);
    // PostgreSQL ends the transaction whose check comes first: the Stop's.
    stopDb = createDb(`${temporary.connectionString}?deadlock_timeout=5s`);
    writerDb = createDb(`${temporary.connectionString}?deadlock_timeout=60s`);
    await db.execute(sql`create sequence hand_backs`);
  }, 60_000);
  afterEach(async () => { await db.execute(sql`drop trigger if exists at_hand_back on agent_wakeup_requests`); });
  afterAll(async () => {
    if (before === undefined) delete process.env.PAPERCLIP_CROSS_PROCESS_WORK; else process.env.PAPERCLIP_CROSS_PROCESS_WORK = before;
    for (const client of [stopDb, writerDb, db]) await client?.$client.end({ timeout: 5 });
    await temporary?.cleanup();
  });

  /** A run with one message of the person: its conversation is still being prepared, or another adapter runs it. */
  async function startingRun(kind: "preparing" | "other adapter") {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), messageId = randomUUID(), wakeId = randomUUID();
    const adapterType = kind === "other adapter" ? "process" : "paperclip_runner", sentAt = new Date(Date.now() - 60_000);
    await db.insert(companies).values({ id: companyId, name: "Example", issuePrefix: `P${companyId.slice(0, 6).toUpperCase()}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Helper", status: "running", lifecycleState: "ready",
      adapterType, adapterConfig: kind === "other adapter" ? {} : { provider: "pi_rpc" }, runtimeConfig: { heartbeat: { enabled: false } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Task", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(issueComments).values({ id: messageId, companyId, issueId, authorType: "user", authorUserId: "board", body: "Plan the garden.", createdAt: sentAt, updatedAt: sentAt });
    const context = { issueId, taskId: issueId, commentId: messageId, wakeCommentId: messageId, wakeCommentIds: [messageId], wakeReason: "issue_commented" };
    await db.insert(agentWakeupRequests).values({ id: wakeId, companyId, agentId, source: "automation", triggerDetail: "system", reason: "issue_commented", status: "claimed",
      requestedByActorType: "user", requestedByActorId: "board", payload: { issueId, commentId: messageId, mutation: "comment", _paperclipWakeContext: context } });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, scopeKind: "issue", status: "running", startedAt: new Date(), invocationSource: "automation",
      contextSnapshot: context, wakeupRequestId: wakeId, runtimeMode: "legacy", executionStage: "preparing", runnerProfileJson: { adapterDispatch: { adapterType } } });
    await db.update(agentWakeupRequests).set({ runId }).where(eq(agentWakeupRequests.id, wakeId));
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const saved = async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!;
    const server = express(); server.use(express.json());
    server.use((req, _res, next) => { req.actor = { type: "board", userId: "board", source: "local_implicit", isInstanceAdmin: true, companyIds: [companyId] } as never; next(); });
    server.use("/api", agentRoutes(stopDb)); server.use(errorHandler);
    return { runId, wakeId, messageId, saved, pressStop: () => request(server).post(`/api/heartbeat-runs/${runId}/cancel`).then(response => response) };
  }

  const waiting = async () => (await db.execute<{ count: number }>(sql`select count(*)::int as count from pg_stat_activity
    where datname = current_database() and wait_event_type = 'Lock' and wait_event = 'transactionid'`))[0]!.count;

  it.each(["preparing", "other adapter"] as const)("is answered, the run ends and the message goes back (%s)", async kind => {
    const t = await startingRun(kind);
    let stop!: ReturnType<typeof t.pressStop>;
    await writerDb.transaction(async tx => {
      await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(eq(agentWakeupRequests.id, t.wakeId)).for("update");
      stop = t.pressStop();
      await expect.poll(waiting, { message: "the Stop holds the run and waits for its message", timeout: 4_000, interval: 20 }).toBe(1);
      // The writer gets the run only when PostgreSQL has ended the Stop's transaction.
      await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.id, t.runId)).for("update");
    });
    const response = await stop;
    expect({ status: response.status, run: response.body.status }, JSON.stringify(response.body)).toEqual({ status: 200, run: "cancelled" });
    expect(await t.saved()).toMatchObject({ status: "cancelled", resultJson: { cancelledByActorType: "user", cancelledByUserId: "board",
      startupCancellation: { requestedAt: expect.any(String) }, personStop: { userId: "board", returned: [t.messageId] } } });
  }, 90_000);

  it.each([["40P01", 3], ["XX000", 1]] as const)("writes the whole of it or nothing: PostgreSQL's %s is tried %s times, and the next Stop ends the run", async (code, times) => {
    const t = await startingRun("preparing");
    await db.execute(sql`alter sequence hand_backs restart`);
    await db.execute(sql.raw(`create or replace function at_hand_back() returns trigger language plpgsql as $$ begin
      perform nextval('hand_backs'); raise exception using errcode = '${code}', message = 'Refused by the test'; end $$`));
    await db.execute(sql`create trigger at_hand_back before update on agent_wakeup_requests for each statement execute function at_hand_back()`);
    expect((await t.pressStop()).status).toBe(500);
    expect((await db.execute<{ last: number }>(sql`select last_value::int as last from hand_backs`))[0]!.last).toBe(times);
    const left = await t.saved();
    expect(left).toMatchObject({ status: "running", finishedAt: null });
    expect(Object.keys(left.resultJson ?? {})).not.toContain("startupCancellation");
    await db.execute(sql`drop trigger at_hand_back on agent_wakeup_requests`);
    expect(await t.pressStop()).toMatchObject({ status: 200, body: { status: "cancelled" } });
    expect((await t.saved()).resultJson).toMatchObject({ personStop: { returned: [t.messageId] } });
  }, 60_000);
});
