import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { describe, expect, it } from "vitest";
import { agentWakeupRequests, createDb, environmentLeases, environments, issueComments } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { longTaskConversation } from "./helpers/long-task-conversation.js";
import { nativeRestartFixture, waitForCondition } from "./helpers/native-restart.js";

describe.each(["live", "after response", "restart", "kept"] as const)("a person stops a queued turn as the server claims it (%s)", mode => {
  const fixture = nativeRestartFixture();

  it("answers the next message once in the same conversation unless a remote stop is unproven", async () => {
    const t = await longTaskConversation(fixture, { history: 0, bytes: 0, runs: 0, actionsPerRun: 0 });
    const { db, person, companyId, agentId, issueId } = t;
    const first = await t.send("Check March.");
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: person, companyIds: [companyId], isInstanceAdmin: false } as never;
      next();
    });
    const board = createDb(fixture.current.temporary.connectionString, { maxConnections: 1 });
    app.use("/api", agentRoutes(board));
    app.use(errorHandler);

    const original = await t.say("Check April.");
    closeProcessRunAdmission();
    try { await t.wake(original.id); } finally { resetProcessRunAdmissionForTests(); }
    const queued = (await t.runs()).at(-1)!;
    expect(queued.status).toBe("queued");

    // After the fence write lend out the Stop route's only connection, so the other
    // server takes the queued turn before Stop reads it again to mark it cancelled.
    await db.execute(sql`create or replace function hold_press() returns trigger language plpgsql as $$
      begin perform pg_advisory_xact_lock(531, 1); return new; end $$`);
    await db.execute(sql`create or replace trigger hold_press before update on heartbeat_runs for each row
      when (old.status = 'queued' and new.result_json ? 'startupCancellation' and new.status = 'queued')
      execute function hold_press()`);
    let press!: Promise<request.Response>, loan!: ReturnType<typeof board.$client.reserve>;
    await db.transaction(async gate => {
      await gate.execute(sql`select pg_advisory_xact_lock(531, 1)`);
      press = request(app).post(`/api/heartbeat-runs/${queued.id}/cancel`).send({}).then(response => response);
      await waitForCondition("Stop before claim", async () => Boolean((await db.execute(sql`select pid from pg_locks
        where locktype = 'advisory' and classid = 531 and objid = 1 and not granted
          and database = (select oid from pg_database where datname = current_database())`))[0]));
      loan = board.$client.reserve();
    });
    const connection = await loan;
    const unwinding = Promise.withResolvers<void>();
    let preparing = false;
    const sendNext = async () => {
      const next = await t.say("Check May instead.");
      await t.wake(next.id);
      return next;
    };
    let next!: Awaited<ReturnType<typeof t.say>>;
    t.hooks.beforeSelection = async () => {
      delete t.hooks.beforeSelection;
      preparing = true;
      await unwinding.promise;
    };
    try {
      try {
        await t.heartbeat.resumeQueuedRunsForAgent(companyId, agentId);
        await waitForCondition("server preparing", () => preparing);
        // The press has been recorded. This message waits behind a running task, not a recovery hold.
        if (mode !== "after response") next = await sendNext();
      } finally { connection.release(); }
      const stopped = await press;
      expect(stopped.status).toBe(200);
      if (mode === "after response") next = await sendNext();
      if (mode === "restart") await t.heartbeat.closeIdleWarmSessionsForShutdown();
      if (mode === "kept") {
        const [box] = await db.insert(environments).values({ name: `box-${agentId}`, driver: "sandbox" }).returning();
        await db.insert(environmentLeases).values({ companyId, issueId, heartbeatRunId: queued.id, environmentId: box!.id,
          provider: "sandbox-test", providerLeaseId: `lease-${queued.id}`, leasePolicy: "reuse_by_environment",
          status: "released", cleanupStatus: "success", releasedAt: new Date(), metadata: {} });
      }
    } finally { unwinding.resolve(); }
    await t.heartbeat.drainActiveRunExecutions();
    const [, source] = await t.runs();
    expect(source).toMatchObject({ id: queued.id, status: "cancelled", startedAt: expect.any(Date), resultJson: {
      startupCancellation: { beforeNativeSelection: false },
      executionRecovery: { kind: "bootstrap", providerWorkStarted: false },
      executionCancellation: { state: "acknowledged", proof: "preparation_settled" },
    } });
    const wake = () => db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, agentId),
      sql`${agentWakeupRequests.payload}->>'commentId' = ${next.id}`));
    if (mode === "restart") {
      expect((await wake())[0]?.status).toBe("deferred_issue_execution");
      t.changeController();
      await t.heartbeat.resumeQueuedRuns();
      await t.heartbeat.drainActiveRunExecutions();
    }
    if (mode === "kept") {
      await t.drain();
      expect((await wake())[0]?.status).toBe("deferred_issue_execution");
      expect(await t.turns()).toHaveLength(1);
      expect(await t.runs()).toHaveLength(2);
      return;
    }
    const runs = await t.runs();
    expect(runs.map(r => r.status)).toEqual(["succeeded", "cancelled", "succeeded"]);
    const answer = runs[2]!;
    expect(answer.contextSnapshot?.wakeCommentIds).toEqual([next.id]);
    expect((await wake()).filter(w => w.status === "completed")).toMatchObject([
      { runId: answer.id, requestedByActorType: "user", requestedByActorId: person },
    ]);
    expect((await wake()).some(w => w.status === "deferred_issue_execution")).toBe(false);
    expect(answer.sessionIdBefore).toBe(first.run.sessionIdAfter);
    expect(answer.nativeSessionId).toBe(first.run.nativeSessionId);
    expect((await t.turns()).map(turn => turn.thread)).toEqual([first.turn.thread, first.turn.thread]);
    expect(await db.select({ id: issueComments.id }).from(issueComments).where(and(
      eq(issueComments.createdByRunId, answer.id), eq(issueComments.authorAgentId, agentId)))).toHaveLength(1);
    await t.drain();
    expect(await t.runs()).toHaveLength(3);
  }, 120_000);
});
