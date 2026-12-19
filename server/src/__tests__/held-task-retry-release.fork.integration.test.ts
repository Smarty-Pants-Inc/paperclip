import { randomUUID } from "node:crypto";
import { agents, agentTaskSessions, agentWakeupRequests, heartbeatRuns, issues } from "@paperclipai/db";
import { eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { errorHandler } from "../middleware/index.js";
import { issueTreeControlRoutes } from "../routes/issue-tree-control.js";
import { describe, expect, it } from "vitest";
import { buildHeartbeatRunStopMetadata } from "../services/heartbeat-stop-metadata.js";
import { issueTreeControlService } from "../services/issue-tree-control.js";
import { taskInterruptionPresentation } from "../services/task-interruption-presentation.js";
import { requestTaskRetry } from "../services/task-retry.js";
import { setupDeferredReceiptSuite, waitForReal } from "./helpers/deferred-execution-receipt-harness.js";

// The fork's board-hold refusal must not discard an ordinary Retry before the
// durable queue sees it. Neither accepting a click nor replaying it grants a run.
describe("Retry under a board pause", () => {
  const ctx = setupDeferredReceiptSuite();

  async function pauseChild() {
    const { db } = ctx;
    const { companyId, issue, source, actorId } = await ctx.fixture();
    const tree = issueTreeControlService(db);
    const actor = { actorType: "user" as const, actorId, userId: actorId };
    const [parent] = await db.insert(issues).values({ companyId, title: "Parent", status: "todo" }).returning();
    await db.update(issues).set({ parentId: parent.id }).where(eq(issues.id, issue.id));
    const pause = await tree.createHold(companyId, issue.id, {
      actor, mode: "pause", reason: "Custody hold for the review", releasePolicy: { strategy: "manual", note: "leaf_pause" },
    });
    const input = { db, companyId, issueId: issue.id, actorId, observedRunId: source.id, idempotencyKey: randomUUID() };
    return { companyId, issue, source, parent, actor, tree, pause, input, retry: () => requestTaskRetry(input) };
  }

  it("parks one ordinary click and executes once on release without a separate wake", async () => {
    const { db, heartbeat, coordinator } = ctx;
    const { companyId, issue, source, actor, tree, pause, retry } = await pauseChild();
    const first = await retry();
    expect(first.accepted).toBe(true);
    expect(first.requestId).toBeTruthy();
    // POST /retry submits the saved receipt for admission before answering.
    // Observe that admission directly, then start the worker on the parked row.
    await heartbeat.resumeTaskRetry(companyId, first.requestId!);
    expect((await retry()).requestId).toBe(first.requestId);
    const runs = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issue.id));
    const wakes = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId));
    expect(wakes).toMatchObject([{ id: first.requestId, status: "deferred_issue_execution", runId: null,
      requestedByActorId: actor.actorId, payload: { executionWait: { reason: "issue_tree_hold_active" } } }]);
    await heartbeat.registerDeferredReceiptWork(coordinator, () => !ctx.drain).ready;
    await heartbeat.registerRunDispatchWork(coordinator, () => !ctx.drain).ready;
    await heartbeat.registerScheduledRetryCancellationWork(coordinator, () => !ctx.drain).ready;
    expect((await runs()).map(run => run.id)).toEqual([source.id]);
    await tree.releaseHold(companyId, issue.id, pause.hold.id, { actor, metadata: { wakeAgents: false } });
    await waitForReal(async () => {
      const resumed = (await runs()).filter(run => run.id !== source.id);
      expect(resumed).toMatchObject([{ status: "succeeded", stdoutExcerpt: expect.stringContaining("receipt-proof"),
        contextSnapshot: { taskRetryRequestId: first.requestId } }]);
    }, { timeout: 40_000 });
    await ctx.finish(issue.id);
    await ctx.quiet();
    expect(await runs()).toHaveLength(2);
  }, 90_000);

  function board(actorId: string, companyId: string) {
    const app = express();
    app.use(express.json(), (req, _res, next) => {
      req.actor = { type: "board", userId: actorId, companyIds: [companyId], source: "session", isInstanceAdmin: true };
      next();
    });
    app.use(issueTreeControlRoutes(ctx.db), errorHandler);
    return request(app);
  }

  it.each(["pause", "cancel"] as const)("a parent %s respects the child's parked Retry", async mode => {
    const { db, heartbeat } = ctx;
    const { companyId, issue, parent, actor, pause, retry } = await pauseChild();
    const api = board(actor.actorId, companyId);
    const id = (await retry()).requestId!;
    await heartbeat.resumeTaskRetry(companyId, id);
    const receipt = async () => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, id)))[0];
    expect(await receipt()).toMatchObject({ status: "deferred_issue_execution", runId: null });
    const response = await api.post(`/issues/${parent.id}/tree-holds`).send({ mode }).expect(201);
    if (mode === "cancel") {
      expect(await receipt()).toMatchObject({ status: "cancelled", runId: null });
      return;
    }
    await api.post(`/issues/${issue.id}/tree-holds/${pause.hold.id}/release`).send({}).expect(200);
    await heartbeat.resumeTaskRetry(companyId, id);
    expect.soft(await receipt()).toMatchObject({ status: "deferred_issue_execution", runId: null });
    await api.post(`/issues/${parent.id}/tree-holds/${response.body.hold.id}/release`).send({}).expect(200);
    await heartbeat.resumeTaskRetry(companyId, id);
    expect((await receipt()).runId).toBeTruthy();
    await expectOnlyRetry(issue.id, id);
  });

  async function expectOnlyRetry(issueId: string, id: string) {
    const { db } = ctx;
    expect(await db.execute(sql`select id from agent_wakeup_requests where payload->>'issueId' = ${issueId}
      and reason = 'issue_tree_resumed'`)).toHaveLength(0);
    await waitForReal(async () => {
      const runs = await db.select({ status: heartbeatRuns.status, output: heartbeatRuns.stdoutExcerpt,
        retry: sql`${heartbeatRuns.contextSnapshot}->>'taskRetryRequestId'` }).from(heartbeatRuns)
        .where(eq(heartbeatRuns.issueId, issueId));
      expect(runs).toHaveLength(2);
      expect(runs).toContainEqual({ status: "succeeded", output: expect.stringContaining("receipt-proof"), retry: id });
    }, { timeout: 10_000 });
  }

  it.each(["route", "worker", "no Retry"])("Wake agents yields to the saved Retry: %s first", async order => {
    const { db, heartbeat } = ctx;
    const { companyId, issue, actor, pause, retry } = await pauseChild();
    const api = board(actor.actorId, companyId);
    const id = order === "no Retry" ? null : (await retry()).requestId!;
    if (id) await heartbeat.resumeTaskRetry(companyId, id);
    const release = () => api.post(`/issues/${issue.id}/tree-holds/${pause.hold.id}/release`)
      .send({ metadata: { wakeAgents: true } }).expect(200);
    if (order === "worker") {
      // Stop the route just after its Lift commits. Finish the Retry before
      // the route decides whether the ordinary Wake agents wake is needed.
      await db.execute(sql`create function hold_lift_log() returns trigger language plpgsql as $$begin
        perform pg_advisory_xact_lock(1292879); return new; end$$;
        create trigger hold_lift before insert on activity_log for each row
          when (new.action = 'issue.tree_hold_released') execute function hold_lift_log()`);
      let response!: Promise<unknown>;
      await db.transaction(async tx => {
        await tx.execute(sql`select pg_advisory_xact_lock(1292879)`);
        response = release().then(r => r);
        await waitForGate(1292879);
        await heartbeat.resumeTaskRetry(companyId, id!);
        await expectOnlyRetry(issue.id, id!);
      });
      await response;
      await db.execute(sql`drop trigger hold_lift on activity_log`);
    } else {
      await release();
      if (id) await heartbeat.resumeTaskRetry(companyId, id);
    }
    if (id) await expectOnlyRetry(issue.id, id);
    else expect(await db.select({ reason: agentWakeupRequests.reason }).from(agentWakeupRequests))
      .toEqual([{ reason: "issue_tree_resumed" }]);
  });

  function waitForGate(key: number) {
    return waitForReal(async () => expect(await ctx.db.execute(sql`select 1 from pg_locks
      where locktype = 'advisory' and objid = ${key} and not granted`)).toHaveLength(1), { timeout: 10_000 });
  }

  it.each(["setup", "setup during cleanup", "missing command", "spawned"])("actual failed process under pause: %s", async mode => {
    const setup = mode.startsWith("setup");
    const { db, heartbeat } = ctx;
    const { companyId, actorId, agent } = await ctx.fixture();
    const [task] = await db.insert(issues).values({ companyId, title: "First attempt", status: "todo",
      assigneeAgentId: agent.id, responsibleUserId: actorId }).returning();
    // No seeded run on this task. Refuse setup before a workspace exists;
    // pause after the failed write but before automatic recovery starts.
    if (setup) await db.execute(sql`create or replace function deny_workspace() returns trigger language plpgsql as $$begin
      raise exception 'workspace insertion refused before process dispatch'; end$$;
      create trigger reject_workspace before insert on execution_workspaces for each row execute function deny_workspace();
      create or replace function gate_failure() returns trigger language plpgsql as $$begin
        perform pg_advisory_xact_lock(case when new.event_type = 'error' then 1292881 else 1292882 end);
        return new; end$$;
      create trigger gate_failure before insert on heartbeat_run_events for each row
        when (new.event_type = 'error' or new.message = 'task.run.measured') execute function gate_failure()`);
    else await db.update(agents).set({ adapterConfig: mode === "spawned"
      ? { command: process.execPath, args: ["-e", "process.exit(1)"] } : {} }).where(eq(agents.id, agent.id));
    const api = board(actorId, companyId);
    const pause = () => api.post(`/issues/${task.id}/tree-holds`).send({ mode: "pause" }).expect(201);
    const start = () => db.transaction(async tx => {
      if (setup) await tx.execute(sql`select pg_advisory_xact_lock(1292881)`);
      const started = await heartbeat.wakeup(agent.id, { source: "on_demand", triggerDetail: "manual", reason: "issue_assigned",
        requestedByActorType: "user", requestedByActorId: actorId, payload: { issueId: task.id }, contextSnapshot: { issueId: task.id } });
      expect(started).toBeTruthy();
      if (!setup) return null;
      await waitForGate(1292881);
      return (await pause()).body.hold.id as string;
    });
    const click = (observedRunId: string) => requestTaskRetry({ db, companyId, issueId: task.id, actorId,
      observedRunId, idempotencyKey: randomUUID() });
    // task.run.measured is after releasing the task and publishing the
    // failure, but before the executor's second deferred-wake drain.
    const early = mode === "setup during cleanup" ? await db.transaction(async tx => {
      await tx.execute(sql`select pg_advisory_xact_lock(1292882)`);
      const holdId = await start();
      await waitForGate(1292882);
      const [failed] = await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status,
        delivery: heartbeatRuns.executionStatusDeliveryId }).from(heartbeatRuns).where(eq(heartbeatRuns.issueId, task.id));
      expect(failed.status).toBe("failed");
      expect(failed.delivery).toBeTruthy();
      const id = (await click(failed.id)).requestId!;
      await heartbeat.resumeTaskRetry(companyId, id);
      expect(await db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests)
        .where(eq(agentWakeupRequests.id, id))).toEqual([{ status: "deferred_issue_execution" }]);
      // Ordinary deferred work must still go through the cleanup drain.
      const [ordinary] = await db.insert(agentWakeupRequests).values({ companyId, agentId: agent.id,
        source: "assignment", reason: "issue_assigned", status: "deferred_issue_execution",
        requestedByActorType: "system", payload: { issueId: task.id } }).returning();
      return { holdId, id, ordinaryId: ordinary.id };
    }) : null;
    const holdId = early ? early.holdId : await start();
    await heartbeat.drainActiveRunExecutions();
    const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, task.id)).orderBy(heartbeatRuns.createdAt);
    const failed = runs.at(-1)!;
    expect(failed.status).toBe("failed");
    const retry = () => click(failed.id);
    if (!holdId) {
      expect(failed.exitCode).toBe(1);
      expect(Boolean(failed.processStartedAt)).toBe(mode === "spawned");
      expect(failed.contextSnapshot?.executionWorkspaceId).toBeTruthy();
      await pause();
      await expect(retry()).rejects.toMatchObject({ status: 409, details: { code: "task_retry_held" } });
      expect(await db.execute(sql`select id from agent_wakeup_requests where reason = 'task_retry'`)).toHaveLength(0);
      return;
    }
    await db.execute(sql`drop trigger reject_workspace on execution_workspaces; drop trigger gate_failure on heartbeat_run_events`);
    expect(runs).toHaveLength(1);
    expect(failed).toMatchObject({ errorCode: "setup_failed", processStartedAt: null, resultJson: {
      failureCause: "P0001", executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } });
    expect(await db.execute(sql`select id from environment_leases where issue_id = ${task.id}
      union all select id from execution_workspaces where source_issue_id = ${task.id}
      union all select id from issue_recovery_actions where source_issue_id = ${task.id}`)).toHaveLength(0);
    const id = early?.id ?? (await retry()).requestId!;
    if (!early) await heartbeat.resumeTaskRetry(companyId, id);
    else expect(await db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests)
      .where(eq(agentWakeupRequests.id, early.ordinaryId))).toEqual([{ status: "cancelled" }]);
    expect(await db.select({ status: agentWakeupRequests.status, error: agentWakeupRequests.error, runId: agentWakeupRequests.runId })
      .from(agentWakeupRequests).where(eq(agentWakeupRequests.id, id))).toEqual([{ status: "deferred_issue_execution", error: null, runId: null }]);
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, task.id))).toHaveLength(1);
    await api.post(`/issues/${task.id}/tree-holds/${holdId}/release`).send({ metadata: { wakeAgents: true } }).expect(200);
    await heartbeat.resumeTaskRetry(companyId, id);
    await expectOnlyRetry(task.id, id);
  });

  it("recognizes the process dispatch and stop records without granting an automatic Retry", async () => {
    const { db } = ctx;
    const { issue, source, input, retry } = await pauseChild();
    const stop = buildHeartbeatRunStopMetadata({ adapterType: "process", adapterConfig: {}, outcome: "failed", errorCode: "setup_failed" });
    await db.update(heartbeatRuns).set({ errorCode: "setup_failed", runnerProfileJson: { adapterDispatch: { adapterType: "process" } },
      resultJson: { ...source.resultJson, ...stop } }).where(eq(heartbeatRuns.id, source.id));
    await expect(requestTaskRetry({ ...input, initiatedBy: "restart_recovery" })).rejects.toMatchObject({
      status: 409, details: { code: "task_retry_held" },
    });
    await expect(requestTaskRetry({ ...input, actorSource: "board_key" })).rejects.toMatchObject({
      status: 409, details: { code: "task_retry_held" },
    });
    expect(await taskInterruptionPresentation(db, issue)).toMatchObject({ canRetry: true, userAction: "resume" });
    expect((await retry()).accepted).toBe(true);
  });

  const protectedCases = ["unknown parent policy", "workspace recovery", "native session", "prior provider work",
    "retained session", "malformed bootstrap", "second pause", "provider started"];
  it.each(protectedCases)("keeps %s closed without a receipt", async kind => {
    const { db } = ctx;
    const { companyId, issue, source, parent, actor, tree, retry } = await pauseChild();
    if (kind === "unknown parent policy") {
      await tree.createHold(companyId, parent.id, { mode: "pause", actor,
        releasePolicy: { strategy: "manual", note: "unrecognized" } });
    } else if (kind === "second pause") {
      await tree.createHold(companyId, issue.id, { mode: "pause", actor });
    } else if (kind === "prior provider work") {
      await db.insert(heartbeatRuns).values({ companyId, issueId: issue.id, agentId: source.agentId,
        createdAt: new Date(source.createdAt.getTime() - 1_000), status: "succeeded", finishedAt: source.createdAt });
    } else if (kind === "retained session") {
      await db.insert(agentTaskSessions).values({ companyId, agentId: source.agentId, taskKey: issue.id, adapterType: "process" });
    } else {
      const patch = kind === "native session" ? { runtimeMode: "native", nativeSessionId: randomUUID() }
        : kind === "provider started" ? { resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: true } } }
        : kind === "malformed bootstrap" ? { resultJson: { executionRecovery: "bootstrap" } }
        : { resultJson: { ...source.resultJson, workspaceRestoreFailure: "restore_failed",
          workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1" } } };
      await db.update(heartbeatRuns).set(patch).where(eq(heartbeatRuns.id, source.id));
    }
    expect((await taskInterruptionPresentation(db, issue))?.retryRefusal?.code).toBe("task_retry_held");
    await expect(retry()).rejects.toMatchObject({ status: 409, details: { code: "task_retry_held" } });
    expect(await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId))).toHaveLength(0);
  });
});
